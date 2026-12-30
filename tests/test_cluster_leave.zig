//! Groups that leave their cluster (`src/commands/cluster_leave.zig`), or are gone for good.

const std = @import("std");
const testing = std.testing;
const running_group = @import("running_group.zig");
const running_server = @import("running_server.zig");

const Io = std.Io;
const RunningGroup = running_group.RunningGroup;
const ask = running_group.ask;
const exchange = running_server.exchange;
const expectSoon = running_group.expectSoon;

const io = testing.io;

/// Two groups of one server each. The first one has all slots.
const Pair = struct {
    groups: [2]RunningGroup,
    clients: [2]Io.net.Stream,

    fn start(self: *Pair) !void {
        for (&self.groups, 0..) |*group, started| {
            errdefer for (self.groups[0..started]) |*other| other.deinit();
            try group.startInCluster(1);
        }
        for (&self.groups, &self.clients) |*group, *client| {
            client.* = try (try group.leader()).connect();
        }
        try expectSoon(self.clients[0], "CLUSTER ADDSLOTSRANGE 0 16383\r\n", "+OK\r\n");
        try expectSoonIn(self.clients[1], "CLUSTER MYSHARDID\r\n", "$40\r\n");
        try self.meet();
    }

    fn deinit(self: *Pair) void {
        for (self.clients) |client| client.close(io);
        for (&self.groups) |*group| group.deinit();
    }

    fn meet(self: *Pair) !void {
        var buffer: [64]u8 = undefined;
        const port = self.groups[1].servers[0].port;
        const request = try std.fmt.bufPrint(&buffer, "CLUSTER MEET 127.0.0.1 {d}\r\n", .{port});
        try exchange(self.clients[0], request, "+OK\r\n");
        for (self.clients) |client| try expectNodes(client, 2);
    }

    /// The number of a group for the cluster, or that of its server.
    fn idOf(self: *Pair, index: usize, comptime command: []const u8) ![40]u8 {
        var buffer: [128]u8 = undefined;
        return (try ask(self.clients[index], command ++ "\r\n", &buffer))[5..][0..40].*;
    }

    fn move(self: *Pair, from: usize, slots: []const u8) !void {
        var buffer: [256]u8 = undefined;
        const request = "CLUSTER MIGRATESLOTS SLOTSRANGE {s} NODE {s}\r\n";
        const id = try self.idOf(1 - from, "CLUSTER MYID");
        try exchange(
            self.clients[from],
            try std.fmt.bufPrint(&buffer, request, .{ slots, id }),
            "+OK\r\n",
        );
        try expectSoonIn(self.clients[from], "CLUSTER GETSLOTMIGRATIONS\r\n", "$7\r\nsuccess\r\n");
    }

    fn forget(self: *Pair, id: []const u8, reply: []const u8) !void {
        var buffer: [128]u8 = undefined;
        const request = try std.fmt.bufPrint(&buffer, "CLUSTER FORGET {s}\r\n", .{id});
        try exchange(self.clients[0], request, reply);
    }
};

fn expectNodes(client: Io.net.Stream, count: usize) !void {
    var buffer: [64]u8 = undefined;
    const part = try std.fmt.bufPrint(&buffer, "cluster_known_nodes:{d}\r\n", .{count});
    try expectSoonIn(client, "CLUSTER INFO\r\n", part);
}

fn expectSoonIn(client: Io.net.Stream, request: []const u8, part: []const u8) !void {
    var buffer: [4096]u8 = undefined;
    for (0..running_group.poll_count_max) |_| {
        if (std.mem.find(u8, try ask(client, request, &buffer), part) != null) return;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    std.debug.print("the last reply was {s}\n", .{try ask(client, request, &buffer)});
    return error.NeverSo;
}

test "leave: a group that has given its slots away can go, and come back" {
    var pair: Pair = undefined;
    try pair.start();
    defer pair.deinit();
    const first, const second = pair.clients;
    try exchange(first, "SET foo 1\r\n", "+OK\r\n");
    try pair.move(0, "12182 12182");
    try exchange(second, "GET foo\r\n", "$1\r\n1\r\n");
    const has_slots = "-ERR This group has slots, which other groups have to get first: " ++
        "CLUSTER MIGRATESLOTS\r\n";
    try exchange(second, "CLUSTER RESET\r\n", has_slots);
    try pair.move(1, "12182 12182");
    const id = try pair.idOf(1, "CLUSTER MYSHARDID");
    var buffer: [4096]u8 = undefined;
    const facts = try ask(first, "CLUSTER FACTS x\r\n", &buffer);
    try expectSoon(second, "CLUSTER RESET\r\n", "+OK\r\n");
    // What others have said before they heard of that does not bring it back
    const alone = "-ERR This group is in no cluster\r\n";
    try exchange(second, "CLUSTER FACTS x\r\n", alone);
    try running_server.write_all(second, "*4\r\n$7\r\nCLUSTER\r\n$5\r\nFACTS\r\n$1\r\nx\r\n");
    try running_server.write_all(second, facts);
    try exchange(second, "", alone);
    for (pair.clients) |client| try expectNodes(client, 1);
    try testing.expect(!std.mem.eql(u8, &id, &try pair.idOf(1, "CLUSTER MYSHARDID")));
    try exchange(second, "GET foo\r\n", "-CLUSTERDOWN Hash slot not served\r\n");
    try exchange(first, "GET foo\r\n", "$1\r\n1\r\n");
    // It is as if it had never been there
    try exchange(second, "CLUSTER RESET HARD\r\n", "+OK\r\n");
    try pair.meet();
    try pair.move(0, "12182 12182");
    try exchange(second, "GET foo\r\n", "$1\r\n1\r\n");
}

test "leave: a group whose servers are gone can be forgotten" {
    var pair: Pair = undefined;
    try pair.start();
    defer pair.deinit();
    const first = pair.clients[0];
    const own = try pair.idOf(0, "CLUSTER MYID");
    const other = try pair.idOf(1, "CLUSTER MYID");
    try pair.forget(&own, "-ERR I tried hard but I can't forget myself...\r\n");
    try pair.forget("abc", "-ERR Unknown node abc\r\n");
    try pair.forget(&other, "-ERR That group is there. CLUSTER RESET makes it leave, if one says " ++
        "that to the server that leads it\r\n");
    try pair.move(0, "0 9");
    pair.clients[1].close(io);
    pair.groups[1].stopOne(0);
    try pair.forget(&other, "-ERR That group has slots, whose keys would be lost\r\n");
    try pair.groups[1].startOne(0, 1);
    pair.clients[1] = try (try pair.groups[1].leader()).connect();
    try pair.move(1, "0 9");
    pair.clients[1].close(io);
    pair.groups[1].stopOne(0);
    try pair.forget(&other, "+OK\r\n");
    try expectNodes(first, 1);
    try pair.forget(&other, "-ERR Unknown node ");
    try running_server.run_unread(first, "PING");
    // It was not gone for good
    try pair.groups[1].startOne(0, 1);
    pair.clients[1] = try (try pair.groups[1].leader()).connect();
    for (pair.clients) |client| try expectNodes(client, 2);
    try pair.move(0, "0 9");
}
