//! Messages of PUBLISH in a cluster (`src/cluster/messages.zig`): whatever server a client listens
//! on, it hears what others publish on any server.

const std = @import("std");
const testing = std.testing;
const running_group = @import("running_group.zig");
const running_server = @import("running_server.zig");

const Io = std.Io;
const RunningGroup = running_group.RunningGroup;
const exchange = running_server.exchange;
const expect_reply = running_server.expect_reply;
const expectSoon = running_group.expectSoon;
const write_all = running_server.write_all;

const gpa = testing.allocator;
const io = testing.io;

/// A group of three servers that has all slots, and one of a single server.
const Both = struct {
    large: RunningGroup,
    small: RunningGroup,

    fn start(self: *Both) !void {
        try self.large.startInCluster(3);
        errdefer self.large.deinit();
        try self.small.startInCluster(1);
        errdefer self.small.deinit();
        const client = try (try self.large.leader()).connect();
        defer client.close(io);
        try expectSoon(client, "CLUSTER ADDSLOTSRANGE 0 16383\r\n", "+OK\r\n");
        var buffer: [64]u8 = undefined;
        const port = (try self.small.leader()).port;
        const meet = try std.fmt.bufPrint(&buffer, "CLUSTER MEET 127.0.0.1 {d}\r\n", .{port});
        try expectSoon(client, meet, "+OK\r\n");
        // The servers that do not lead hear of the other group a little later
        const other = try (try self.large.follower()).connect();
        defer other.close(io);
        for (0..running_group.poll_count_max) |_| {
            var reply: [4096]u8 = undefined;
            const info = try running_group.ask(other, "CLUSTER INFO\r\n", &reply);
            if (std.mem.find(u8, info, "cluster_known_nodes:4") != null) return;
            try io.sleep(.fromMilliseconds(1), .awake);
        }
        return error.NeverSo;
    }

    fn deinit(self: *Both) void {
        self.small.deinit();
        self.large.deinit();
    }
};

const subscribed = "*3\r\n$9\r\nsubscribe\r\n$4\r\nnews\r\n:1\r\n";

fn message(comptime text: []const u8) []const u8 {
    return std.fmt.comptimePrint("*3\r\n$7\r\nmessage\r\n$4\r\nnews\r\n${d}\r\n{s}\r\n", .{
        text.len, text,
    });
}

test "messages: get to all servers of a cluster, whoever has them first" {
    var both: Both = undefined;
    try both.start();
    defer both.deinit();
    const servers = [_]*running_server.Running{
        try both.large.leader(), try both.large.follower(), try both.small.leader(),
    };
    var listeners: [servers.len]Io.net.Stream = undefined;
    var writers: [servers.len]Io.net.Stream = undefined;
    for (servers, &listeners, &writers) |server, *listener, *writer| {
        listener.* = try server.connect();
        writer.* = try server.connect();
        try exchange(listener.*, "SUBSCRIBE news\r\n", subscribed);
    }
    defer for (listeners, writers) |listener, writer| {
        listener.close(io);
        writer.close(io);
    };
    // The reply counts those who listen on the same server, as that of Redis Cluster
    try exchange(writers[0], "PUBLISH news one\r\n", ":1\r\n");
    for (listeners) |listener| try expect_reply(listener, message("one"));
    try exchange(writers[1], "PUBLISH news two\r\n", ":1\r\n");
    for (listeners) |listener| try expect_reply(listener, message("two"));
    try exchange(writers[2], "PUBLISH other -\r\nPUBLISH news three\r\n", ":0\r\n:1\r\n");
    for (listeners) |listener| try expect_reply(listener, message("three"));
    // From a transaction and from a script
    try exchange(writers[0], "MULTI\r\nSET a 1\r\nPUBLISH news four\r\nEXEC\r\n", "+OK\r\n" ++
        "+QUEUED\r\n+QUEUED\r\n*2\r\n+OK\r\n:1\r\n");
    try exchange(writers[0], "EVAL \"return redis.call('publish','news','five')\" 0\r\n", ":1\r\n");
    for (listeners) |listener| {
        try expect_reply(listener, message("four"));
        try expect_reply(listener, message("five"));
    }
    // And to those who listen to a pattern
    try exchange(writers[2], "PSUBSCRIBE n*\r\n", "*3\r\n$10\r\npsubscribe\r\n$2\r\nn*\r\n:1\r\n");
    try exchange(writers[1], "PUBLISH news six\r\n", ":1\r\n");
    try expect_reply(writers[2], "*4\r\n$8\r\npmessage\r\n$2\r\nn*\r\n$4\r\nnews\r\n$3\r\nsix\r\n");
}

test "messages: many come in order, and none twice" {
    var both: Both = undefined;
    try both.start();
    defer both.deinit();
    const listener = try (try both.small.leader()).connect();
    defer listener.close(io);
    try exchange(listener, "SUBSCRIBE news\r\n", subscribed);
    const writer = try (try both.large.leader()).connect();
    defer writer.close(io);
    var requests: Io.Writer.Allocating = .init(gpa);
    defer requests.deinit();
    var messages: Io.Writer.Allocating = .init(gpa);
    defer messages.deinit();
    for (0..10_000) |number| {
        try requests.writer.print("PUBLISH news {d:0>6}\r\n", .{number});
        try messages.writer.print("*3\r\n$7\r\nmessage\r\n$4\r\nnews\r\n$6\r\n{d:0>6}\r\n", .{number});
    }
    try write_all(writer, requests.written());
    try expect_reply(listener, messages.written());
}

test "messages: a server that was away hears what comes later" {
    var both: Both = undefined;
    try both.start();
    defer both.deinit();
    const writer = try (try both.large.leader()).connect();
    defer writer.close(io);
    try exchange(writer, "PUBLISH news early\r\n", ":0\r\n");
    both.small.stopOne(0);
    try exchange(writer, "PUBLISH news lost\r\n", ":0\r\n");
    try both.small.startOne(0, 1);
    const listener = try (try both.small.leader()).connect();
    defer listener.close(io);
    try exchange(listener, "SUBSCRIBE news\r\n", subscribed);
    try exchange(writer, "PUBLISH news later\r\n", ":0\r\n");
    try expect_reply(listener, message("later"));
}

test "messages: what waits for a server is not lost when the cluster changes" {
    var both: Both = undefined;
    try both.start();
    defer both.deinit();
    const leader = try both.large.leader();
    const writer = try leader.connect();
    defer writer.close(io);
    try exchange(writer, "PUBLISH news one\r\n", ":0\r\n");
    const messages = &leader.server.repl.group.?.messages;
    var before = try messages.senders.clone(gpa);
    defer before.deinit(gpa);
    try testing.expectEqual(3, before.items.len);
    // Any news of the cluster, and then another message
    messages.is_old = true;
    try exchange(writer, "PUBLISH news two\r\n", ":0\r\n");
    try testing.expect(!messages.is_old);
    try testing.expectEqual(before.items.len, messages.senders.items.len);
    for (before.items, messages.senders.items) |old, new| try testing.expect(old == new);
}

test "messages: nobody sends any to a server that has left its group" {
    var both: Both = undefined;
    try both.start();
    defer both.deinit();
    const leader = try both.large.leader();
    const writer = try leader.connect();
    defer writer.close(io);
    const listener = try (try both.small.leader()).connect();
    defer listener.close(io);
    try exchange(listener, "SUBSCRIBE news\r\n", subscribed);
    try exchange(writer, "PUBLISH news one\r\n", ":0\r\n");
    try expect_reply(listener, message("one"));
    var buffer: [64]u8 = undefined;
    const id = (try both.large.follower()).server.repl.group.?.options.id;
    try exchange(writer, try std.fmt.bufPrint(&buffer, "RAFT REMOVE {d}\r\n", .{id}), "+OK\r\n");
    const senders = &leader.server.repl.group.?.messages.senders;
    for (0..running_group.poll_count_max) |_| {
        try exchange(writer, "PUBLISH others -\r\n", ":0\r\n");
        if (senders.items.len == 2) break;
        try io.sleep(.fromMilliseconds(1), .awake);
    } else return error.NeverSo;
    try exchange(writer, "PUBLISH news two\r\n", ":0\r\n");
    try expect_reply(listener, message("two"));
}
