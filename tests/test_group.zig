//! Servers that agree on their data (`src/group.zig`), all of them in the test process. What
//! happens when they are killed or cannot reach each other is for `group_failures.zig`.

const std = @import("std");
const testing = std.testing;
const running_server = @import("running_server.zig");
const zoltraak = @import("zoltraak");

const Io = std.Io;
const Group = zoltraak.group.Group;
const Running = running_server.Running;
const exchange = running_server.exchange;
const expect_disconnected = running_server.expect_disconnected;
const expect_reply = running_server.expect_reply;
const write_all = running_server.write_all;

const io = testing.io;
const gpa = testing.allocator;

/// Upper bound on 1 ms polls while waiting for something in the servers.
const poll_count_max = 20_000;

/// The least that there can be, for which the longest record has a little more than 1 MiB.
const log_len = 16 * 1024 * 1024;

const Cluster = struct {
    const count_max = 3;

    dir: testing.TmpDir,
    path: [:0]const u8,
    nodes_buffer: [count_max]zoltraak.group.Node,
    count: usize,
    servers: [count_max]Running,
    are_stopped: [count_max]bool,

    fn start(self: *Cluster, count: usize) !void {
        self.dir = testing.tmpDir(.{});
        errdefer self.dir.cleanup();
        self.path = try self.dir.dir.realPathFileAlloc(io, ".", gpa);
        errdefer gpa.free(self.path);
        self.count = 0;
        self.are_stopped = @splat(false);
        var ports: [2 * count_max]u16 = undefined;
        for (0..ports.len) |place| ports[place] = try portBeside(ports[0..place]);
        for (self.nodes_buffer[0..count], 0..) |*node, index| node.* = .{
            .id = @intCast(index + 1),
            .host = "127.0.0.1",
            .port = ports[2 * index],
            .group_port = ports[2 * index + 1],
        };
        errdefer self.stopAll();
        for (0..count) |index| {
            try self.startOne(index, count);
            self.count += 1;
        }
    }

    /// A free port that is none of `others`.
    fn portBeside(others: []const u16) !u16 {
        while (true) {
            const port = try running_server.free_port();
            if (std.mem.findScalar(u16, others, port) == null) return port;
        }
    }

    fn startOne(self: *Cluster, index: usize, count: usize) !void {
        const node = &self.nodes_buffer[index];
        const server = try zoltraak.server.Server.init(gpa, io, .{ .port = node.port });
        const path = try std.fmt.allocPrint(gpa, "{s}/{d}", .{ self.path, node.id });
        defer gpa.free(path);
        _ = Group.open(gpa, server, &.{
            .id = node.id,
            .nodes = self.nodes_buffer[0..count],
            .name = "test",
            .timeout_ms = 200,
            .log_bytes_max = log_len,
            .path = path,
            .has_sync = false,
        }) catch |err| {
            server.deinit();
            return err;
        };
        try self.servers[index].serveWith(server);
        self.are_stopped[index] = false;
    }

    fn stopOne(self: *Cluster, index: usize) void {
        const running = &self.servers[index];
        running.stop_event.set(io);
        running.serving.await(io) catch {};
        running.server.repl.group.?.close();
        running.server.deinit();
        self.are_stopped[index] = true;
    }

    fn stopAll(self: *Cluster) void {
        for (0..self.count) |index| if (!self.are_stopped[index]) self.stopOne(index);
    }

    fn deinit(self: *Cluster) void {
        self.stopAll();
        gpa.free(self.path);
        self.dir.cleanup();
    }

    /// The server that leads.
    fn leader(self: *Cluster) !*Running {
        for (0..poll_count_max) |_| {
            for (self.servers[0..self.count], self.are_stopped[0..self.count]) |*running, is_stopped| {
                if (!is_stopped and running.server.repl.group.?.host.leads()) return running;
            }
            try io.sleep(.fromMilliseconds(1), .awake);
        }
        return error.NoLeader;
    }

    /// Another one, which knows who leads.
    fn follower(self: *Cluster) !*Running {
        const leading = try self.leader();
        for (self.servers[0..self.count], self.are_stopped[0..self.count]) |*running, is_stopped| {
            if (is_stopped or running == leading) continue;
            const client = try running.connect();
            defer client.close(io);
            for (0..poll_count_max) |_| {
                if (running.server.repl.link == .up) return running;
                try io.sleep(.fromMilliseconds(1), .awake);
            }
        }
        return error.NoFollower;
    }
};

/// For replies that nobody knows before, and that come as a whole.
fn ask(client: Io.net.Stream, request: []const u8, buffer: []u8) ![]const u8 {
    try write_all(client, request);
    var data = [_][]u8{buffer};
    return buffer[0..try client.read(io, &data)];
}

/// Ask until the reply is that one: a server that does not lead has everything a little later.
fn expectSoon(client: Io.net.Stream, request: []const u8, reply_expected: []const u8) !void {
    var buffer: [4096]u8 = undefined;
    for (0..poll_count_max) |_| {
        const reply = try ask(client, request, &buffer);
        if (std.mem.eql(u8, reply, reply_expected)) return;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    return error.NeverSo;
}

test "group: one server has its data again after a restart" {
    var cluster: Cluster = undefined;
    try cluster.start(1);
    defer cluster.deinit();
    {
        const client = try (try cluster.leader()).connect();
        defer client.close(io);
        try exchange(client, "SET a 1\r\nSELECT 3\r\nRPUSH l x y z\r\n", "+OK\r\n+OK\r\n:3\r\n");
        try exchange(client, "MULTI\r\nINCR n\r\nLPOP l\r\nEXEC\r\n", "+OK\r\n" ++
            "+QUEUED\r\n+QUEUED\r\n*2\r\n:1\r\n$1\r\nx\r\n");
        try exchange(client, "FUNCTION LOAD \"#!lua name=lib\\n" ++
            "redis.register_function('f', function() return 7 end)\"\r\n", "$3\r\nlib\r\n");
        try exchange(client, "SET gone 1 PX 1\r\nSET stays 1 PX 100000\r\n", "+OK\r\n+OK\r\n");
    }
    cluster.stopOne(0);
    try cluster.startOne(0, 1);
    const client = try (try cluster.leader()).connect();
    defer client.close(io);
    try exchange(client, "GET a\r\nSELECT 3\r\nLRANGE l 0 -1\r\nGET n\r\n", "$1\r\n1\r\n+OK\r\n" ++
        "*2\r\n$1\r\ny\r\n$1\r\nz\r\n$1\r\n1\r\n");
    try exchange(client, "FCALL f 0\r\nEXISTS gone stays\r\n", ":7\r\n:1\r\n");
}

test "group: only the server that leads runs commands, and the others say which one that is" {
    var cluster: Cluster = undefined;
    try cluster.start(3);
    defer cluster.deinit();
    const leader = try cluster.leader();
    const client = try leader.connect();
    defer client.close(io);
    try exchange(client, "SET a 1\r\nWAIT 2 0\r\n", "+OK\r\n:2\r\n");

    const follower = try cluster.follower();
    const other = try follower.connect();
    defer other.close(io);
    var refusal_buffer: [128]u8 = undefined;
    const refusal = try std.fmt.bufPrint(&refusal_buffer, "-READONLY You can't use a replica for " ++
        "that. 127.0.0.1:{d} leads the group\r\n", .{leader.port});
    for ([_][]const u8{
        "GET a\r\n",       "SET a 2\r\n",           "DBSIZE\r\n", "EVAL \"return 1\" 0\r\n",
        "SUBSCRIBE c\r\n", "PUBLISH c message\r\n",
    }) |request| try exchange(other, request, refusal);
    try exchange(other, "PING\r\n", "+PONG\r\n");
    // What is refused in a transaction makes it fail
    try exchange(other, "MULTI\r\nSET a 2\r\n", "+OK\r\n");
    try expect_reply(other, refusal);
    try exchange(other, "EXEC\r\n", "-EXECABORT Transaction discarded because of: ");
    try expect_reply(other, refusal[1..]);

    // Who does not mind can read there
    try exchange(other, "READONLY\r\n", "+OK\r\n");
    try expectSoon(other, "GET a\r\n", "$1\r\n1\r\n");
    try exchange(other, "SET a 2\r\n", refusal);
    try exchange(other, "READWRITE\r\n", "+OK\r\n");
    try exchange(other, "GET a\r\n", refusal);

    const not_here = "-ERR This server is one of a group (raft-nodes), where that is not possible\r\n";
    try exchange(client, "REPLICAOF NO ONE\r\n", not_here);
    try exchange(other, "REPLICAOF NO ONE\r\n", not_here);
    try exchange(client, "BGREWRITEAOF\r\n", not_here);
}

test "group: every server says who leads, as a Sentinel does" {
    var cluster: Cluster = undefined;
    try cluster.start(3);
    defer cluster.deinit();
    const leader = try cluster.leader();
    const port = leader.port;
    const other = try (try cluster.follower()).connect();
    defer other.close(io);
    const request = "SENTINEL get-master-addr-by-name test\r\n";
    var reply_buffer: [64]u8 = undefined;
    const address = "*2\r\n$9\r\n127.0.0.1\r\n$5\r\n{d}\r\n";
    const reply = try std.fmt.bufPrint(&reply_buffer, address, .{port});
    {
        const client = try leader.connect();
        defer client.close(io);
        var buffer: [4096]u8 = undefined;
        for ([_]Io.net.Stream{ client, other }) |asked| {
            try expectSoon(asked, request, reply);
            const masters = try ask(asked, "SENTINEL MASTERS\r\n", &buffer);
            try testing.expect(std.mem.startsWith(u8, masters, "*1\r\n*28\r\n$4\r\nname\r\n$4\r\ntest"));
            try testing.expect(std.mem.find(u8, masters, "$5\r\nflags\r\n$6\r\nmaster\r\n") != null);
            const replicas = try ask(asked, "SENTINEL REPLICAS test\r\n", &buffer);
            try testing.expect(std.mem.startsWith(u8, replicas, "*2\r\n*24\r\n"));
            const sentinels = try ask(asked, "SENTINEL SENTINELS test\r\n", &buffer);
            try testing.expect(std.mem.startsWith(u8, sentinels, "*2\r\n*18\r\n"));
        }
    }
    try exchange(other, "SENTINEL get-master-addr-by-name mymaster\r\n", "*-1\r\n");
    try exchange(other, "SENTINEL MASTER mymaster\r\n", "-ERR No such master with that name\r\n");
    try exchange(other, "SENTINEL FAILOVER test\r\n", "-ERR This server is one of a group " ++
        "(raft-nodes), where that is not possible\r\n");

    try exchange(other, "SUBSCRIBE +switch-master\r\n", "*3\r\n$9\r\nsubscribe\r\n" ++
        "$14\r\n+switch-master\r\n:1\r\n");
    for (cluster.servers[0..3], 0..) |*running, index| if (running == leader) cluster.stopOne(index);
    const next = try cluster.leader();
    var message_buffer: [128]u8 = undefined;
    const message = "*3\r\n$7\r\nmessage\r\n$14\r\n+switch-master\r\n$36\r\n" ++
        "test 127.0.0.1 {d} 127.0.0.1 {d}\r\n";
    try expect_reply(other, try std.fmt.bufPrint(&message_buffer, message, .{ port, next.port }));
}

test "group: all servers get what chance and time have done on the one that leads" {
    var cluster: Cluster = undefined;
    try cluster.start(3);
    defer cluster.deinit();
    const client = try (try cluster.leader()).connect();
    defer client.close(io);
    const other = try (try cluster.follower()).connect();
    defer other.close(io);
    try exchange(other, "READONLY\r\n", "+OK\r\n");

    try exchange(client, "SADD s 1 2 3 4 5 6 7 8 9\r\n", ":9\r\n");
    var buffer: [64]u8 = undefined;
    for (0..8) |_| _ = try ask(client, "SPOP s\r\n", &buffer);
    try expectSoon(other, "SMEMBERS s\r\n", try ask(client, "SMEMBERS s\r\n", &buffer));

    try exchange(client, "EVAL \"redis.call('SET', 'r', math.random(1000000)) return " ++
        "redis.call('SET', 't', redis.call('TIME')[2])\" 0\r\n", "+OK\r\n");
    for ([_][]const u8{ "GET r\r\n", "GET t\r\n" }) |request| {
        try expectSoon(other, request, try ask(client, request, &buffer));
    }

    try exchange(client, "SET short 1 PX 20\r\n", "+OK\r\n");
    try expectSoon(client, "DBSIZE\r\n", ":3\r\n");
    try expectSoon(other, "DBSIZE\r\n", ":3\r\n");
}

test "group: a command that is too long for the log is refused before it changes anything" {
    var cluster: Cluster = undefined;
    try cluster.start(1);
    defer cluster.deinit();
    const client = try (try cluster.leader()).connect();
    defer client.close(io);
    const refusal = "-ERR That is more than the log of the group takes at once. " ++
        "raft-log-size has to be ten times as much on all servers\r\n";
    const value: [700 * 1024]u8 = @splat('v');
    const set_long = std.fmt.comptimePrint("*3\r\n$3\r\nSET\r\n$1\r\nl\r\n${d}\r\n", .{2 * value.len});
    try write_all(client, set_long);
    for (0..2) |_| try write_all(client, &value);
    try exchange(client, "\r\nEXISTS l\r\n", refusal ++ ":0\r\n");

    const append = std.fmt.comptimePrint("*3\r\n$6\r\nAPPEND\r\n$1\r\nl\r\n${d}\r\n", .{value.len});
    try write_all(client, "MULTI\r\nSET a 1\r\n");
    for (0..2) |_| {
        try write_all(client, append);
        try write_all(client, &value);
        try write_all(client, "\r\n");
    }
    try expect_reply(client, "+OK\r\n+QUEUED\r\n+QUEUED\r\n" ++ refusal);
    try exchange(client, "EXEC\r\nEXISTS a l\r\n", "-EXECABORT Transaction discarded because of " ++
        "previous errors.\r\n:0\r\n");

    // A script keeps what it has done before
    try write_all(client, "EVAL \"local v = string.rep('v', 700000) redis.call('SET', 'one', v) " ++
        "redis.call('SET', 'two', v)\" 0\r\n");
    try expect_reply(client, "-ERR That is more than the log of the group takes at once.");
    var rest: [256]u8 = undefined;
    _ = try ask(client, "", &rest);
    try exchange(client, "EXISTS one two\r\n", ":1\r\n");
}

test "group: what turns out too long when it is done is undone, and nobody is told of it" {
    var cluster: Cluster = undefined;
    try cluster.start(3);
    defer cluster.deinit();
    const leader = try cluster.leader();
    const client = try leader.connect();
    defer client.close(io);
    const value: [300 * 1024]u8 = @splat('v');
    for ("12345") |member| {
        try write_all(client, std.fmt.comptimePrint(
            "*3\r\n$4\r\nSADD\r\n$1\r\ns\r\n${d}\r\n",
            .{value.len + 1},
        ));
        try write_all(client, &value);
        try exchange(client, &.{ member, '\r', '\n' }, ":1\r\n");
    }
    // Both wait on a server that will lead no more
    const waiting = try leader.connect();
    defer waiting.close(io);
    try write_all(waiting, "BLPOP queue 0\r\n");
    const listening = try leader.connect();
    defer listening.close(io);
    try exchange(listening, "SUBSCRIBE c\r\n", "*3\r\n$9\r\nsubscribe\r\n$1\r\nc\r\n:1\r\n");
    while (!leader.server.turn.hasObservers()) try io.sleep(.fromMilliseconds(1), .awake);

    // All five are more than one record takes, but SPOP has to find that out by itself
    try write_all(client, "SPOP s 5\r\n");
    try expect_disconnected(client);
    try expect_disconnected(waiting);
    try expect_disconnected(listening);

    const next = try (try cluster.leader()).connect();
    defer next.close(io);
    try exchange(next, "SCARD s\r\nRPUSH queue 1\r\n", ":5\r\n:1\r\n");
    for (cluster.servers[0..cluster.count]) |*running| {
        const reader = try running.connect();
        defer reader.close(io);
        try exchange(reader, "READONLY\r\n", "+OK\r\n");
        try expectSoon(reader, "SCARD s\r\n", ":5\r\n");
        try expectSoon(reader, "LLEN queue\r\n", ":1\r\n");
    }
}
