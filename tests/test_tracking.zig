//! A client that keeps copies of keys hears of every change to them.

const std = @import("std");
const testing = std.testing;
const answers = @import("answers.zig");
const running_server = @import("running_server.zig");
const stored_data = @import("stored_data.zig");

const Io = std.Io;
const Running = running_server.Running;
const exchange = running_server.exchange;

/// Steps before the key is read, the command that reads `k`, and one that changes it.
const Change = struct { []const []const u8, []const u8, []const u8 };

const changes = [_]Change{
    .{ &.{}, "GET k", "SET k v" },
    .{ &.{"SET k 1"}, "GET k", "INCR k" },
    .{ &.{"SET k 1"}, "MGET none k", "APPEND k x" },
    .{ &.{"SET k 1"}, "STRLEN k", "EXPIRE k 100" },
    .{ &.{"SET k 1"}, "EXISTS k", "DEL k" },
    .{ &.{"SET k 1"}, "GET k", "RENAME k other" },
    .{ &.{ "SET k 1", "SET other 2" }, "GET k", "RENAME other k" },
    .{ &.{"RPUSH k a b"}, "LRANGE k 0 -1", "LPUSH k c" },
    .{ &.{"RPUSH k a b"}, "LLEN k", "LMOVE k other LEFT LEFT" },
    .{ &.{"RPUSH k a b"}, "LINDEX k 0", "LMPOP 2 none k LEFT" },
    .{ &.{"RPUSH k a b"}, "LRANGE k 0 -1", "LTRIM k 1 1" },
    .{ &.{"SADD k a b"}, "SMEMBERS k", "SADD k c" },
    .{ &.{"SADD k a b"}, "SISMEMBER k a", "SPOP k" },
    .{ &.{"SADD other a b"}, "SMEMBERS k", "SUNIONSTORE k other" },
    .{ &.{"HSET k f v"}, "HGETALL k", "HSET k f w" },
    .{ &.{"HSET k f v"}, "HGET k f", "HDEL k f" },
    .{ &.{"ZADD k 1 a"}, "ZRANGE k 0 -1", "ZINCRBY k 1 a" },
    .{ &.{"ZADD k 1 a"}, "ZSCORE k a", "ZPOPMIN k" },
    .{ &.{"XADD k 1-1 f v"}, "XRANGE k - +", "XADD k 2-1 f v" },
    .{ &.{"SETBIT k 1 1"}, "GETBIT k 1", "BITOP NOT k k" },
};

test "every write tells the clients that have read the key" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const writer = try running.connect();
    defer writer.close(testing.io);
    const reader = try running.connect();
    defer reader.close(testing.io);
    try running_server.speak_resp3(reader);
    try exchange(reader, "CLIENT TRACKING ON\r\n", "+OK\r\n");

    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    for (changes) |change| {
        errdefer std.debug.print("{s}\n", .{change[2]});
        try answers.expect(writer, &.{.{ "FLUSHALL", "OK" }});
        for (change[0]) |line| _ = try stored_data.send(writer, arena, line);
        try running_server.run_unread(reader, change[1]);
        const reply = try stored_data.send(writer, arena, change[2]);
        try testing.expect(reply != .error_string);
        const push = ">2\r\n$10\r\ninvalidate\r\n*1\r\n$1\r\nk\r\n";
        try exchange(reader, "PING\r\n", push ++ "+PONG\r\n");
        // It has to read the key again to hear of the next change
        _ = try stored_data.send(writer, arena, change[2]);
        try exchange(reader, "PING\r\n", "+PONG\r\n");
    }
}

test "a write that changes nothing tells nobody" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const writer = try running.connect();
    defer writer.close(testing.io);
    const reader = try running.connect();
    defer reader.close(testing.io);
    try running_server.speak_resp3(reader);
    try exchange(reader, "CLIENT TRACKING ON\r\n", "+OK\r\n");
    try answers.expect(writer, &.{ .{ "SADD k a", "1" }, .{ "SADD other a", "1" } });
    try exchange(reader, "SCARD k\r\n", ":1\r\n");
    try answers.expect(writer, &.{
        .{ "SADD k a", "0" },
        .{ "SREM k b", "0" },
        .{ "SMOVE k other b", "0" },
        .{ "SET k v NX", "nil" },
        .{ "SREM other a", "1" },
        .{ "RPUSH l a", "1" },
    });
    try exchange(reader, "LLEN none\r\n", ":0\r\n");
    try answers.expect(writer, &.{
        .{ "LMPOP 2 none l LEFT", "[l [a]]" },
        .{ "LINSERT l BEFORE x y", "0" },
    });
    try exchange(reader, "PING\r\n", "+PONG\r\n");
}

test "a client does not hear of its own writes if it asked for that" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try running_server.speak_resp3(client);
    try exchange(client, "CLIENT TRACKING ON NOLOOP\r\n", "+OK\r\n");
    try exchange(client, "LLEN k\r\nLPUSH k a\r\nPING\r\n", ":0\r\n:1\r\n+PONG\r\n");
    const other = try running.connect();
    defer other.close(testing.io);
    try exchange(client, "LLEN k\r\n", ":1\r\n");
    try answers.expect(other, &.{.{ "LPUSH k b", "2" }});
    const push = ">2\r\n$10\r\ninvalidate\r\n*1\r\n$1\r\nk\r\n";
    try exchange(client, "PING\r\n", push ++ "+PONG\r\n");
}
