//! Which commands change a key, for a transaction that watches it and for a client that keeps a copy
//! of its value. Redis 7.0 has given all these answers.

const std = @import("std");
const testing = std.testing;
const running_server = @import("running_server.zig");
const stored_data = @import("stored_data.zig");
const zoltraak = @import("zoltraak");

const Io = std.Io;
const Running = running_server.Running;

/// Steps before, a key, and a command of another client.
const Change = struct { []const []const u8, []const u8, []const u8 };

const delivered = [_][]const u8{
    "XADD s 1-1 a b", "XGROUP CREATE s g 0", "XREADGROUP GROUP g c STREAMS s >",
};

const changing = [_]Change{
    .{ &.{}, "s", "XGROUP CREATE s g 0 MKSTREAM" },
    .{ &.{"XADD s 1-1 a b"}, "s", "XDEL s 1-1" },
    .{ &.{"XADD s 1-1 a b"}, "s", "XTRIM s MAXLEN 0" },
    .{ &.{"SET b 1"}, "c", "COPY b c" },
    .{ &.{"SET b 1"}, "b", "MOVE b 1" },
    .{ &.{"SET b 1"}, "b", "RENAME b c" },
    .{ &.{"SET b 1"}, "c", "RENAME b c" },
    .{ &.{"SET b 1"}, "b", "RENAMENX b c" },
    .{ &.{"SET b 1"}, "b", "EXPIRE b 100" },
    .{ &.{"SET b 1"}, "b", "EXPIRE b -1" },
    .{ &.{"SET b 1 EX 100"}, "b", "PERSIST b" },
    .{ &.{"SET b 1 EX 100"}, "b", "GETEX b PERSIST" },
    .{ &.{"SET b 1"}, "b", "GETEX b EX 10" },
    .{ &.{"SET b 1"}, "b", "GETDEL b" },
    .{ &.{ "SADD x 1", "SADD y 1" }, "x", "SMOVE x y 1" },
    .{ &.{ "SADD x 1", "SADD y 2" }, "y", "SMOVE x y 1" },
    .{ &.{"SADD x 1"}, "x", "SPOP x 1" },
    .{ &.{"SADD x 1"}, "y", "SINTERSTORE y x x" },
    .{ &.{ "RPUSH k 1", "RPUSH l 1" }, "k", "LMPOP 2 k l LEFT" },
    .{ &.{"RPUSH k 1"}, "l", "LMOVE k l LEFT LEFT" },
    .{ &.{"RPUSH k 1"}, "k", "LTRIM k 0 -1" },
    .{ &.{"RPUSH k 1"}, "k", "LSET k 0 1" },
    .{ &.{"RPUSH k 2 1"}, "l", "SORT k STORE l" },
    .{ &.{"RPUSH l 2 1"}, "l", "SORT k STORE l" },
    .{ &.{"ZADD z 1 a"}, "z", "ZPOPMIN z" },
    .{ &.{"ZADD z 1 a"}, "y", "ZRANGESTORE y z 0 -1" },
    .{ &.{"HSET h a 1"}, "h", "HSET h a 1" },
    .{ &.{"HSET h a 1"}, "h", "HINCRBY h a 0" },
    .{ &.{"PFADD p a"}, "q", "PFMERGE q p" },
    .{ &.{"SET b 1"}, "b", "SET b 1 XX" },
    .{ &.{"SET b 1"}, "b", "FLUSHDB" },
    .{ &.{"GEOADD g 1 1 a"}, "h", "GEOSEARCHSTORE h g FROMMEMBER a BYRADIUS 1 m" },
    .{ &.{"GEOADD g 1 1 a"}, "h", "GEORADIUS g 1 1 1 m STORE h" },
};

const not_changing = [_]Change{
    .{ &.{"SET a 1"}, "none", "DEL a none" },
    .{ &.{"SET a 1"}, "none", "UNLINK a none" },
    .{ &.{ "XADD s 1-1 a b", "XGROUP CREATE s g 0" }, "s", "XGROUP CREATE s h 0" },
    .{ &.{ "XADD s 1-1 a b", "XGROUP CREATE s g 0" }, "s", "XGROUP DESTROY s g" },
    .{ &.{ "XADD s 1-1 a b", "XGROUP CREATE s g 0" }, "s", "XGROUP SETID s g $" },
    .{ &.{ "XADD s 1-1 a b", "XGROUP CREATE s g 0" }, "s", "XGROUP CREATECONSUMER s g c" },
    .{ &.{ "XADD s 1-1 a b", "XGROUP CREATE s g 0" }, "s", "XREADGROUP GROUP g c STREAMS s >" },
    .{ &delivered, "s", "XACK s g 1-1" },
    .{ &delivered, "s", "XCLAIM s g d 0 1-1" },
    .{ &delivered, "s", "XAUTOCLAIM s g d 0 0" },
    .{ &delivered, "s", "XGROUP DELCONSUMER s g c" },
    .{ &.{"XADD s 1-1 a b"}, "s", "XSETID s 2-1" },
    .{ &.{"XADD s 1-1 a b"}, "s", "XTRIM s MAXLEN 5" },
    .{ &.{"SET b 1"}, "b", "COPY b c" },
    .{ &.{"SET b 1"}, "b", "GETEX b" },
    .{ &.{"SET b 1"}, "b", "TOUCH b" },
    .{ &.{"SET b 1"}, "b", "SETBIT b 1 0" },
    .{ &.{"SET b 1"}, "b", "BITFIELD b GET u8 0" },
    .{ &.{"SET b 1"}, "b", "BITFIELD b SET u8 0 49" },
    .{ &.{ "SADD x 1", "SADD y 1" }, "y", "SMOVE x y 1" },
    .{ &.{"SADD x 1"}, "x", "SADD x 1" },
    .{ &.{"SADD x 1"}, "x", "SREM x 2" },
    .{ &.{"SADD x 1"}, "x", "SPOP x 0" },
    .{ &.{"SADD x 1"}, "y", "SDIFFSTORE y x x" },
    .{ &.{"SADD x 1"}, "x", "SINTERSTORE y x x" },
    .{ &.{ "RPUSH k 1", "RPUSH l 1" }, "l", "LMPOP 2 k l LEFT" },
    .{ &.{ "RPUSH k 1", "RPUSH l 1" }, "l", "BLPOP k l 1" },
    .{ &.{"RPUSH k 1"}, "k", "LREM k 0 5" },
    .{ &.{"RPUSH k 2 1"}, "k", "SORT k" },
    .{ &.{"RPUSH k 2 1"}, "k", "SORT k STORE l" },
    .{ &.{}, "l", "SORT k STORE l" },
    .{ &.{"ZADD z 1 a"}, "z", "ZADD z 1 a" },
    .{ &.{"ZADD z 1 a"}, "z", "ZADD z NX 2 a" },
    .{ &.{ "ZADD z 1 a", "ZADD y 1 a" }, "y", "ZMPOP 2 z y MIN" },
    .{ &.{"ZADD z 1 a"}, "y", "ZRANGESTORE y z 5 6" },
    .{ &.{"HSET h a 1"}, "h", "HDEL h b" },
    .{ &.{"PFADD p a"}, "p", "PFADD p a" },
    .{ &.{"SET b 1"}, "b", "SET b 2 NX" },
    .{ &.{"SET b 1"}, "b", "MSETNX b 1 c 1" },
    .{ &.{"SET b 1"}, "c", "MSETNX b 1 c 1" },
    .{ &.{}, "b", "SWAPDB 0 1" },
    .{ &.{"SET b 1"}, "b", "SWAPDB 1 2" },
    .{ &.{"SET b 1"}, "b", "FUNCTION FLUSH" },
    .{ &.{"SET b 1"}, "b", "PUBLISH b b" },
    .{ &.{"GEOADD g 1 1 a"}, "g", "GEORADIUS g 1 1 1 m STORE h" },
};

const Clients = struct {
    watching: Io.net.Stream,
    /// Speaks RESP3 and has sent CLIENT TRACKING ON.
    reading: Io.net.Stream,
    reader: Io.net.Stream.Reader,
    buffer: [4096]u8,
    writing: Io.net.Stream,

    /// Whether EXEC does nothing because of the change, and the other client hears of it.
    fn check(self: *Clients, change: Change, expected: bool) !void {
        var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
        defer arena_state.deinit();
        const arena = arena_state.allocator();
        const steps, const key, const line = change;
        errdefer std.debug.print("{s} after WATCH {s}\n", .{ line, key });
        for ([_][]const u8{ "FLUSHALL", "FUNCTION FLUSH" }) |step| {
            _ = try stored_data.send(self.writing, arena, step);
        }
        for (steps) |step| {
            const reply = try stored_data.send(self.writing, arena, step);
            try testing.expect(reply != .failure);
        }
        _ = try stored_data.sendWords(self.watching, arena, &.{ "WATCH", key });
        _ = try self.read(arena, try std.fmt.allocPrint(arena, "EXISTS {s}", .{key}));
        const reply = try stored_data.send(self.writing, arena, line);
        try testing.expect(reply != .failure);
        for ([_][]const u8{ "MULTI", "PING" }) |step| {
            _ = try stored_data.send(self.watching, arena, step);
        }
        const outcome = try stored_data.send(self.watching, arena, "EXEC");
        try testing.expectEqual(expected, outcome == .nil);
        const messages_count = try self.read(arena, "PING");
        try testing.expectEqual(expected, messages_count == 1);
    }

    /// Send a command, and return how many messages came before the answer.
    fn read(self: *Clients, arena: std.mem.Allocator, line: []const u8) !usize {
        try running_server.write_all(self.reading, line);
        try running_server.write_all(self.reading, "\r\n");
        var messages_count: usize = 0;
        while (try zoltraak.Reply.read(arena, &self.reader.interface) == .push) {
            messages_count += 1;
        }
        return messages_count;
    }
};

test "WATCH and CLIENT TRACKING know what changes a key, and what does not" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    var clients: Clients = undefined;
    clients.watching = try running.connect();
    defer clients.watching.close(testing.io);
    clients.reading = try running.connect();
    defer clients.reading.close(testing.io);
    try running_server.speak_resp3(clients.reading);
    try running_server.exchange(clients.reading, "CLIENT TRACKING ON\r\n", "+OK\r\n");
    clients.reader = clients.reading.reader(testing.io, &clients.buffer);
    clients.writing = try running.connect();
    defer clients.writing.close(testing.io);
    for (changing) |change| try clients.check(change, true);
    for (not_changing) |change| try clients.check(change, false);
}
