//! Values of every type on their way through COPY, DUMP, RESTORE, MOVE and a snapshot.

const std = @import("std");
const testing = std.testing;
const running_server = @import("running_server.zig");
const stored_data = @import("stored_data.zig");

const Crc64 = std.hash.crc.@"CRC-64/REDIS";
const Running = running_server.Running;

/// Commands that make the key `k`, one value of each type and encoding.
const values = [_][]const []const u8{
    &.{"SET k text"},
    &.{"RPUSH k a b c"},
    &.{"SADD k a b c"},
    &.{"SADD k 1 2 3"},
    &.{ "HSET k a 1 b 2", "HPEXPIREAT k 33177117420000 FIELDS 1 a" },
    &.{"ZADD k 1.5 a -inf b"},
    &.{
        "XADD k 1-1 a b c d",
        "XADD k 2-1 e f",
        "XADD k 3-1 g h",
        "XGROUP CREATE k group 0",
        "XREADGROUP GROUP group reader COUNT 2 STREAMS k >",
        "XGROUP CREATE k other $",
        "XDEL k 1-1",
    },
    &.{"PFADD k a b c"},
    &.{"JSON.SET k $ {\"a\":[1,2.5,null,\"x\"]}"},
    &.{ "TS.ADD k 1 2.5", "TS.ADD k 2 3.5" },
    &.{ "BF.ADD k a", "BF.ADD k b" },
    &.{"CF.ADD k a"},
    &.{ "CMS.INITBYDIM k 20 3", "CMS.INCRBY k a 3" },
    &.{ "TOPK.RESERVE k 3", "TOPK.ADD k a a b" },
    &.{ "TDIGEST.CREATE k", "TDIGEST.ADD k 1 2 3" },
    &.{"VADD k VALUES 3 1 2 3 a"},
};

/// The types that Redis has too, whose values are read without trust.
const checked_count = 8;

const Client = struct {
    stream: std.Io.net.Stream,
    arena_state: std.heap.ArenaAllocator,

    fn deinit(self: *Client) void {
        self.stream.close(testing.io);
        self.arena_state.deinit();
    }

    fn text(self: *Client, line: []const u8) ![]const u8 {
        const reply = try stored_data.send(self.stream, self.arena_state.allocator(), line);
        return switch (reply) {
            .simple_string, .bulk_string, .error_string => |bytes| bytes,
            else => error.UnexpectedReply,
        };
    }

    fn expect(self: *Client, number: i64, line: []const u8) !void {
        const reply = try stored_data.send(self.stream, self.arena_state.allocator(), line);
        errdefer std.debug.print("{s}: {any}\n", .{ line, reply });
        try testing.expectEqual(number, reply.integer);
    }

    fn make(self: *Client, lines: []const []const u8) ![]const u8 {
        _ = try self.text("FLUSHALL");
        for (lines) |line| {
            const reply = try stored_data.send(self.stream, self.arena_state.allocator(), line);
            errdefer std.debug.print("{s}: {any}\n", .{ line, reply });
            try testing.expect(reply != .error_string);
        }
        return self.text("DUMP k");
    }

    fn restore(self: *Client, key: []const u8, dump: []const u8) ![]const u8 {
        const words = [_][]const u8{ "RESTORE", key, "0", dump, "REPLACE" };
        const arena = self.arena_state.allocator();
        return switch (try stored_data.sendWords(self.stream, arena, &words)) {
            .simple_string, .error_string => |bytes| bytes,
            else => error.UnexpectedReply,
        };
    }
};

fn connect(running: *Running) !Client {
    return .{ .stream = try running.connect(), .arena_state = .init(testing.allocator) };
}

test "nothing of a value gets lost on its way" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    var client = try connect(&running);
    defer client.deinit();
    for (values) |lines| {
        _ = client.arena_state.reset(.retain_capacity);
        const dump = try client.make(lines);
        errdefer std.debug.print("made by {s}\n", .{lines[0]});
        try client.expect(1, "COPY k copy");
        try testing.expectEqualStrings(dump, try client.text("DUMP copy"));
        try testing.expectEqualStrings("OK", try client.restore("copy", dump));
        try testing.expectEqualStrings(dump, try client.text("DUMP copy"));
        try testing.expectEqualStrings("OK", try client.text("DEBUG RELOAD"));
        try testing.expectEqualStrings(dump, try client.text("DUMP k"));
        try client.expect(1, "MOVE k 1");
        _ = try client.text("SELECT 1");
        try testing.expectEqualStrings(dump, try client.text("DUMP k"));

        // Any value may expire
        try client.expect(1, "EXPIRE k 100");
        try client.expect(1, "COPY k k DB 0");
        _ = try client.text("SELECT 0");
        try client.expect(100, "TTL k");
        try testing.expectEqualStrings("OK", try client.text("DEBUG RELOAD"));
        try client.expect(100, "TTL k");
        try client.expect(1, "PERSIST k");
        try client.expect(-1, "TTL k");
    }
}

test "a dump that someone has made up does no harm" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    var client = try connect(&running);
    defer client.deinit();
    var random_state = std.Random.DefaultPrng.init(testing.random_seed);
    const random = random_state.random();
    const arena = client.arena_state.allocator();
    for (values[0..checked_count]) |lines| {
        for (0..300) |_| {
            _ = client.arena_state.reset(.retain_capacity);
            const dump = try arena.dupe(u8, try client.make(lines));
            var payload = dump[1 .. dump.len - 10];
            for (0..random.intRangeAtMost(usize, 1, 3)) |_| {
                const place = random.uintLessThan(usize, payload.len);
                payload[place] = switch (random.uintLessThan(u8, 3)) {
                    0 => random.int(u8),
                    1 => 0xFF,
                    else => payload[place] +% 1,
                };
            }
            const checked = dump[0 .. dump.len - 8];
            std.mem.writeInt(u64, dump[checked.len..][0..8], Crc64.hash(checked), .little);
            if (!std.mem.eql(u8, "OK", try client.restore("k", dump))) continue;
            // What was taken is a value like any other
            const taken = try client.text("DUMP k");
            try testing.expectEqualStrings("OK", try client.restore("k2", taken));
            for ([_][]const u8{
                "DEBUG OBJECT k",
                "COPY k k3",
                "XINFO STREAM k FULL",
                "XPENDING k group - + 10",
                "XREADGROUP GROUP group reader COUNT 1 STREAMS k >",
                "XTRIM k MAXLEN 0",
                "SPOP k 10",
                "HGETALL k",
                "ZPOPMIN k 10",
                "PFCOUNT k",
                "RENAME k2 k",
            }) |line| _ = try stored_data.send(client.stream, arena, line);
        }
    }
}
