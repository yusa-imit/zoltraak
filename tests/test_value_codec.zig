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
    &.{ "TS.CREATE k LABELS a b", "TS.ADD k 1 2.5", "TS.ADD k 2 3.5" },
    &.{ "BF.ADD k a", "BF.ADD k b" },
    &.{"CF.ADD k a"},
    &.{ "CMS.INITBYDIM k 20 3", "CMS.INCRBY k a 3" },
    &.{ "TOPK.RESERVE k 3", "TOPK.ADD k a a b" },
    &.{ "TDIGEST.CREATE k", "TDIGEST.ADD k 1 2 3" },
    &.{"VADD k VALUES 3 1 2 3 a"},
};

/// Commands that look at every part of a value `k` of some type, and add to it.
const uses = [_][]const u8{
    "DEBUG OBJECT k",
    "MEMORY USAGE k",
    "COPY k k3",
    "XINFO STREAM k FULL",
    "XPENDING k group - + 10",
    "XREADGROUP GROUP group reader COUNT 1 STREAMS k >",
    "XTRIM k MAXLEN 0",
    "SPOP k 10",
    "HGETALL k",
    "ZPOPMIN k 10",
    "PFCOUNT k",
    "JSON.GET k",
    "TS.INFO k",
    "TS.MGET FILTER a=b",
    "TS.RANGE k - + AGGREGATION avg 1000",
    "TS.INCRBY k 5 1",
    "TS.DEL k 0 9",
    "BF.INFO k",
    "BF.SCANDUMP k 0",
    "BF.MADD k c d e",
    "BF.EXISTS k a",
    "CF.INFO k",
    "CF.SCANDUMP k 0",
    "CF.INSERT k ITEMS b c d",
    "CF.DEL k a",
    "CMS.INFO k",
    "CMS.INCRBY k b 1",
    "CMS.QUERY k a",
    "TOPK.INFO k",
    "TOPK.ADD k c d",
    "TOPK.LIST k WITHCOUNT",
    "TDIGEST.INFO k",
    "TDIGEST.RANK k 2",
    "TDIGEST.CDF k 2",
    "TDIGEST.QUANTILE k 0 0.5 1",
    "TDIGEST.TRIMMED_MEAN k 0.1 0.9",
    "TDIGEST.ADD k 4",
    "TDIGEST.MERGE k4 1 k",
    "VINFO k",
    "VSIM k VALUES 3 1 2 3 WITHSCORES",
    "VADD k VALUES 3 1 1 1 b",
    "VREM k a",
    "RENAME k2 k",
};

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

/// The test's allocator, but with no memory left for a large piece. A made-up filter may have a
/// size of gigabytes.
const small_pieces: std.mem.Allocator = .{ .ptr = undefined, .vtable = &.{
    .alloc = struct {
        fn alloc(_: *anyopaque, len: usize, alignment: std.mem.Alignment, address: usize) ?[*]u8 {
            if (len > 64 * 1024 * 1024) return null;
            return testing.allocator.rawAlloc(len, alignment, address);
        }
    }.alloc,
    .resize = std.mem.Allocator.noResize,
    .remap = std.mem.Allocator.noRemap,
    .free = struct {
        fn free(_: *anyopaque, memory: []u8, alignment: std.mem.Alignment, address: usize) void {
            testing.allocator.rawFree(memory, alignment, address);
        }
    }.free,
} };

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

/// Change a few bytes, or a number of eight.
fn changeBytes(random: std.Random, bytes: []u8) void {
    for (0..random.intRangeAtMost(usize, 1, 3)) |_| {
        const place = random.uintLessThan(usize, bytes.len);
        switch (random.uintLessThan(u8, 5)) {
            0 => bytes[place] = random.int(u8),
            1 => bytes[place] = 0,
            2 => bytes[place] = 0xFF,
            3 => bytes[place] +%= 1,
            else => {
                const numbers = [_]u64{
                    0,
                    1 << 31,
                    1 << 61,
                    std.math.maxInt(i64),
                    std.math.maxInt(u64),
                    @bitCast(std.math.nan(f64)),
                    @bitCast(-std.math.inf(f64)),
                };
                const number = numbers[random.uintLessThan(usize, numbers.len)];
                const size = @min(8, bytes.len - place);
                @memcpy(bytes[place..][0..size], std.mem.asBytes(&number)[0..size]);
            },
        }
    }
}

test "a dump that someone has made up does no harm" {
    var running: Running = undefined;
    try running.startWith(small_pieces, null);
    defer running.deinit();
    var client = try connect(&running);
    defer client.deinit();
    var random_state = std.Random.DefaultPrng.init(testing.random_seed);
    const random = random_state.random();
    const arena = client.arena_state.allocator();
    for (values) |lines| {
        for (0..100) |_| {
            _ = client.arena_state.reset(.retain_capacity);
            const dump = try arena.dupe(u8, try client.make(lines));
            changeBytes(random, dump[1 .. dump.len - 10]);
            const checked = dump[0 .. dump.len - 8];
            std.mem.writeInt(u64, dump[checked.len..][0..8], Crc64.hash(checked), .little);
            if (!std.mem.eql(u8, "OK", try client.restore("k", dump))) continue;
            // What was taken is a value like any other
            const taken = try client.text("DUMP k");
            try testing.expectEqualStrings("OK", try client.restore("k2", taken));
            for (uses) |line| {
                errdefer std.debug.print("{s} of {s}: {x}\n", .{ line, lines[0], dump });
                _ = try stored_data.send(client.stream, arena, line);
            }
        }
    }
}
