//! Values of every type on their way through COPY, DUMP, RESTORE, MOVE and a snapshot, and those of
//! real servers through RESTORE.

const std = @import("std");
const testing = std.testing;
const answers = @import("answers.zig");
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

/// What DUMP says in Redis 7.0 and Valkey 7.2, in hexadecimal digits, and what makes the same here.
const foreign_dumps = [_]struct { []const u8, []const u8 }{
    .{
        "00c0fb0a0049c4c6f4d7263f68",
        "SET k -5",
    },
    .{
        "00c12c010a00954261f265825c10",
        "SET k 300",
    },
    .{
        "00c2a08601000a00f12403506f2fa674",
        "SET k 100000",
    },
    .{
        "0004746578740a007cf3266dcab5a531",
        "SET k text",
    },
    .{
        "00c30a405002616261e042010161620a00949d5f0eb1dea445",
        "SET k ababababababababababababababababababababababababababababababababababab" ++
            "ababababab",
    },
    .{
        "120102c32940871a87000000060001018374776f04c12c02f290eefe04f400f2052a01201903" ++
            "09e06478e05a000166ff0a0056dfb4b0b69fabbc",
        "RPUSH k 1 two 300 -70000 5000000000 xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx" ++
            "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx",
    },
    .{
        "1203020d0d0000000200816102816202ff020d0d0000000200816302816402ff020a0a000000" ++
            "0100816502ff0a00ec5236a76020a1db",
        "RPUSH k a b c d e",
    },
    .{
        "0bc31f280408000000042003000120034000002ca008017011a00802f2052a200900000a0062" ++
            "c9094bbee7a8e5",
        "SADD k 1 300 70000 5000000000",
    },
    .{
        "0b0e0200000003000000010002002c010a00e510b28e7b9529aa",
        "SADD k 1 2 300",
    },
    .{
        "02030161016301620a000d7e8a014cfe326c",
        "SADD k a c b",
    },
    .{
        "1410100000000300816102816202816302ff0b006d355467cb089937",
        "SADD k a b c",
    },
    .{
        "111d1d0000000600816202dffe0281610283312e350481630283696e6604ff0a007356ad6cc2" ++
            "484ad0",
        "ZADD k 1.5 a -2 b inf c",
    },
    .{
        "05030163000000000000f07f0161000000000000f83f016200000000000000c00a00170b8c46" ++
            "1df7aee4",
        "ZADD k 1.5 a -2 b inf c",
    },
    .{
        "101414000000040081610201018162028374776f04ff0a000428b525e1e26b12",
        "HSET k a 1 b two",
    },
    .{
        "04020161c00101620374776f0a0052482eb7e6572327",
        "HSET k a 1 b two",
    },
    .{
        "001b48594c4c01000000000000000000008060f38050b1844bfb80425a0a009f590c06b64970" ++
            "49",
        "PFADD k a b c",
    },
};

/// XADD k 1-1 a 1 b 2, 1-2 a 3 b 4, 5-0 c 5 and 6-0 a 6 b 7, of which 1-2 is deleted. The group g has
/// given 1-1 to r1 and 5-0 to r2, and h begins after 5-0. From Redis 7.0, and from Valkey 7.2.
const foreign_streams = [_][]const u8{
    "13011000000000000000010000000000000001404a4a0000001f000301010102018161028162" ++
        "02000102010001000101010201050103010001010103010401050100010401dfff0201018163" ++
        "020501060102010501dfff02060107010501ff0306000101010204020167050081ffffffffff" ++
        "ffffff0200000000000000010000000000000001888acfbfa201000001000000000000000500" ++
        "000000000000008c8acfbfa20100000102027231888acfbfa201000001000000000000000100" ++
        "000000000000010272328c8acfbfa20100000100000000000000050000000000000000016805" ++
        "0081ffffffffffffffff00000a000626de6929132b56",
    "15011000000000000000010000000000000001404a4a0000001f000301010102018161028162" ++
        "02000102010001000101010201050103010001010103010401050100010401dfff0201018163" ++
        "020501060102010501dfff02060107010501ff0306000101010204020167050081ffffffffff" ++
        "ffffff0200000000000000010000000000000001728dcfbfa201000001000000000000000500" ++
        "00000000000000768dcfbfa20100000102027231728dcfbfa2010000728dcfbfa20100000100" ++
        "000000000000010000000000000001027232768dcfbfa2010000768dcfbfa201000001000000" ++
        "000000000500000000000000000168050081ffffffffffffffff00000b00151b90fe7f96046b",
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

/// The bytes that hexadecimal digits stand for.
fn unhex(arena: std.mem.Allocator, digits: []const u8) ![]u8 {
    const bytes = try arena.alloc(u8, digits.len / 2);
    return std.fmt.hexToBytes(bytes, digits);
}

/// Make a dump out of a value in `parts`.
fn frame(arena: std.mem.Allocator, version: u16, parts: []const []const u8) ![]u8 {
    const value = try std.mem.concat(arena, u8, parts);
    const bytes = try arena.alloc(u8, value.len + 10);
    @memcpy(bytes[0..value.len], value);
    std.mem.writeInt(u16, bytes[value.len..][0..2], version, .little);
    const checksum = Crc64.hash(bytes[0 .. value.len + 2]);
    std.mem.writeInt(u64, bytes[value.len + 2 ..][0..8], checksum, .little);
    return bytes;
}

test "values of a real server are the same here" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    var client = try connect(&running);
    defer client.deinit();
    const arena = client.arena_state.allocator();
    for (foreign_dumps) |pair| {
        errdefer std.debug.print("{s}\n", .{pair[1]});
        const expected = try client.make(&.{pair[1]});
        try testing.expectEqualStrings("OK", try client.restore("k", try unhex(arena, pair[0])));
        try testing.expectEqualStrings(expected, try client.text("DUMP k"));
    }
    try client.expect(0, "PFADD k a b c");
    try client.expect(1, "PFADD k d");

    for (foreign_streams) |digits| {
        try testing.expectEqualStrings("OK", try client.restore("k", try unhex(arena, digits)));
        try answers.expect(client.stream, &.{
            .{ "XRANGE k - +", "[[1-1 [a 1 b 2]] [5-0 [c 5]] [6-0 [a 6 b 7]]]" },
            .{ "XPENDING k g", "[2 1-1 5-0 [[r1 1] [r2 1]]]" },
            .{ "XINFO GROUPS k", "[[name g consumers 2 pending 2 last-delivered-id 5-0 " },
            .{ "XREADGROUP GROUP h c STREAMS k >", "[[k [[6-0 [a 6 b 7]]]]]" },
            .{ "XADD k 1-2 a b", "ERR The ID specified in XADD is equal or smaller" },
            .{ "XADD k 6-1 a 1", "6-1" },
        });
    }
}

test "forms of older and newer versions of Redis" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    var client = try connect(&running);
    defer client.deinit();
    const arena = client.arena_state.allocator();
    // The elements a, 1, b and 300 as a ziplist, which 6.2 has, and as a listpack
    const zipped = "\x17" ++ "\x17\x00\x00\x00\x11\x00\x00\x00\x04\x00" ++ "\x00\x01a" ++
        "\x03\xF2" ++ "\x02\x01b" ++ "\x03\xC0\x2C\x01" ++ "\xFF";
    const all = [_]struct { []const []const u8, []const u8 }{
        .{ &.{ "\x0A", zipped }, "RPUSH k a 1 b 300" },
        .{ &.{ "\x0E\x02", zipped, zipped }, "RPUSH k a 1 b 300 a 1 b 300" },
        .{ &.{ "\x0C", zipped }, "ZADD k 1 a 300 b" },
        .{ &.{ "\x0D", zipped }, "HSET k a 1 b 300" },
        // Scores as texts, before 4.0
        .{ &.{"\x03\x03\x01a\x031.5\x01b\xFE\x01c\xFF"}, "ZADD k 1.5 a inf b -inf c" },
    };
    for (all) |pair| {
        errdefer std.debug.print("{s}\n", .{pair[1]});
        const expected = try client.make(&.{pair[1]});
        const dump = try frame(arena, 9, pair[0]);
        try testing.expectEqualStrings("OK", try client.restore("k", dump));
        try testing.expectEqualStrings(expected, try client.text("DUMP k"));
    }

    // Fields that expire, since 7.4, in a listpack. The first number is the least of all times
    const time = "\x00\x10\xA5\xD4\xE8\x00\x00\x00";
    const fields = [_][]const u8{
        "\x19" ++ time,           "\x1D" ++ "\x1D\x00\x00\x00\x06\x00", "\x81a\x02\x01\x01",
        "\xF4" ++ time ++ "\x09", "\x81b\x02\x02\x01\x00\x01\xFF",
    };
    try testing.expectEqualStrings("OK", try client.restore("k", try frame(arena, 12, &fields)));
    try answers.expect(client.stream, &.{.{ "HGETALL k", "[b 2]" }});

    // A stream since 8.6, and since 8.8 with what nobody has any more in each group
    const start = "\x00\x00" ++ "\x05\x00" ++ "\x00\x00" ++ "\x04\x00" ++ "\x09" ++ "\x01\x01g" ++
        "\x05\x00\x09" ++ "\x00" ++ "\x01\x01c" ++ time ++ time ++ "\x00";
    const later = "\x81\x00\x00\x03\xBB\x2C\xC3\xD8\x00";
    const end = "\x40\x64\x32" ++ "\x01\x01p" ++ "\x01\x01m" ++ later ++ "\x00" ++ "\x03\x01";
    for ([_][]const []const u8{
        &.{ "\x1A", start, end },
        &.{ "\x1B", start, "\x00", end },
    }) |parts| {
        try testing.expectEqualStrings("OK", try client.restore("k", try frame(arena, 13, parts)));
        try answers.expect(client.stream, &.{
            .{ "XINFO GROUPS k", "[[name g consumers 1 pending 0 last-delivered-id 5-0 " },
            .{ "XINFO STREAM k", "[length 0 radix-tree-keys 0 radix-tree-nodes 1 " ++
                "last-generated-id 5-0 max-deleted-entry-id 4-0 entries-added 9 " ++
                "recorded-first-entry-id 0-0 idmp-duration 100 idmp-maxsize 50 pids-tracked 1 " ++
                "iids-tracked 1 iids-added 3 iids-duplicates 1 groups 1 " },
            .{ "XADD k IDMP p m * a b", "4102444800000-0" },
            .{ "XADD k 5-0 a b", "ERR The ID specified in XADD is equal or smaller" },
        });
    }
    const nacked = [_][]const u8{ "\x1B", start, "\x01" ++ time ++ time, end };
    try testing.expectEqualStrings(
        "ERR Bad data format",
        try client.restore("k", try frame(arena, 13, &nacked)),
    );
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
    for (0..values.len + foreign_dumps.len + foreign_streams.len) |place| {
        for (0..100) |_| {
            _ = client.arena_state.reset(.retain_capacity);
            const dump = if (place < values.len)
                try arena.dupe(u8, try client.make(values[place]))
            else if (place - values.len < foreign_dumps.len)
                try unhex(arena, foreign_dumps[place - values.len][0])
            else
                try unhex(arena, foreign_streams[place - values.len - foreign_dumps.len]);
            changeBytes(random, dump[1 .. dump.len - 10]);
            const checked = dump[0 .. dump.len - 8];
            std.mem.writeInt(u64, dump[checked.len..][0..8], Crc64.hash(checked), .little);
            if (!std.mem.eql(u8, "OK", try client.restore("k", dump))) continue;
            // What was taken is a value like any other, unless all fields of a hash have expired
            const taken = switch (try stored_data.send(client.stream, arena, "DUMP k")) {
                .bulk_string => |bytes| bytes,
                .null_bulk_string => continue,
                else => return error.UnexpectedReply,
            };
            try testing.expectEqualStrings("OK", try client.restore("k2", taken));
            for (uses) |line| {
                errdefer std.debug.print("{s} after {x}\n", .{ line, dump });
                _ = try stored_data.send(client.stream, arena, line);
            }
        }
    }
}
