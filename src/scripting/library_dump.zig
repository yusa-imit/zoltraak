//! The payload of FUNCTION DUMP and FUNCTION RESTORE, the same as in Redis:
//!
//!   for each library: 0xF5, its code
//!   VERSION[2]
//!   CRC64[8] of everything before it, or 0
//!
//! Integers are little-endian. The code is a string as in the snapshots of Redis: a length and the
//! bytes, or compressed with LZF. Redis compresses what it writes, and reads both.
//!
//! A payload of Zoltraak 0.2.14 or older is read too, see `readOld`.

const std = @import("std");
const Crc64 = @import("../utils/checksums.zig").Crc64;
const ListWriter = @import("../utils/list_writer.zig").ListWriter;

const Allocator = std.mem.Allocator;

const library_marker = 0xF5;
const compressed_marker = 0xC3;
const footer_len = 10;
const old_magic = "ZOLFUNC\x01";

/// Of the snapshots of Redis 7.0, the first with functions.
const version = 10;

/// More than the code of any library takes, so that a wrong length cannot take all memory.
const code_len_max = 512 * 1024 * 1024;

pub fn writeLibrary(writer: ListWriter, code: []const u8) Allocator.Error!void {
    try writer.writeByte(library_marker);
    if (code.len < 1 << 6) {
        try writer.writeByte(@intCast(code.len));
    } else if (code.len < 1 << 14) {
        try writer.writeInt(u16, @intCast(0x4000 | code.len), .big);
    } else {
        try writer.writeByte(0x80);
        try writer.writeInt(u32, @intCast(code.len), .big);
    }
    try writer.writeAll(code);
}

/// `written` is what `writer` has so far.
pub fn writeFooter(writer: ListWriter, written: *const std.ArrayList(u8)) Allocator.Error!void {
    try writer.writeInt(u16, version, .little);
    try writer.writeInt(u64, Crc64.hash(written.items), .little);
}

pub const Error = error{ WrongChecksum, NoLibrary, Damaged, OutOfMemory };

/// The codes of the libraries in a payload. They point into it or are allocated with `arena`.
pub fn read(arena: Allocator, payload: []const u8) Error![]const []const u8 {
    if (std.mem.cutPrefix(u8, payload, old_magic)) |rest| return readOld(arena, rest);
    if (payload.len < footer_len) return error.WrongChecksum;
    const end = payload.len - footer_len;
    const checksum = std.mem.readInt(u64, payload[payload.len - 8 ..][0..8], .little);
    if (checksum != 0 and checksum != Crc64.hash(payload[0 .. payload.len - 8])) {
        return error.WrongChecksum;
    }
    var reader: Reader = .{ .bytes = payload[0..end] };
    var codes: std.ArrayList([]const u8) = .empty;
    while (reader.bytes.len > 0) {
        if (try reader.byte() != library_marker) return error.NoLibrary;
        try codes.append(arena, try reader.string(arena));
    }
    return codes.items;
}

/// The number of libraries, and of each: name, engine, code, the number of functions, and of each
/// function: name, description, one byte of flags. The code says all of that once more. Each text
/// has its length in front, and all numbers have four bytes.
fn readOld(arena: Allocator, bytes: []const u8) Error![]const []const u8 {
    var reader: Reader = .{ .bytes = bytes };
    var codes: std.ArrayList([]const u8) = .empty;
    for (0..try reader.int()) |_| {
        for (0..2) |_| _ = try reader.take(try reader.int());
        try codes.append(arena, try reader.take(try reader.int()));
        for (0..try reader.int()) |_| {
            for (0..2) |_| _ = try reader.take(try reader.int());
            _ = try reader.byte();
        }
    }
    return if (reader.bytes.len == 0) codes.items else error.Damaged;
}

const Reader = struct {
    bytes: []const u8,

    fn take(self: *Reader, len: u64) Error![]const u8 {
        if (len > self.bytes.len) return error.Damaged;
        const taken = self.bytes[0..@intCast(len)];
        self.bytes = self.bytes[taken.len..];
        return taken;
    }

    fn byte(self: *Reader) Error!u8 {
        return (try self.take(1))[0];
    }

    fn int(self: *Reader) Error!u32 {
        return std.mem.readInt(u32, (try self.take(4))[0..4], .little);
    }

    fn string(self: *Reader, arena: Allocator) Error![]const u8 {
        const first = try self.byte();
        if (first != compressed_marker) return self.take(try self.length(first));
        const compressed_len = try self.length(try self.byte());
        const len = try self.length(try self.byte());
        const compressed = try self.take(compressed_len);
        // No three bytes stand for more than 264
        if (len > code_len_max or len / 264 > compressed.len) return error.Damaged;
        const text = try arena.alloc(u8, @intCast(len));
        try decompress(compressed, text);
        return text;
    }

    fn length(self: *Reader, first: u8) Error!u64 {
        return switch (first) {
            0x00...0x3F => first,
            0x40...0x7F => @as(u64, first & 0x3F) << 8 | try self.byte(),
            0x80 => std.mem.readInt(u32, (try self.take(4))[0..4], .big),
            0x81 => std.mem.readInt(u64, (try self.take(8))[0..8], .big),
            else => error.Damaged,
        };
    }
};

/// LZF: a byte below 32 is before so many bytes and one more. Every other one says how many bytes
/// to repeat, and from how far back.
fn decompress(compressed: []const u8, text: []u8) Error!void {
    var reader: Reader = .{ .bytes = compressed };
    var written: usize = 0;
    while (reader.bytes.len > 0) {
        const first = try reader.byte();
        if (first < 32) {
            const bytes = try reader.take(@as(u64, first) + 1);
            if (bytes.len > text.len - written) return error.Damaged;
            @memcpy(text[written..][0..bytes.len], bytes);
            written += bytes.len;
            continue;
        }
        var len: usize = (first >> 5) + 2;
        if (first >> 5 == 7) len += try reader.byte();
        const distance = (@as(usize, first & 0x1F) << 8 | try reader.byte()) + 1;
        if (distance > written or len > text.len - written) return error.Damaged;
        // What is repeated may reach into what this writes
        for (written..written + len) |index| text[index] = text[index - distance];
        written += len;
    }
    if (written != text.len) return error.Damaged;
}

test "a payload of redis-server 7.0.15 has its libraries" {
    // Of a library whose code repeats itself, so it is compressed
    const testing = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const codes = try read(arena, redis_payload);
    try testing.expectEqual(2, codes.len);
    try testing.expectEqualStrings(redis_codes[0], codes[0]);
    try testing.expectEqualStrings(redis_codes[1], codes[1]);

    // Any other byte, and any shorter payload, is refused
    const damaged = try arena.dupe(u8, redis_payload);
    for (damaged) |*byte| {
        byte.* ^= 1;
        defer byte.* ^= 1;
        try testing.expectError(error.WrongChecksum, read(arena, damaged));
    }
    for (0..damaged.len) |len| {
        try testing.expectError(error.WrongChecksum, read(arena, damaged[0..len]));
        // Without a checksum it is only read as far as it goes
        const cut = try arena.dupe(u8, damaged[0..len]);
        if (len >= footer_len) @memset(cut[len - 8 ..], 0) else continue;
        _ = read(arena, cut) catch continue;
    }
}

test "a payload of Zoltraak 0.2.14 has its libraries" {
    const testing = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const b = "#!lua name=b\nredis.register_function('g', function() return 2 end)\n" ++
        "redis.register_function('h', function() return 3 end)";
    const a = "#!lua name=a\nredis.register_function('f', function() return 1 end)";
    const payload = old_magic ++ "\x02\x00\x00\x00" ++
        "\x01\x00\x00\x00b\x03\x00\x00\x00luax\x00\x00\x00" ++ b ++ "\x02\x00\x00\x00" ++
        "\x01\x00\x00\x00g\x00\x00\x00\x00\x00\x01\x00\x00\x00h\x00\x00\x00\x00\x00" ++
        "\x01\x00\x00\x00a\x03\x00\x00\x00luaB\x00\x00\x00" ++ a ++ "\x01\x00\x00\x00" ++
        "\x01\x00\x00\x00f\x00\x00\x00\x00\x00";
    const codes = try read(arena, payload);
    try testing.expectEqual(2, codes.len);
    try testing.expectEqualStrings(b, codes[0]);
    try testing.expectEqualStrings(a, codes[1]);
    for (0..payload.len) |len| {
        const expected = if (len < old_magic.len) error.WrongChecksum else error.Damaged;
        try testing.expectError(expected, read(arena, payload[0..len]));
    }
}

test "what is written can be read again" {
    const testing = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var list: std.ArrayList(u8) = .empty;
    const writer = ListWriter.init(&list, arena);
    const lens = [_]usize{ 0, 1, 63, 64, 16383, 16384, 70000 };
    for (lens) |len| {
        const code = try arena.alloc(u8, len);
        @memset(code, 'x');
        try writeLibrary(writer, code);
    }
    try writeFooter(writer, &list);
    const codes = try read(arena, list.items);
    for (lens, codes) |len, code| try testing.expectEqual(len, code.len);
}

const redis_codes = [_][]const u8{
    "#!lua name=long\nredis.register_function('f0', function(keys) return 0 end)\n" ++
        "redis.register_function('f1', function(keys) return 1 end)\n" ++
        "redis.register_function('f2', function(keys) return 2 end)\n" ++
        "-- " ++ repeat("abc", 120) ++ "\n",
    "#!lua name=short\nredis.register_function('g', function() end)",
};

const redis_payload =
    "\xf5\xc3@mB-\x1f#!lua name=long\nredis.register_f\x0dunction('f0', \xe0\x00\x0e\x12key" ++
    "s) return 0 end)\xe0\x12:\x001\xe0\x10:\x001\xe0\x17:\x002\xe0\x10:\x002\x80:\x05-- ab" ++
    "c\xe0\xff\x02\xe1S\x07\x01c\n\xf5=#!lua name=short\nredis.register_function('g', funct" ++
    "ion() end)\n\x00m\xac\xd3\x7f\xf0J\x90e";

fn repeat(comptime text: []const u8, comptime count: usize) []const u8 {
    comptime var all: []const u8 = "";
    inline for (0..count) |_| all = all ++ text;
    return all;
}
