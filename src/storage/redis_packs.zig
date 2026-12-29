//! What Redis packs into one string inside of its format (`redis_values.zig`): small collections
//! as a listpack, or as a ziplist up to version 6.2, and long strings with LZF.
//!
//! All of it may come from anyone, so every length is checked.
//!
//! Allocation: `Listpack` grows its list, and `unpackLzf` returns new memory.

const std = @import("std");
const ListWriter = @import("../utils/list_writer.zig").ListWriter;

const Allocator = std.mem.Allocator;

/// An element of a listpack or a ziplist. Redis packs a text as an integer if it is one.
pub const Item = union(enum) {
    integer: i64,
    text: []const u8,

    /// Longest text of an integer.
    pub const Digits = [20]u8;

    /// It may be in `digits`.
    pub fn asText(self: Item, digits: *Digits) []const u8 {
        return switch (self) {
            .text => |text| text,
            .integer => |number| std.fmt.bufPrint(digits, "{d}", .{number}) catch
                unreachable, // proof: the least number has 19 digits and a sign
        };
    }

    pub fn asInteger(self: Item) error{InvalidData}!i64 {
        return switch (self) {
            .integer => |number| number,
            .text => |text| std.fmt.parseInt(i64, text, 10) catch error.InvalidData,
        };
    }
};

/// Reads one after the other.
pub const Items = struct {
    /// What is left, with the byte that ends it.
    rest: []const u8,
    form: Form,

    pub const Form = enum { listpack, ziplist };

    const end_byte = 0xFF;

    pub fn init(bytes: []const u8, form: Form) error{InvalidData}!Items {
        // The length of all, and how many there are. A ziplist also has where the last one begins
        const header_len: usize = if (form == .listpack) 6 else 10;
        if (bytes.len <= header_len) return error.InvalidData;
        if (std.mem.readInt(u32, bytes[0..4], .little) != bytes.len) return error.InvalidData;
        if (bytes[bytes.len - 1] != end_byte) return error.InvalidData;
        return .{ .rest = bytes[header_len..], .form = form };
    }

    /// Null after the last one.
    pub fn next(self: *Items) error{InvalidData}!?Item {
        if (self.rest[0] == end_byte) {
            return if (self.rest.len == 1) null else error.InvalidData;
        }
        switch (self.form) {
            .listpack => {
                const len_before = self.rest.len;
                const item = try self.nextPacked();
                // Its own length again, for whoever goes backwards
                _ = try self.take(backLen(len_before - self.rest.len));
                return item;
            },
            .ziplist => {
                // The length of the one before
                const is_long = (try self.take(1))[0] == 0xFE;
                if (is_long) _ = try self.take(4);
                return try self.nextZipped();
            },
        }
    }

    /// Leaves the byte at the end.
    fn take(self: *Items, len: usize) error{InvalidData}![]const u8 {
        if (len >= self.rest.len) return error.InvalidData;
        defer self.rest = self.rest[len..];
        return self.rest[0..len];
    }

    fn int(self: *Items, comptime T: type, endian: std.builtin.Endian) error{InvalidData}!T {
        const len = @divExact(@bitSizeOf(T), 8);
        return std.mem.readInt(T, (try self.take(len))[0..len], endian);
    }

    fn nextPacked(self: *Items) error{InvalidData}!Item {
        const first = (try self.take(1))[0];
        switch (first) {
            0x00...0x7F => return .{ .integer = first },
            0x80...0xBF => return .{ .text = try self.take(first & 0x3F) },
            0xC0...0xDF => {
                const low = try self.int(u8, .little);
                const bits: u13 = @truncate(@as(u16, first) << 8 | low);
                return .{ .integer = @as(i13, @bitCast(bits)) };
            },
            0xE0...0xEF => {
                const low = try self.int(u8, .little);
                return .{ .text = try self.take(@as(usize, first & 0x0F) << 8 | low) };
            },
            0xF0 => return .{ .text = try self.take(try self.int(u32, .little)) },
            0xF1 => return .{ .integer = try self.int(i16, .little) },
            0xF2 => return .{ .integer = try self.int(i24, .little) },
            0xF3 => return .{ .integer = try self.int(i32, .little) },
            0xF4 => return .{ .integer = try self.int(i64, .little) },
            else => return error.InvalidData,
        }
    }

    fn nextZipped(self: *Items) error{InvalidData}!Item {
        const first = (try self.take(1))[0];
        switch (first) {
            0x00...0x3F => return .{ .text = try self.take(first) },
            0x40...0x7F => {
                const low = try self.int(u8, .little);
                return .{ .text = try self.take(@as(usize, first & 0x3F) << 8 | low) };
            },
            0x80 => return .{ .text = try self.take(try self.int(u32, .big)) },
            0xC0 => return .{ .integer = try self.int(i16, .little) },
            0xD0 => return .{ .integer = try self.int(i32, .little) },
            0xE0 => return .{ .integer = try self.int(i64, .little) },
            0xF0 => return .{ .integer = try self.int(i24, .little) },
            0xF1...0xFD => return .{ .integer = (first & 0x0F) - 1 },
            0xFE => return .{ .integer = try self.int(i8, .little) },
            else => return error.InvalidData,
        }
    }
};

/// How many bytes the length of an element takes that comes after it, 7 bits in each.
fn backLen(len: usize) usize {
    var bytes: usize = 1;
    while (len >> @intCast(7 * bytes) != 0) bytes += 1;
    return bytes;
}

/// Writes a listpack at the end of a list.
pub const Listpack = struct {
    w: ListWriter,
    start: usize,
    count: u32 = 0,

    pub fn begin(w: ListWriter) Allocator.Error!Listpack {
        const start = w.list.items.len;
        try w.writeByteNTimes(0, 6);
        return .{ .w = w, .start = start };
    }

    /// Without what `end` adds.
    pub fn len(self: *const Listpack) usize {
        return self.w.list.items.len - self.start;
    }

    pub fn integer(self: *Listpack, number: i64) Allocator.Error!void {
        const start = self.w.list.items.len;
        if (number >= 0 and number < 128) {
            try self.w.writeByte(@intCast(number));
        } else {
            try self.w.writeByte(0xF4);
            try self.w.writeInt(i64, number, .little);
        }
        try self.finish(start);
    }

    pub fn text(self: *Listpack, bytes: []const u8) Allocator.Error!void {
        const start = self.w.list.items.len;
        if (bytes.len < 64) {
            try self.w.writeByte(@intCast(0x80 | bytes.len));
        } else if (bytes.len < 4096) {
            try self.w.writeInt(u16, @intCast(0xE000 | bytes.len), .big);
        } else {
            try self.w.writeByte(0xF0);
            try self.w.writeInt(u32, @intCast(bytes.len), .little);
        }
        try self.w.writeAll(bytes);
        try self.finish(start);
    }

    /// The first byte of the length that is read, which is the last one, has the lowest 7 bits.
    /// Those that others come before say so in the highest one.
    fn finish(self: *Listpack, start: usize) Allocator.Error!void {
        self.count += 1;
        const len_item = self.w.list.items.len - start;
        var at = backLen(len_item);
        while (at > 0) {
            at -= 1;
            const bits: u8 = @truncate(len_item >> @intCast(7 * at) & 0x7F);
            const is_first = at + 1 == backLen(len_item);
            try self.w.writeByte(if (is_first) bits else bits | 0x80);
        }
    }

    pub fn end(self: *Listpack) Allocator.Error!void {
        try self.w.writeByte(Items.end_byte);
        const bytes = self.w.list.items[self.start..];
        std.mem.writeInt(u32, bytes[0..4], @intCast(bytes.len), .little);
        // The highest number is for those that have more
        const count: u16 = std.math.lossyCast(u16, self.count);
        std.mem.writeInt(u16, bytes[4..6], count, .little);
    }
};

/// Two bytes say to copy this many at most, so nobody can have more memory taken with less.
const lzf_growth_max = 264;

/// Make the `len` bytes that LZF has made `packed_bytes` out of. The caller owns them.
pub fn unpackLzf(gpa: Allocator, packed_bytes: []const u8, len: usize) ![]u8 {
    if (len > packed_bytes.len *| lzf_growth_max) return error.InvalidData;
    const bytes = try gpa.alloc(u8, len);
    errdefer gpa.free(bytes);
    var rest = packed_bytes;
    var end: usize = 0;
    while (rest.len > 0) {
        const control = rest[0];
        rest = rest[1..];
        if (control < 32) {
            const count = @as(usize, control) + 1;
            if (count > rest.len or count > len - end) return error.InvalidData;
            @memcpy(bytes[end..][0..count], rest[0..count]);
            rest = rest[count..];
            end += count;
            continue;
        }
        var count: usize = control >> 5;
        if (count == 7) {
            if (rest.len == 0) return error.InvalidData;
            count += rest[0];
            rest = rest[1..];
        }
        count += 2;
        if (rest.len == 0) return error.InvalidData;
        const distance = (@as(usize, control & 0x1F) << 8 | rest[0]) + 1;
        rest = rest[1..];
        if (distance > end or count > len - end) return error.InvalidData;
        // It may go on in what it writes, so byte by byte
        for (0..count) |_| {
            bytes[end] = bytes[end - distance];
            end += 1;
        }
    }
    if (end != len) return error.InvalidData;
    return bytes;
}

const testing = std.testing;

test "a listpack is read as it was written" {
    const gpa = testing.allocator;
    var list: std.ArrayList(u8) = .empty;
    defer list.deinit(gpa);
    const long: [70_000]u8 = @splat('x');
    const numbers = [_]i64{ 0, 127, 128, -1, std.math.minInt(i64), std.math.maxInt(i64) };
    const lens = [_]usize{ 0, 1, 63, 64, 125, 126, 127, 4095, 4096, 16_380, 16_390, 70_000 };
    var pack: Listpack = try .begin(.init(&list, gpa));
    for (numbers) |number| try pack.integer(number);
    for (lens) |len| try pack.text(long[0..len]);
    try pack.end();
    var items: Items = try .init(list.items, .listpack);
    for (numbers) |number| try testing.expectEqual(number, (try items.next()).?.integer);
    for (lens) |len| try testing.expectEqual(len, (try items.next()).?.text.len);
    try testing.expectEqual(null, try items.next());
    for (0..100) |len| {
        try testing.expectError(error.InvalidData, Items.init(list.items[0..len], .listpack));
    }
}

test "the elements of a listpack and a ziplist of Redis" {
    // LPUSH of 1024 -1 300000 "ab" in Redis 7.0, and the same as a ziplist of 6.2
    const cases = [_]struct { Items.Form, []const u8 }{
        .{ .listpack, "\x14\x00\x00\x00\x04\x00" ++ "\xC4\x00\x02" ++ "\xDF\xFF\x02" ++
            "\xF2\xE0\x93\x04\x04" ++ "\x82ab\x03" },
        .{ .ziplist, "\x1D\x00\x00\x00\x18\x00\x00\x00\x04\x00" ++ "\x00\xC0\x00\x04" ++
            "\x04\xFE\xFF" ++ "\x03\xF0\xE0\x93\x04" ++ "\x05\x02ab" },
    };
    for (cases) |case| {
        const bytes = try std.mem.concat(testing.allocator, u8, &.{ case[1], "\xFF" });
        defer testing.allocator.free(bytes);
        std.mem.writeInt(u32, bytes[0..4], @intCast(bytes.len), .little);
        var items: Items = try .init(bytes, case[0]);
        for ([_]i64{ 1024, -1, 300_000 }) |number| {
            try testing.expectEqual(number, (try items.next()).?.integer);
        }
        try testing.expectEqualStrings("ab", (try items.next()).?.text);
        try testing.expectEqual(null, try items.next());
        // Nothing that is missing at the end is read
        for (7..bytes.len) |len| {
            const cut = bytes[0..len];
            std.mem.writeInt(u32, cut[0..4], @intCast(len), .little);
            var rest: Items = Items.init(cut, case[0]) catch continue;
            while (rest.next() catch null) |_| {}
        }
    }
}

test "LZF" {
    const gpa = testing.allocator;
    // "a", and then 29 bytes from one place before
    const text = try unpackLzf(gpa, "\x00a\xE0\x14\x00", 30);
    defer gpa.free(text);
    try testing.expectEqualStrings(&@as([30]u8, @splat('a')), text);
    for ([_][]const u8{
        "", "\x00", "\x00a\xE0", "\x00a\xE0\x14", "\x00a\xE0\x14\x01", "\x05a",
    }) |bad| {
        try testing.expectError(error.InvalidData, unpackLzf(gpa, bad, 30));
    }
    try testing.expectError(error.InvalidData, unpackLzf(gpa, "\x00a\xE0\x14\x00", 29));
    try testing.expectError(error.InvalidData, unpackLzf(gpa, "\x00a\xE0\x14\x00", 1 << 40));
}
