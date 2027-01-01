//! The bits in a string of bytes. The first one is the highest of the first byte, as in Redis.

const std = @import("std");
const assert = std.debug.assert;
const byte_lanes = @import("byte_lanes.zig");

pub fn at(bytes: []const u8, index: usize) u1 {
    return @truncate(bytes[index / 8] >> shift(index));
}

pub fn put(bytes: []u8, index: usize, bit: u1) void {
    const byte = &bytes[index / 8];
    byte.* = (byte.* & ~(@as(u8, 1) << shift(index))) | (@as(u8, bit) << shift(index));
}

fn shift(index: usize) u3 {
    return @intCast(7 - index % 8);
}

/// How many bits from `start` up to `end` are 1.
pub fn count(bytes: []const u8, start: usize, end: usize) usize {
    if (start >= end) return 0;
    var ones: usize = 0;
    var index = start;
    while (index < end and index % 8 != 0) : (index += 1) ones += at(bytes, index);
    var rest = bytes[index / 8 .. @max(index, end) / 8];
    index += 8 * rest.len;
    while (rest.len >= @sizeOf(u64)) : (rest = rest[@sizeOf(u64)..]) {
        ones += @popCount(std.mem.readInt(u64, rest[0..@sizeOf(u64)], .little));
    }
    for (rest) |byte| ones += @popCount(byte);
    while (index < end) : (index += 1) ones += at(bytes, index);
    return ones;
}

/// Where the first `bit` is from `start` up to `end`.
pub fn find(bytes: []const u8, start: usize, end: usize, bit: u1) ?usize {
    const byte_without: u8 = if (bit == 1) 0x00 else 0xff;
    var index = start;
    while (index < end) : (index += 1) {
        if (index % 8 == 0) {
            const rest = bytes[index / 8 .. end / 8];
            index += 8 * (byte_lanes.findOther(rest, byte_without) orelse rest.len);
            if (index == end) return null;
        }
        if (at(bytes, index) == bit) return index;
    }
    return null;
}

/// The number in `width` bits. Behind the end all bits are 0.
pub fn read(bytes: []const u8, start: usize, width: u7) u64 {
    assert(width <= 64);
    var value: u64 = 0;
    for (start..start + width) |index| {
        value = value << 1 | if (index / 8 < bytes.len) at(bytes, index) else 0;
    }
    return value;
}

/// Put the lowest `width` bits of `value` into the string, which is long enough.
pub fn write(bytes: []u8, start: usize, width: u7, value: u64) void {
    assert(width <= 64);
    for (0..width) |index| {
        put(bytes, start + index, @truncate(value >> @intCast(width - 1 - index)));
    }
}

const testing = std.testing;

test "count and find agree with a look at every bit" {
    var random_state = std.Random.DefaultPrng.init(7);
    const random = random_state.random();
    var bytes: [40]u8 = undefined;
    for (0..2_000) |_| {
        // Long runs of the same bits, so that whole bytes and words are skipped
        for (&bytes) |*byte| byte.* = switch (random.uintLessThan(u8, 8)) {
            0 => random.int(u8),
            1...4 => 0xff,
            else => 0,
        };
        const end = random.uintAtMost(usize, 8 * bytes.len);
        const start = random.uintAtMost(usize, end);
        var ones: usize = 0;
        var first: [2]?usize = .{ null, null };
        for (start..end) |index| {
            const bit = at(&bytes, index);
            ones += bit;
            if (first[bit] == null) first[bit] = index;
        }
        try testing.expectEqual(ones, count(&bytes, start, end));
        try testing.expectEqual(first[0], find(&bytes, start, end, 0));
        try testing.expectEqual(first[1], find(&bytes, start, end, 1));
    }
}

test "numbers of any width go into a string and come back" {
    var bytes: [12]u8 = @splat(0xa5);
    write(&bytes, 3, 64, 0x0123456789abcdef);
    try testing.expectEqual(0x0123456789abcdef, read(&bytes, 3, 64));
    // The bits around it stay: 101 before, and from bit 67 on 00101 10100101 ...
    try testing.expectEqual(0b101, read(&bytes, 0, 3));
    try testing.expectEqual(0b0010110100101, read(&bytes, 67, 13));
    write(&bytes, 70, 1, 1);
    try testing.expectEqual(0b0011, read(&bytes, 67, 4));
    try testing.expectEqual(0b0101_0000, read(&bytes, 92, 8));
}
