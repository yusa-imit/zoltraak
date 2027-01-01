//! Long strings looked at or put together byte by byte, many bytes at a time.
//!
//! The compiler does not do that by itself: a plain loop takes one byte after the other.

const std = @import("std");
const assert = std.debug.assert;

pub const How = enum {
    @"and",
    @"or",
    xor,
    /// Those of the second string the other way around.
    not,
    /// The larger of both.
    max,

    fn of(comptime self: How, a: anytype, b: @TypeOf(a)) @TypeOf(a) {
        return switch (self) {
            .@"and" => a & b,
            .@"or" => a | b,
            .xor => a ^ b,
            .not => ~b,
            .max => @max(a, b),
        };
    }
};

const lane_len = std.simd.suggestVectorLength(u8) orelse 16;
const Lane = @Vector(lane_len, u8);

/// Put `other` into `bytes`, which is as long.
pub fn combine(comptime how: How, bytes: []u8, other: []const u8) void {
    assert(bytes.len == other.len);
    const lanes_len = bytes.len - bytes.len % lane_len;
    var start: usize = 0;
    while (start < lanes_len) : (start += lane_len) {
        const lane = bytes[start..][0..lane_len];
        lane.* = how.of(@as(Lane, lane.*), other[start..][0..lane_len].*);
    }
    for (bytes[lanes_len..], other[lanes_len..]) |*byte, second| byte.* = how.of(byte.*, second);
}

/// Where the first byte is that is not `byte`.
pub fn findOther(bytes: []const u8, byte: u8) ?usize {
    const same: Lane = @splat(byte);
    var start: usize = 0;
    while (bytes.len - start >= lane_len) : (start += lane_len) {
        if (@reduce(.Or, @as(Lane, bytes[start..][0..lane_len].*) ^ same) != 0) break;
    }
    return for (bytes[start..], start..) |other, index| {
        if (other != byte) break index;
    } else null;
}

const testing = std.testing;

test "the same as one byte after the other" {
    var random_state: std.Random.DefaultPrng = .init(testing.random_seed);
    const random = random_state.random();
    var first: [200]u8 = undefined;
    var second: [200]u8 = undefined;
    inline for (comptime std.enums.values(How)) |how| {
        for (0..first.len) |len| {
            random.bytes(&first);
            random.bytes(&second);
            var expected = first;
            for (expected[0..len], second[0..len]) |*byte, other| byte.* = how.of(byte.*, other);
            combine(how, first[0..len], second[0..len]);
            try testing.expectEqualSlices(u8, &expected, &first);
        }
    }
}

test "the first byte that is another one" {
    var bytes: [200]u8 = @splat('a');
    for (0..bytes.len) |index| {
        try testing.expectEqual(null, findOther(bytes[0..index], 'a'));
        bytes[index] = 'b';
        for (index + 1..bytes.len + 1) |len| {
            try testing.expectEqual(index, findOther(bytes[0..len], 'a').?);
        }
        bytes[index] = 'a';
    }
}
