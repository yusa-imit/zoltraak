//! In which slot of a cluster a key is: the checksum of the key, or only of what it has in braces,
//! so that a client can keep several keys together (`{user:1}.name` and `{user:1}.age`).
//!
//! Allocation: none.

const std = @import("std");

/// How many slots there are, the same in every cluster of Redis.
pub const slot_count = 16_384;

pub fn keySlot(key: []const u8) u16 {
    return crc16(tagOf(key)) % slot_count;
}

/// What is between the first `{` and the first `}` after it. All of the key if that is nothing.
pub fn tagOf(key: []const u8) []const u8 {
    const start = (std.mem.findScalar(u8, key, '{') orelse return key) + 1;
    const len = std.mem.findScalar(u8, key[start..], '}') orelse return key;
    return if (len == 0) key else key[start..][0..len];
}

/// CRC-16 as in XMODEM: polynomial 0x1021, and it begins with 0.
pub fn crc16(bytes: []const u8) u16 {
    return std.hash.crc.@"CRC-16/XMODEM".hash(bytes);
}

test "the slots of some keys, as Redis says them" {
    for ([_]struct { u16, []const u8 }{
        .{ 0, "" },
        .{ 12_182, "foo" },
        .{ 5061, "bar" },
        .{ 3443, "{user1000}.following" },
        .{ 3443, "user1000" },
        .{ 10_595, "{}x" },
        .{ 4015, "foo{{bar}}zap" },
        .{ 8363, "foo{}{bar}" },
        .{ 5061, "foo{bar}{zap}" },
        .{ 13_340, "a{b" },
    }) |expected| {
        try std.testing.expectEqual(expected[0], keySlot(expected[1]));
    }
    try std.testing.expectEqual(0x31C3, crc16("123456789"));
    try std.testing.expectEqualStrings("{bar", tagOf("foo{{bar}}zap"));
    try std.testing.expectEqualStrings("foo{}{bar}", tagOf("foo{}{bar}"));
}
