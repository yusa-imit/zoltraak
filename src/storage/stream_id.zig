//! The ID of an entry in a stream: milliseconds since 1970, and a number that tells apart what
//! came in the same one. Later entries have higher IDs.

const std = @import("std");

pub const StreamId = struct {
    ms: u64,
    seq: u64,

    pub const min: StreamId = .{ .ms = 0, .seq = 0 };
    pub const max: StreamId = .of(std.math.maxInt(u128));
    /// Two numbers of 20 digits and what is between them.
    pub const text_max = 41;

    pub fn number(self: StreamId) u128 {
        return @as(u128, self.ms) << 64 | self.seq;
    }

    fn of(value: u128) StreamId {
        return .{ .ms = @intCast(value >> 64), .seq = @truncate(value) };
    }

    pub fn isBefore(self: StreamId, other: StreamId) bool {
        return self.number() < other.number();
    }

    /// The next one that there can be, or null after the last one.
    pub fn next(self: StreamId) ?StreamId {
        return .of(std.math.add(u128, self.number(), 1) catch return null);
    }

    pub fn previous(self: StreamId) ?StreamId {
        return .of(std.math.sub(u128, self.number(), 1) catch return null);
    }

    /// Reads "ms-seq", or "ms" alone, to which `seq_default` belongs. Null if it is neither.
    pub fn parse(text: []const u8, seq_default: u64) ?StreamId {
        const dash = std.mem.findScalar(u8, text, '-') orelse {
            return .{ .ms = parseNumber(text) orelse return null, .seq = seq_default };
        };
        return .{
            .ms = parseNumber(text[0..dash]) orelse return null,
            .seq = parseNumber(text[dash + 1 ..]) orelse return null,
        };
    }

    /// Only digits, where the standard library takes a sign and underscores too.
    pub fn parseNumber(text: []const u8) ?u64 {
        for (text) |byte| if (!std.ascii.isDigit(byte)) return null;
        return std.fmt.parseInt(u64, text, 10) catch null;
    }

    pub fn write(self: StreamId, buffer: *[text_max]u8) []const u8 {
        const parts = .{ self.ms, self.seq };
        return std.fmt.bufPrint(buffer, "{d}-{d}", parts) catch unreachable; // text_max is enough
    }
};

const testing = std.testing;

test "IDs go on from the end of a millisecond to the next one" {
    const seq_max = std.math.maxInt(u64);
    const last: StreamId = .{ .ms = 5, .seq = seq_max };
    try testing.expectEqual(StreamId{ .ms = 6, .seq = 0 }, last.next().?);
    try testing.expectEqual(last, last.next().?.previous().?);
    try testing.expectEqual(null, StreamId.max.next());
    try testing.expectEqual(null, StreamId.min.previous());
    try testing.expect(last.isBefore(.{ .ms = 6, .seq = 0 }));
    try testing.expect(!last.isBefore(last));
}

test "an ID is two numbers, or one" {
    try testing.expectEqual(StreamId{ .ms = 5, .seq = 7 }, StreamId.parse("5-7", 0).?);
    try testing.expectEqual(StreamId{ .ms = 5, .seq = 9 }, StreamId.parse("5", 9).?);
    var buffer: [StreamId.text_max]u8 = undefined;
    const text = StreamId.max.write(&buffer);
    try testing.expectEqualStrings("18446744073709551615-18446744073709551615", text);
    try testing.expectEqual(StreamId.max, StreamId.parse(text, 0).?);
    const too_high = "18446744073709551616";
    for ([_][]const u8{ "", "-", "5-", "-5", "5-7-1", "+5", "5_0", "a", too_high }) |bad| {
        try testing.expectEqual(null, StreamId.parse(bad, 0));
    }
}
