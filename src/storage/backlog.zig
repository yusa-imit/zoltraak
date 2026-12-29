//! The last bytes of the stream that replicas get. A replica whose link was cut for a moment goes
//! on from there, and need not get all data again.
//!
//! Bytes are counted from the start of the stream. When there is no more room, the oldest ones go.
//!
//! Allocation: all of it at once.

const std = @import("std");

const Allocator = std.mem.Allocator;
const assert = std.debug.assert;
const testing = std.testing;

pub const Backlog = struct {
    bytes: []u8,
    /// How many of them have been written.
    len: usize = 0,
    /// Where the next byte goes.
    next: usize = 0,
    /// The offset of the next byte of the stream.
    end: i64,

    /// `end` is the offset of the first byte that will come.
    pub fn init(gpa: Allocator, size: usize, end: i64) !Backlog {
        assert(size > 0);
        return .{ .bytes = try gpa.alloc(u8, size), .end = end };
    }

    pub fn deinit(self: *Backlog, gpa: Allocator) void {
        gpa.free(self.bytes);
        self.* = undefined;
    }

    /// The offset of the oldest byte that is still there.
    pub fn start(self: *const Backlog) i64 {
        return self.end - @as(i64, @intCast(self.len));
    }

    pub fn append(self: *Backlog, data: []const u8) void {
        self.end += @intCast(data.len);
        // Of more than there is room for, only the end stays
        const kept = data[data.len -| self.bytes.len..];
        const first_len = @min(kept.len, self.bytes.len - self.next);
        @memcpy(self.bytes[self.next..][0..first_len], kept[0..first_len]);
        @memcpy(self.bytes[0 .. kept.len - first_len], kept[first_len..]);
        self.next = (self.next + kept.len) % self.bytes.len;
        self.len = @min(self.bytes.len, self.len + kept.len);
    }

    /// All bytes from `offset` on, in two parts. Null if some of them are gone, or if the stream
    /// has not got that far.
    pub fn since(self: *const Backlog, offset: i64) ?[2][]const u8 {
        if (offset < self.start() or offset > self.end) return null;
        const len: usize = @intCast(self.end - offset);
        if (len <= self.next) return .{ self.bytes[self.next - len .. self.next], "" };
        return .{ self.bytes[self.bytes.len - (len - self.next) ..], self.bytes[0..self.next] };
    }

    /// Keep the end of what is there. After an error all is as before.
    pub fn resize(self: *Backlog, gpa: Allocator, size: usize) !void {
        if (size == self.bytes.len) return;
        var other: Backlog = try .init(gpa, size, self.start());
        for (self.since(self.start()).?) |part| other.append(part);
        assert(other.end == self.end);
        self.deinit(gpa);
        self.* = other;
    }
};

test "a backlog has the end of what it got" {
    const gpa = testing.allocator;
    var prng: std.Random.DefaultPrng = .init(testing.random_seed);
    const random = prng.random();
    for (0..100) |_| {
        const first_offset = 1000;
        var backlog: Backlog = try .init(gpa, random.intRangeAtMost(usize, 1, 40), first_offset);
        defer backlog.deinit(gpa);
        var all: std.ArrayList(u8) = .empty;
        defer all.deinit(gpa);
        for (0..50) |_| {
            var data: [60]u8 = undefined;
            const part = data[0..random.uintAtMost(usize, data.len)];
            random.bytes(part);
            backlog.append(part);
            try all.appendSlice(gpa, part);
            if (random.uintLessThan(u8, 10) == 0) {
                const kept_len = @min(backlog.len, backlog.bytes.len);
                try backlog.resize(gpa, random.intRangeAtMost(usize, 1, 40));
                try testing.expectEqual(@min(kept_len, backlog.bytes.len), backlog.len);
            }
            const end: i64 = @intCast(first_offset + all.items.len);
            try testing.expectEqual(end, backlog.end);
            try testing.expect(backlog.len <= backlog.bytes.len);
            try testing.expectEqual(null, backlog.since(end + 1));
            try testing.expectEqual(null, backlog.since(backlog.start() - 1));
            const offset = random.intRangeAtMost(i64, backlog.start(), end);
            const parts = backlog.since(offset).?;
            const found = try std.mem.concat(gpa, u8, &parts);
            defer gpa.free(found);
            try testing.expectEqualSlices(u8, all.items[@intCast(offset - first_offset)..], found);
        }
    }
}
