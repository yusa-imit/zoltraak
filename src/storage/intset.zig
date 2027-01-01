//! A set of integers, which are sorted in one block of memory. Each takes as many bytes as the
//! largest of them needs: 2, 4 or 8.
//!
//! Allocation: the allocator is the same in all calls.

const std = @import("std");
const assert = std.debug.assert;
const SmallBlock = @import("small_block.zig").SmallBlock;

const Allocator = std.mem.Allocator;

pub const IntSet = struct {
    block: SmallBlock = .empty,

    pub const empty: IntSet = .{};

    /// More do not fit. To add one to so many takes some microseconds already.
    pub const count_max = std.math.maxInt(u14);

    /// How many bytes an integer takes.
    const Width = enum(u2) {
        two,
        four,
        eight,

        fn of(integer: i64) Width {
            if (std.math.cast(i16, integer) != null) return .two;
            return if (std.math.cast(i32, integer) != null) .four else .eight;
        }

        fn size(self: Width) usize {
            return @as(usize, 2) << @backingInt(self);
        }
    };

    const Head = packed struct(u16) { count: u14 = 0, width: Width = .two };
    const head_len = SmallBlock.head_len + 2;

    pub fn deinit(self: *IntSet, gpa: Allocator) void {
        self.block.deinit(gpa);
        self.* = undefined;
    }

    pub fn clone(self: *const IntSet, gpa: Allocator) Allocator.Error!IntSet {
        const head = self.getHead();
        if (head.count == 0) return .empty;
        return self.copyWith(gpa, head.width, 0);
    }

    /// A copy where an integer takes so many bytes, with room for some more.
    fn copyWith(
        self: *const IntSet,
        gpa: Allocator,
        width: Width,
        more: usize,
    ) Allocator.Error!IntSet {
        const head = self.getHead();
        const size = sizeFor(head.count + more, width);
        var copy: IntSet = .{ .block = try .init(gpa, size, SmallBlock.size_max) };
        for (0..head.count) |index| copy.write(index, width, self.read(index, head.width));
        copy.setHead(.{ .count = head.count, .width = width });
        return copy;
    }

    fn sizeFor(integers_count: usize, width: Width) usize {
        return head_len + integers_count * width.size();
    }

    fn getHead(self: *const IntSet) Head {
        const bytes = self.block.bytes orelse return .{};
        return @bitCast(std.mem.readInt(u16, bytes[SmallBlock.head_len..head_len], .native));
    }

    fn setHead(self: *IntSet, head: Head) void {
        const place = self.block.bytes.?[SmallBlock.head_len..head_len];
        std.mem.writeInt(u16, place, @bitCast(head), .native);
    }

    pub fn count(self: *const IntSet) usize {
        return self.getHead().count;
    }

    /// The integer at a place. They are in their order.
    pub fn at(self: *const IntSet, index: usize) i64 {
        const head = self.getHead();
        assert(index < head.count);
        return self.read(index, head.width);
    }

    fn read(self: *const IntSet, index: usize, width: Width) i64 {
        const place = self.block.bytes.?[sizeFor(index, width)..];
        return switch (width) {
            .two => std.mem.readInt(i16, place[0..2], .native),
            .four => std.mem.readInt(i32, place[0..4], .native),
            .eight => std.mem.readInt(i64, place[0..8], .native),
        };
    }

    fn write(self: *IntSet, index: usize, width: Width, integer: i64) void {
        const place = self.block.bytes.?[sizeFor(index, width)..];
        switch (width) {
            .two => std.mem.writeInt(i16, place[0..2], @intCast(integer), .native),
            .four => std.mem.writeInt(i32, place[0..4], @intCast(integer), .native),
            .eight => std.mem.writeInt(i64, place[0..8], integer, .native),
        }
    }

    /// How many integers are less than this one.
    fn countBelow(self: *const IntSet, integer: i64) usize {
        const head = self.getHead();
        var start: usize = 0;
        var end: usize = head.count;
        while (start < end) {
            const middle = start + (end - start) / 2;
            if (self.read(middle, head.width) < integer) start = middle + 1 else end = middle;
        }
        return start;
    }

    fn find(self: *const IntSet, integer: i64) ?usize {
        const index = self.countBelow(integer);
        return if (index < self.count() and self.at(index) == integer) index else null;
    }

    pub fn contains(self: *const IntSet, integer: i64) bool {
        return self.find(integer) != null;
    }

    /// Returns whether it is new. There may not be `count_max` of them already.
    pub fn add(self: *IntSet, gpa: Allocator, integer: i64) Allocator.Error!bool {
        const index = self.countBelow(integer);
        const old = self.getHead();
        if (index < old.count and self.at(index) == integer) return false;
        const width: Width =
            @fromBackingInt(@max(@backingInt(old.width), @backingInt(Width.of(integer))));
        const size = sizeFor(old.count, width);
        if (width != old.width or size + width.size() > self.block.capacity()) {
            const larger = try self.copyWith(gpa, width, 1);
            self.deinit(gpa);
            self.* = larger;
        }
        self.move(sizeFor(index, width), sizeFor(index + 1, width), size - sizeFor(index, width));
        self.write(index, width, integer);
        self.setHead(.{ .count = old.count + 1, .width = width });
        return true;
    }

    /// Returns whether it was there.
    pub fn remove(self: *IntSet, gpa: Allocator, integer: i64) bool {
        const index = self.find(integer) orelse return false;
        const head = self.getHead();
        const end = sizeFor(head.count, head.width);
        const next = sizeFor(index + 1, head.width);
        self.move(next, sizeFor(index, head.width), end - next);
        self.setHead(.{ .count = head.count - 1, .width = head.width });
        if (!self.block.isTooLarge(end - head.width.size())) return true;
        const smaller = self.copyWith(gpa, head.width, 0) catch return true; // It can stay so large
        self.deinit(gpa);
        self.* = smaller;
        return true;
    }

    /// The old place may overlap the new one.
    fn move(self: *IntSet, from: usize, to: usize, len: usize) void {
        const bytes = self.block.bytes.?;
        @memmove(bytes[to..][0..len], bytes[from..][0..len]);
    }
};

const testing = std.testing;

test "integers of any size come and go, and stay in their order" {
    const gpa = testing.allocator;
    var prng: std.Random.DefaultPrng = .init(7);
    const random = prng.random();
    for ([_]i64{ 200, 30_000, 2_000_000_000, std.math.maxInt(i64) }) |most| {
        var set: IntSet = .empty;
        defer set.deinit(gpa);
        var expected: std.ArrayList(i64) = .empty;
        defer expected.deinit(gpa);
        for (0..1500) |step| {
            // At first all of them are small
            const end = if (step < 200) 100 else most;
            const integer = random.intRangeAtMost(i64, -end - 1, end);
            const index = std.sort.lowerBound(i64, expected.items, integer, order);
            const is_there = index < expected.items.len and expected.items[index] == integer;
            try testing.expectEqual(is_there, set.contains(integer));
            if (random.uintLessThan(u8, 10) < @as(u8, if (step < 1000) 7 else 2)) {
                try testing.expectEqual(!is_there, try set.add(gpa, integer));
                if (!is_there) try expected.insert(gpa, index, integer);
            } else if (expected.items.len > 0) {
                const place = random.uintLessThan(usize, expected.items.len);
                try testing.expect(set.remove(gpa, expected.items[place]));
                _ = expected.orderedRemove(place);
                try testing.expectEqual(is_there and index != place, set.contains(integer));
            }
        }
        var copy = try set.clone(gpa);
        defer copy.deinit(gpa);
        try testing.expectEqual(expected.items.len, copy.count());
        for (expected.items, 0..) |integer, index| {
            try testing.expectEqual(integer, set.at(index));
            try testing.expectEqual(integer, copy.at(index));
        }
    }
}

fn order(integer: i64, candidate: i64) std.math.Order {
    return std.math.order(integer, candidate);
}

test "a set holds as many as it says" {
    const gpa = testing.allocator;
    var set: IntSet = .empty;
    defer set.deinit(gpa);
    for (0..IntSet.count_max) |i| try testing.expect(try set.add(gpa, @intCast(i)));
    try testing.expectEqual(IntSet.count_max, set.count());
    try testing.expect(!try set.add(gpa, 7));
    try testing.expect(set.remove(gpa, 0));
    try testing.expect(try set.add(gpa, std.math.minInt(i64)));
    try testing.expectEqual(std.math.minInt(i64), set.at(0));
    try testing.expectEqual(IntSet.count_max - 1, set.at(IntSet.count_max - 1));
}

test "without memory a set stays as it was" {
    const gpa = testing.allocator;
    var failing: testing.FailingAllocator =
        .init(gpa, .{ .fail_index = 0, .resize_fail_index = 0 });
    const none = failing.allocator();
    var set: IntSet = .empty;
    defer set.deinit(gpa);
    try testing.expectError(error.OutOfMemory, set.add(none, 1));
    for (0..8) |i| try testing.expect(try set.add(gpa, @intCast(i)));
    try testing.expectError(error.OutOfMemory, set.add(none, 1 << 40));
    for (0..8) |i| try testing.expectEqual(@as(i64, @intCast(i)), set.at(i));
    try testing.expectEqual(8, set.count());
}
