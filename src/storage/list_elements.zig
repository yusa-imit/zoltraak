//! The elements of a list, which are texts in the order that the commands gave them.
//!
//! It takes the same time to add or remove an element at either end, however long the list is.
//! In the middle the elements on the shorter side move.
//!
//! Allocation: the allocator is the same in all calls. Elements are copied into it.

const std = @import("std");
const assert = std.debug.assert;

const Allocator = std.mem.Allocator;

pub const End = enum { head, tail };

pub const ListElements = struct {
    elements: std.Deque([]const u8) = .empty,

    pub const empty: ListElements = .{};

    pub fn deinit(self: *ListElements, gpa: Allocator) void {
        var it = self.elements.iterator();
        while (it.next()) |element| gpa.free(element);
        self.elements.deinit(gpa);
        self.* = undefined;
    }

    pub fn clone(self: *const ListElements, gpa: Allocator) Allocator.Error!ListElements {
        var copy: ListElements = .empty;
        errdefer copy.deinit(gpa);
        try copy.elements.ensureTotalCapacity(gpa, self.count());
        var it = self.elements.iterator();
        while (it.next()) |element| {
            copy.elements.pushBackAssumeCapacity(try gpa.dupe(u8, element));
        }
        return copy;
    }

    pub fn count(self: *const ListElements) usize {
        return self.elements.len;
    }

    /// The element at a place between 0 and the count. It is good until the list changes.
    pub fn at(self: *const ListElements, index: usize) []const u8 {
        return self.elements.at(index);
    }

    /// The length of the longest element, and of all of them together.
    pub fn sizes(self: *const ListElements) struct { longest: usize, total: usize } {
        var longest: usize = 0;
        var total: usize = 0;
        var it = self.elements.iterator();
        while (it.next()) |element| {
            longest = @max(longest, element.len);
            total += element.len;
        }
        return .{ .longest = longest, .total = total };
    }

    /// Where a client means with an index that counts from the end if it is negative, or null if
    /// there is no element.
    pub fn place(self: *const ListElements, index: i64) ?usize {
        const len: i64 = @intCast(self.count());
        const absolute = if (index < 0) index +| len else index;
        if (absolute < 0 or absolute >= len) return null;
        return @intCast(absolute);
    }

    pub fn push(self: *ListElements, gpa: Allocator, end: End, element: []const u8) !void {
        const owned = try gpa.dupe(u8, element);
        errdefer gpa.free(owned);
        switch (end) {
            .head => try self.elements.pushFront(gpa, owned),
            .tail => try self.elements.pushBack(gpa, owned),
        }
    }

    /// Take the element at an end out of the list. Whoever gets it frees it.
    pub fn pop(self: *ListElements, end: End) ?[]const u8 {
        return switch (end) {
            .head => self.elements.popFront(),
            .tail => self.elements.popBack(),
        };
    }

    pub fn replace(self: *ListElements, gpa: Allocator, index: usize, element: []const u8) !void {
        const owned = try gpa.dupe(u8, element);
        gpa.free(self.elements.at(index));
        self.elements.atPtr(index).* = owned;
    }

    /// Put an element in front of the one at `index`, or at the end if that is the count.
    pub fn insert(self: *ListElements, gpa: Allocator, index: usize, element: []const u8) !void {
        assert(index <= self.count());
        const owned = try gpa.dupe(u8, element);
        errdefer gpa.free(owned);
        if (index < self.count() / 2) {
            try self.elements.pushFront(gpa, owned);
            for (0..index) |moved| {
                self.elements.atPtr(moved).* = self.elements.at(moved + 1);
            }
        } else {
            try self.elements.pushBack(gpa, owned);
            var moved = self.count() - 1;
            while (moved > index) : (moved -= 1) {
                self.elements.atPtr(moved).* = self.elements.at(moved - 1);
            }
        }
        self.elements.atPtr(index).* = owned;
    }

    /// Remove up to `count_max` elements that are equal to `element`, beginning at an end.
    /// Returns how many there were.
    pub fn removeEqual(
        self: *ListElements,
        gpa: Allocator,
        element: []const u8,
        from: End,
        count_max: usize,
    ) usize {
        const len = self.count();
        var removed: usize = 0;
        // The elements that stay close the gaps behind the search
        for (0..len) |step| {
            const index = if (from == .head) step else len - 1 - step;
            const candidate = self.elements.at(index);
            if (removed < count_max and std.mem.eql(u8, candidate, element)) {
                gpa.free(candidate);
                removed += 1;
            } else if (removed > 0) {
                const target = if (from == .head) index - removed else index + removed;
                self.elements.atPtr(target).* = candidate;
            }
        }
        for (0..removed) |_| {
            _ = switch (from) {
                .head => self.elements.popBack(),
                .tail => self.elements.popFront(),
            };
        }
        return removed;
    }

    /// Keep the elements from `start` to before `end` and remove the others.
    pub fn trim(self: *ListElements, gpa: Allocator, start: usize, end: usize) void {
        assert(start <= end);
        assert(end <= self.count());
        for (end..self.count()) |_| gpa.free(self.elements.popBack().?);
        for (0..start) |_| gpa.free(self.elements.popFront().?);
    }
};

const testing = std.testing;

fn expectElements(list: *const ListElements, text_expected: []const u8) !void {
    var buf: [64]u8 = undefined;
    var len: usize = 0;
    for (0..list.count()) |index| {
        @memcpy(buf[len..][0..list.at(index).len], list.at(index));
        len += list.at(index).len;
    }
    try testing.expectEqualStrings(text_expected, buf[0..len]);
}

fn listOf(text: []const u8) !ListElements {
    var list: ListElements = .empty;
    errdefer list.deinit(testing.allocator);
    // Half of them on each side, so that the list goes around the end of its buffer
    const half = text.len / 2;
    for (half..text.len) |index| try list.push(testing.allocator, .tail, text[index..][0..1]);
    for (0..half) |index| {
        try list.push(testing.allocator, .head, text[half - 1 - index ..][0..1]);
    }
    return list;
}

test "elements go in and out at both ends" {
    const gpa = testing.allocator;
    var list = try listOf("abcdef");
    defer list.deinit(gpa);
    try expectElements(&list, "abcdef");
    const first = list.pop(.head).?;
    defer gpa.free(first);
    try testing.expectEqualStrings("a", first);
    const last = list.pop(.tail).?;
    defer gpa.free(last);
    try testing.expectEqualStrings("f", last);
    try expectElements(&list, "bcde");
    try testing.expectEqual(1, list.sizes().longest);
    try testing.expectEqual(4, list.sizes().total);
    try testing.expectEqual(3, list.place(-1));
    try testing.expectEqual(0, list.place(-4));
    try testing.expectEqual(null, list.place(-5));
    try testing.expectEqual(null, list.place(4));
    try testing.expectEqual(null, list.place(std.math.minInt(i64)));

    var copy = try list.clone(gpa);
    defer copy.deinit(gpa);
    try copy.replace(gpa, 1, "x");
    try expectElements(&copy, "bxde");
    try expectElements(&list, "bcde");
}

test "insert puts an element at any place" {
    const gpa = testing.allocator;
    for (0..7) |index| {
        var list = try listOf("abcdef");
        defer list.deinit(gpa);
        try list.insert(gpa, index, "x");
        var expected: [7]u8 = undefined;
        @memcpy(expected[0..index], "abcdef"[0..index]);
        expected[index] = 'x';
        @memcpy(expected[index + 1 ..], "abcdef"[index..]);
        try expectElements(&list, &expected);
    }
}

test "removeEqual begins at an end and stops after enough" {
    const gpa = testing.allocator;
    const Case = struct { End, usize, []const u8, usize };
    const cases = [_]Case{
        .{ .head, 99, "bcb", 3 },
        .{ .head, 2, "bcba", 2 },
        .{ .tail, 2, "abcb", 2 },
        .{ .tail, 1, "abacb", 1 },
        .{ .head, 0, "abacba", 0 },
    };
    for (cases) |case| {
        const from, const count_max, const elements_expected, const removed_expected = case;
        var list = try listOf("abacba");
        defer list.deinit(gpa);
        try testing.expectEqual(removed_expected, list.removeEqual(gpa, "a", from, count_max));
        try expectElements(&list, elements_expected);
    }
}

test "trim keeps the middle" {
    const gpa = testing.allocator;
    var list = try listOf("abcdef");
    defer list.deinit(gpa);
    list.trim(gpa, 1, 4);
    try expectElements(&list, "bcd");
    list.trim(gpa, 3, 3);
    try expectElements(&list, "");
}
