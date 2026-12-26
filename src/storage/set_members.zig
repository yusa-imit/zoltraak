//! The members of a set, which are texts, no two of them equal.
//!
//! A few integers are a sorted array of numbers, which takes little memory. As soon as there is a
//! text or a number too many, all of them are texts in a map. This is what OBJECT ENCODING calls
//! `intset` and `hashtable`. Nobody else needs to know which of the two it is.
//!
//! Allocation: the allocator is the same in all calls. Members are copied into it.

const std = @import("std");
const assert = std.debug.assert;
const numbers = @import("../utils/numbers.zig");
const IntSet = @import("intset.zig").IntSet;

const Allocator = std.mem.Allocator;

pub const SetMembers = union(enum) {
    integers: IntSet,
    /// An array too, so that a random member is as quick to find as any.
    texts: Texts,

    const Texts = std.StringArrayHashMapUnmanaged(void);

    /// Room for the digits of any integer that is a member.
    pub const Digits = [20]u8;

    pub fn init(gpa: Allocator) SetMembers {
        return .{ .integers = .init(gpa) };
    }

    pub fn deinit(self: *SetMembers, gpa: Allocator) void {
        switch (self.*) {
            .integers => |*integers| integers.deinit(),
            .texts => |*texts| {
                for (texts.keys()) |text| gpa.free(text);
                texts.deinit(gpa);
            },
        }
        self.* = undefined;
    }

    pub fn clone(self: *const SetMembers, gpa: Allocator) !SetMembers {
        switch (self.*) {
            .integers => |*integers| return .{ .integers = try integers.clone(gpa) },
            .texts => |*texts| {
                var copy: SetMembers = .{ .texts = .empty };
                errdefer copy.deinit(gpa);
                try copy.texts.ensureTotalCapacity(gpa, texts.count());
                for (texts.keys()) |text| {
                    copy.texts.putAssumeCapacityNoClobber(try gpa.dupe(u8, text), {});
                }
                return copy;
            },
        }
    }

    pub fn count(self: *const SetMembers) usize {
        return switch (self.*) {
            .integers => |*integers| integers.length,
            .texts => |*texts| texts.count(),
        };
    }

    /// The length of the longest member.
    pub fn longest(self: *const SetMembers) usize {
        var len_max: usize = 0;
        var it = self.iterator();
        while (it.next()) |member| len_max = @max(len_max, member.len);
        return len_max;
    }

    pub fn contains(self: *const SetMembers, member: []const u8) bool {
        switch (self.*) {
            .integers => |*integers| {
                const integer = numbers.parseInt(i64, member) catch return false;
                return integers.contains(integer);
            },
            .texts => |*texts| return texts.contains(member),
        }
    }

    /// Returns whether it is new. More than `integers_max` members are never an array of numbers.
    pub fn add(self: *SetMembers, gpa: Allocator, member: []const u8, integers_max: usize) !bool {
        if (self.contains(member)) return false;
        if (self.* == .integers) {
            if (numbers.parseInt(i64, member)) |integer| {
                if (self.count() < integers_max) return self.integers.add(integer);
            } else |_| {}
            try self.makeTexts(gpa);
        }
        const owned = try gpa.dupe(u8, member);
        errdefer gpa.free(owned);
        try self.texts.putNoClobber(gpa, owned, {});
        return true;
    }

    fn makeTexts(self: *SetMembers, gpa: Allocator) !void {
        var all: SetMembers = .{ .texts = .empty };
        errdefer all.deinit(gpa);
        try all.texts.ensureTotalCapacity(gpa, self.count() + 1);
        var it = self.iterator();
        while (it.next()) |member| {
            all.texts.putAssumeCapacityNoClobber(try gpa.dupe(u8, member), {});
        }
        self.deinit(gpa);
        self.* = all;
    }

    /// Returns whether it was there.
    pub fn remove(self: *SetMembers, gpa: Allocator, member: []const u8) bool {
        switch (self.*) {
            .integers => |*integers| {
                const integer = numbers.parseInt(i64, member) catch return false;
                return integers.remove(integer);
            },
            .texts => |*texts| {
                const removed = texts.fetchSwapRemove(member) orelse return false;
                gpa.free(removed.key);
                return true;
            },
        }
    }

    /// The member at a place between 0 and the count, in no special order. It is good until the
    /// set or `digits` changes.
    pub fn at(self: *const SetMembers, index: usize, digits: *Digits) []const u8 {
        assert(index < self.count());
        switch (self.*) {
            .integers => |*integers| {
                const integer = integers.at(index);
                return std.fmt.bufPrint(digits, "{d}", .{integer}) catch unreachable; // It fits
            },
            .texts => |*texts| return texts.keys()[index],
        }
    }

    pub fn iterator(self: *const SetMembers) Iterator {
        return .{ .members = self };
    }

    /// A member is good until the next one, and a change of the set ends the iterator.
    pub const Iterator = struct {
        members: *const SetMembers,
        index: usize = 0,
        digits: Digits = undefined,

        pub fn next(self: *Iterator) ?[]const u8 {
            if (self.index == self.members.count()) return null;
            defer self.index += 1;
            return self.members.at(self.index, &self.digits);
        }
    };

    /// Copies of the members at these places.
    pub fn copyAt(
        self: *const SetMembers,
        arena: Allocator,
        places: []const usize,
    ) ![]const []const u8 {
        const copies = try arena.alloc([]const u8, places.len);
        var digits: Digits = undefined;
        for (copies, places) |*copy, place| {
            copy.* = try arena.dupe(u8, self.at(place, &digits));
        }
        return copies;
    }

    /// Copies of all members.
    pub fn copyAll(self: *const SetMembers, arena: Allocator) ![]const []const u8 {
        const copies = try arena.alloc([]const u8, self.count());
        var it = self.iterator();
        for (copies) |*copy| copy.* = try arena.dupe(u8, it.next().?);
        assert(it.next() == null);
        return copies;
    }
};

const testing = std.testing;

test "integers become texts, and stay the same members" {
    const gpa = testing.allocator;
    var set: SetMembers = .init(gpa);
    defer set.deinit(gpa);
    for ([_][]const u8{ "10", "-5", "7" }) |member| {
        try testing.expect(try set.add(gpa, member, 3));
        try testing.expect(!try set.add(gpa, member, 3));
    }
    try testing.expect(set == .integers);
    // These look like the numbers above and are other texts
    for ([_][]const u8{ "010", "+7", "7 " }) |member| try testing.expect(!set.contains(member));

    var copy = try set.clone(gpa);
    defer copy.deinit(gpa);
    try testing.expect(try copy.add(gpa, "11", 3));
    try testing.expect(copy == .texts);
    try testing.expect(try set.add(gpa, "010", 3));
    try testing.expect(set == .texts);
    for ([_][]const u8{ "10", "-5", "7" }) |member| {
        try testing.expect(set.contains(member));
        try testing.expect(copy.contains(member));
        try testing.expect(set.remove(gpa, member));
        try testing.expect(!set.remove(gpa, member));
    }
    try testing.expectEqual(1, set.count());
    try testing.expectEqual(3, set.longest());
    try testing.expectEqual(4, copy.count());
}

test "every place has another member" {
    const gpa = testing.allocator;
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    for ([_]usize{ 0, 100 }) |integers_max| {
        var set: SetMembers = .init(gpa);
        defer set.deinit(gpa);
        for ([_][]const u8{ "1", "-9223372036854775808", "3", "4" }) |member| {
            _ = try set.add(gpa, member, integers_max);
        }
        var others = try set.clone(gpa);
        defer others.deinit(gpa);
        for (try set.copyAll(arena.allocator())) |member| {
            try testing.expect(others.remove(gpa, member));
        }
        try testing.expectEqual(0, others.count());
        const last_two = try set.copyAt(arena.allocator(), &.{ 3, 2 });
        try testing.expectEqualStrings("4", last_two[0]);
        try testing.expectEqualStrings("3", last_two[1]);
    }
}
