//! The members of a set, which are texts, no two of them equal.
//!
//! A few integers are a sorted array of numbers, which takes the least memory. Once there is a
//! text or a number too many, all of them are texts: few ones in one block of memory, and more of
//! them, or long ones, in a map. Nobody else needs to know which of the three it is.
//!
//! Allocation: the allocator is the same in all calls. Members are copied into it.

const std = @import("std");
const assert = std.debug.assert;
const numbers = @import("../utils/numbers.zig");
const text_behind = @import("../utils/text_behind.zig");
const IntSet = @import("intset.zig").IntSet;
const OrderedMap = @import("../utils/ordered_map.zig").OrderedMap;
const PackedEntries = @import("packed_entries.zig").PackedEntries;

const Allocator = std.mem.Allocator;

/// A member that is in a map, with its text behind it.
pub const Member = struct {
    len: u32 = undefined,
    /// Which one it is in the map.
    place: u32 = undefined,

    pub fn name(self: *const Member) []const u8 {
        return text_behind.of(self);
    }
};

pub const SetMembers = union(enum) {
    integers: IntSet,
    few: PackedEntries(1, .named),
    /// Each has a place, so that a random member is as quick to find as any.
    many: *OrderedMap(Member),

    pub const empty: SetMembers = .{ .integers = .empty };

    /// Room for the digits of any integer that is a member.
    pub const Digits = [20]u8;

    pub fn deinit(self: *SetMembers, gpa: Allocator) void {
        switch (self.*) {
            .integers => |*integers| integers.deinit(gpa),
            .few => |*few| few.deinit(gpa),
            .many => |many| {
                for (0..many.count()) |place| text_behind.destroy(gpa, many.at(place));
                many.deinit(gpa);
                gpa.destroy(many);
            },
        }
        self.* = undefined;
    }

    pub fn clone(self: *const SetMembers, gpa: Allocator) Allocator.Error!SetMembers {
        return switch (self.*) {
            .integers => |*integers| .{ .integers = try integers.clone(gpa) },
            .few => |*few| .{ .few = try few.clone(gpa) },
            .many => .{ .many = try self.makeMap(gpa) },
        };
    }

    /// Copies of all members in a map.
    fn makeMap(self: *const SetMembers, gpa: Allocator) Allocator.Error!*OrderedMap(Member) {
        const map = try gpa.create(OrderedMap(Member));
        map.* = .{};
        var copy: SetMembers = .{ .many = map };
        errdefer copy.deinit(gpa);
        var it = self.iterator();
        while (it.next()) |member| try copy.addToMap(gpa, member);
        return map;
    }

    /// The member must not be there.
    fn addToMap(self: *SetMembers, gpa: Allocator, text: []const u8) Allocator.Error!void {
        const member = try text_behind.create(gpa, Member{}, text);
        errdefer text_behind.destroy(gpa, member);
        try self.many.add(gpa, member);
    }

    pub fn count(self: *const SetMembers) usize {
        return switch (self.*) {
            .integers => |*integers| integers.count(),
            .few => |*few| few.count(),
            .many => |many| many.count(),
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
            .few => |*few| return few.find(member) != null,
            .many => |many| return many.get(member) != null,
        }
    }

    /// Returns whether it is new. More than `integers_max` members are never an array of numbers.
    pub fn add(
        self: *SetMembers,
        gpa: Allocator,
        member: []const u8,
        integers_max: usize,
    ) Allocator.Error!bool {
        if (self.contains(member)) return false;
        if (self.* == .integers) {
            if (numbers.parseInt(i64, member)) |integer| {
                if (self.count() < @min(integers_max, IntSet.count_max)) {
                    return self.integers.add(gpa, integer);
                }
            } else |_| {}
            try self.makeTexts(gpa);
        }
        if (self.* == .few) {
            const few = &self.few;
            if (few.hasRoomFor(.{member})) {
                try few.insert(gpa, few.count(), .{member});
                return true;
            }
            try self.makeMany(gpa);
        }
        try self.addToMap(gpa, member);
        return true;
    }

    /// Integers become texts.
    fn makeTexts(self: *SetMembers, gpa: Allocator) Allocator.Error!void {
        var texts: SetMembers = .{ .few = .empty };
        errdefer texts.deinit(gpa);
        var it = self.iterator();
        while (it.next()) |member| {
            if (!texts.few.hasRoomFor(.{member})) return self.makeMany(gpa);
            try texts.few.insert(gpa, texts.few.count(), .{member});
        }
        self.deinit(gpa);
        self.* = texts;
    }

    fn makeMany(self: *SetMembers, gpa: Allocator) Allocator.Error!void {
        const map = try self.makeMap(gpa);
        self.deinit(gpa);
        self.* = .{ .many = map };
    }

    /// Returns whether it was there.
    pub fn remove(self: *SetMembers, gpa: Allocator, member: []const u8) bool {
        switch (self.*) {
            .integers => |*integers| {
                const integer = numbers.parseInt(i64, member) catch return false;
                return integers.remove(gpa, integer);
            },
            .few => |*few| {
                const index = few.find(member) orelse return false;
                few.remove(gpa, index, 1);
                return true;
            },
            .many => |many| {
                const removed = many.get(member) orelse return false;
                many.remove(gpa, removed, 0);
                text_behind.destroy(gpa, removed);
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
            .few => |*few| return few.at(index, 0),
            .many => |many| return many.at(index).name(),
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
    var set: SetMembers = .empty;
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
    try testing.expect(copy == .few);
    try testing.expect(try set.add(gpa, "010", 3));
    try testing.expect(set == .few);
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
        var set: SetMembers = .empty;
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

test "the same members are there, however many and how long they are" {
    const gpa = testing.allocator;
    var prng: std.Random.DefaultPrng = .init(3);
    const random = prng.random();
    const long: [100]u8 = @splat('x');
    var buf: [120]u8 = undefined;
    for ([_]usize{ 40, 3000 }) |members_count| {
        for ([_]usize{ 0, 90 }) |len| {
            var set: SetMembers = .empty;
            defer set.deinit(gpa);
            var expected: std.AutoArrayHashMapUnmanaged(usize, void) = .empty;
            defer expected.deinit(gpa);
            for (0..6000) |step| {
                const number = random.uintLessThan(usize, members_count);
                const member = try std.fmt.bufPrint(&buf, "{d}{s}", .{ number, long[0..len] });
                try testing.expectEqual(expected.contains(number), set.contains(member));
                // In the end most of them go
                if (random.uintLessThan(u8, 10) < @as(u8, if (step < 4000) 7 else 1)) {
                    const is_new = try set.add(gpa, member, 512);
                    try testing.expectEqual(!expected.contains(number), is_new);
                    try expected.put(gpa, number, {});
                } else {
                    try testing.expectEqual(expected.swapRemove(number), set.remove(gpa, member));
                }
                try testing.expectEqual(expected.count(), set.count());
            }
            var copy = try set.clone(gpa);
            defer copy.deinit(gpa);
            for (expected.keys()) |number| {
                const member = try std.fmt.bufPrint(&buf, "{d}{s}", .{ number, long[0..len] });
                try testing.expect(copy.contains(member));
            }
            try testing.expectEqual(members_count == 3000, set == .many);
        }
    }
}

test "a set without memory for a change stays as it was" {
    const gpa = testing.allocator;
    for ([_]usize{ 3, 400 }) |members_count| {
        var set: SetMembers = .empty;
        defer set.deinit(gpa);
        var buf: [8]u8 = undefined;
        for (0..members_count) |i| {
            const member = try std.fmt.bufPrint(&buf, "{d}", .{i});
            try testing.expect(try set.add(gpa, member, 512));
        }
        // The integers become texts, and those of the larger set go into a map
        var fail_index: usize = 0;
        while (true) : (fail_index += 1) {
            var failing: testing.FailingAllocator = .init(gpa, .{ .fail_index = fail_index });
            if (set.add(failing.allocator(), "text", 512)) |is_new| {
                try testing.expect(is_new);
                break;
            } else |err| switch (err) {
                error.OutOfMemory => {},
            }
            try testing.expectEqual(members_count, set.count());
            try testing.expect(set.contains("2") and !set.contains("text"));
        }
        try testing.expect(fail_index > 0);
        try testing.expectEqual(members_count + 1, set.count());
    }
}
