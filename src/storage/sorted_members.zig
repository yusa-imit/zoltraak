//! The members of a sorted set: texts, no two of them equal, each with a score that is a number.
//!
//! They have an order: by their score, and by their bytes where the scores are the same. A place
//! is an index in this order. To look for a member by its name, there is a map to its score too.
//!
//! Allocation: the allocator is the same in all calls. Members are copied into it.

const std = @import("std");
const assert = std.debug.assert;

const Allocator = std.mem.Allocator;

pub const Entry = struct {
    score: f64,
    member: []const u8,

    pub fn isBefore(_: void, a: Entry, b: Entry) bool {
        if (a.score != b.score) return a.score < b.score;
        return std.mem.lessThan(u8, a.member, b.member);
    }
};

/// The places from `start` to `end`, without `end`.
pub const Places = struct {
    start: usize,
    end: usize,

    pub fn count(self: Places) usize {
        return self.end - self.start;
    }
};

/// Where a range of scores begins or ends.
pub const ScoreLimit = struct { score: f64, is_included: bool = true };

/// Where a range of members begins or ends. That makes sense if all have the same score.
pub const MemberLimit = union(enum) {
    /// Before the first member
    least,
    included: []const u8,
    excluded: []const u8,
    /// After the last one
    most,
};

pub const SortedMembers = struct {
    scores: std.StringHashMapUnmanaged(f64) = .empty,
    /// In their order. The members are the keys of `scores`.
    entries: std.ArrayList(Entry) = .empty,

    pub const empty: SortedMembers = .{};

    pub fn deinit(self: *SortedMembers, gpa: Allocator) void {
        for (self.entries.items) |entry| gpa.free(entry.member);
        self.entries.deinit(gpa);
        self.scores.deinit(gpa);
        self.* = undefined;
    }

    /// Copies of entries that are in order already, no two of them with the same member.
    pub fn fromSorted(gpa: Allocator, entries: []const Entry) !SortedMembers {
        assert(std.sort.isSorted(Entry, entries, {}, Entry.isBefore));
        var self: SortedMembers = .empty;
        errdefer self.deinit(gpa);
        try self.entries.ensureTotalCapacityPrecise(gpa, entries.len);
        try self.scores.ensureTotalCapacity(gpa, @intCast(entries.len));
        for (entries) |entry| {
            const member = try gpa.dupe(u8, entry.member);
            self.entries.appendAssumeCapacity(.{ .score = entry.score, .member = member });
            self.scores.putAssumeCapacityNoClobber(member, entry.score);
        }
        return self;
    }

    pub fn clone(self: *const SortedMembers, gpa: Allocator) !SortedMembers {
        return fromSorted(gpa, self.entries.items);
    }

    pub fn count(self: *const SortedMembers) usize {
        assert(self.entries.items.len == self.scores.count());
        return self.entries.items.len;
    }

    /// The length of the longest member.
    pub fn longest(self: *const SortedMembers) usize {
        var len_max: usize = 0;
        for (self.entries.items) |entry| len_max = @max(len_max, entry.member.len);
        return len_max;
    }

    pub fn scoreOf(self: *const SortedMembers, member: []const u8) ?f64 {
        return self.scores.get(member);
    }

    pub fn placeOf(self: *const SortedMembers, member: []const u8) ?usize {
        const score = self.scores.get(member) orelse return null;
        const place = self.placeFor(.{ .score = score, .member = member });
        assert(std.mem.eql(u8, self.entries.items[place].member, member));
        return place;
    }

    /// The place of an entry, or the one that it would get.
    fn placeFor(self: *const SortedMembers, entry: Entry) usize {
        return std.sort.partitionPoint(Entry, self.entries.items, entry, isBeforeEntry);
    }

    fn isBeforeEntry(entry: Entry, candidate: Entry) bool {
        return Entry.isBefore({}, candidate, entry);
    }

    /// Give a member a score, whether it is there already or not.
    pub fn put(self: *SortedMembers, gpa: Allocator, member: []const u8, score: f64) !void {
        assert(!std.math.isNan(score));
        if (self.scores.getEntry(member)) |found| {
            const old_place = self.placeFor(.{ .score = found.value_ptr.*, .member = member });
            const owned = self.entries.orderedRemove(old_place).member;
            found.value_ptr.* = score;
            const entry: Entry = .{ .score = score, .member = owned };
            self.entries.insertAssumeCapacity(self.placeFor(entry), entry);
            return;
        }
        try self.entries.ensureUnusedCapacity(gpa, 1);
        try self.scores.ensureUnusedCapacity(gpa, 1);
        const entry: Entry = .{ .score = score, .member = try gpa.dupe(u8, member) };
        self.entries.insertAssumeCapacity(self.placeFor(entry), entry);
        self.scores.putAssumeCapacityNoClobber(entry.member, score);
    }

    /// Returns whether it was there.
    pub fn remove(self: *SortedMembers, gpa: Allocator, member: []const u8) bool {
        const place = self.placeOf(member) orelse return false;
        self.removePlaces(gpa, .{ .start = place, .end = place + 1 });
        return true;
    }

    pub fn removePlaces(self: *SortedMembers, gpa: Allocator, places: Places) void {
        for (self.entries.items[places.start..places.end]) |entry| {
            const is_removed = self.scores.remove(entry.member);
            assert(is_removed);
            gpa.free(entry.member);
        }
        self.entries.replaceRangeAssumeCapacity(places.start, places.count(), &.{});
    }

    /// The members with a score between two limits.
    pub fn betweenScores(self: *const SortedMembers, least: ScoreLimit, most: ScoreLimit) Places {
        const entries = self.entries.items;
        const start = std.sort.partitionPoint(Entry, entries, least, isBelowScore);
        const beyond: ScoreLimit = .{ .score = most.score, .is_included = !most.is_included };
        const end = std.sort.partitionPoint(Entry, entries, beyond, isBelowScore);
        return .{ .start = start, .end = @max(start, end) };
    }

    /// Whether an entry comes before a range that begins with `limit`.
    fn isBelowScore(limit: ScoreLimit, entry: Entry) bool {
        return entry.score < limit.score or
            (entry.score == limit.score and !limit.is_included);
    }

    /// The members between two limits, if all of them have the same score. If not, this is what
    /// Redis finds when it looks through a small set from its start or, in reverse, its end.
    pub fn betweenMembers(
        self: *const SortedMembers,
        least: MemberLimit,
        most: MemberLimit,
        is_reverse: bool,
    ) Places {
        const entries = self.entries.items;
        const none: Places = .{ .start = 0, .end = 0 };
        if (entries.len == 0) return none;
        const last = entries[entries.len - 1];
        if (entries[0].score == last.score) {
            const start = std.sort.partitionPoint(Entry, entries, least, isBelow);
            const end = std.sort.partitionPoint(Entry, entries, most, isNotAbove);
            return .{ .start = start, .end = @max(start, end) };
        }
        if (isBelow(least, last) or !isNotAbove(most, entries[0])) return none;
        if (is_reverse) {
            var end = entries.len;
            while (!isNotAbove(most, entries[end - 1])) end -= 1;
            var start = end;
            while (start > 0 and !isBelow(least, entries[start - 1])) start -= 1;
            return .{ .start = start, .end = end };
        }
        var start: usize = 0;
        while (isBelow(least, entries[start])) start += 1;
        var end = start;
        while (end < entries.len and isNotAbove(most, entries[end])) end += 1;
        return .{ .start = start, .end = end };
    }

    /// Whether an entry comes before a range that begins with `least`.
    fn isBelow(least: MemberLimit, entry: Entry) bool {
        return switch (least) {
            .least => false,
            .most => true,
            .included => |member| std.mem.order(u8, entry.member, member) == .lt,
            .excluded => |member| std.mem.order(u8, entry.member, member) != .gt,
        };
    }

    /// Whether an entry does not come after a range that ends with `most`.
    fn isNotAbove(most: MemberLimit, entry: Entry) bool {
        return switch (most) {
            .least => false,
            .most => true,
            .included => |member| std.mem.order(u8, entry.member, member) != .gt,
            .excluded => |member| std.mem.order(u8, entry.member, member) == .lt,
        };
    }

    /// Put entries that are in no order into theirs.
    pub fn sort(entries: []Entry) void {
        std.mem.sort(Entry, entries, {}, Entry.isBefore);
    }
};

const testing = std.testing;

fn expectMembers(expected: []const u8, entries: []const Entry) !void {
    var text = std.ArrayList(u8).empty;
    defer text.deinit(testing.allocator);
    for (entries) |entry| {
        try text.print(testing.allocator, "{s}{d} ", .{ entry.member, entry.score });
    }
    try testing.expectEqualStrings(expected, std.mem.trimEnd(u8, text.items, " "));
}

test "members are ordered by score, and by name where it is the same" {
    const gpa = testing.allocator;
    var members: SortedMembers = .empty;
    defer members.deinit(gpa);
    for ([_]Entry{
        .{ .score = 2, .member = "b" },
        .{ .score = 1, .member = "z" },
        .{ .score = 2, .member = "a" },
        .{ .score = -std.math.inf(f64), .member = "c" },
    }) |entry| try members.put(gpa, entry.member, entry.score);
    try expectMembers("c-inf z1 a2 b2", members.entries.items);
    try testing.expectEqual(3, members.placeOf("b"));
    try testing.expectEqual(null, members.placeOf("d"));

    try members.put(gpa, "z", 2);
    try members.put(gpa, "c", 1.5);
    try expectMembers("c1.5 a2 b2 z2", members.entries.items);
    try testing.expectEqual(1.5, members.scoreOf("c"));
    try testing.expect(members.remove(gpa, "a"));
    try testing.expect(!members.remove(gpa, "a"));
    try testing.expectEqual(null, members.scoreOf("a"));

    var copy = try members.clone(gpa);
    defer copy.deinit(gpa);
    members.removePlaces(gpa, .{ .start = 0, .end = 2 });
    try expectMembers("z2", members.entries.items);
    try expectMembers("c1.5 b2 z2", copy.entries.items);
    try testing.expectEqual(1, copy.placeOf("b"));
}

test "a score of zero has no sign in the order" {
    const gpa = testing.allocator;
    var members: SortedMembers = .empty;
    defer members.deinit(gpa);
    try members.put(gpa, "b", -0.0);
    try members.put(gpa, "a", 0.0);
    try testing.expectEqual(1, members.placeOf("b"));
    try testing.expect(members.remove(gpa, "b"));
}

test "ranges include their limits or not" {
    const gpa = testing.allocator;
    var members: SortedMembers = .empty;
    defer members.deinit(gpa);
    for ([_][]const u8{ "a", "b", "c", "d" }, [_]f64{ 1, 2, 2, 3 }) |member, score| {
        try members.put(gpa, member, score);
    }
    const inf = std.math.inf(f64);
    for ([_]struct { ScoreLimit, ScoreLimit, usize, usize }{
        .{ .{ .score = -inf }, .{ .score = inf }, 0, 4 },
        .{ .{ .score = 2 }, .{ .score = 2 }, 1, 3 },
        .{ .{ .score = 1, .is_included = false }, .{ .score = 3, .is_included = false }, 1, 3 },
        .{ .{ .score = 2, .is_included = false }, .{ .score = 2 }, 3, 3 },
        .{ .{ .score = 3 }, .{ .score = 1 }, 3, 3 },
        .{ .{ .score = 4 }, .{ .score = inf }, 4, 4 },
    }) |case| {
        const places = members.betweenScores(case[0], case[1]);
        try testing.expectEqual(Places{ .start = case[2], .end = case[3] }, places);
    }

    for (members.entries.items) |entry| members.scores.getPtr(entry.member).?.* = 0;
    for (members.entries.items) |*entry| entry.score = 0;
    for ([_]struct { MemberLimit, MemberLimit, usize, usize }{
        .{ .least, .most, 0, 4 },
        .{ .{ .included = "b" }, .{ .included = "c" }, 1, 3 },
        .{ .{ .excluded = "b" }, .{ .excluded = "d" }, 2, 3 },
        .{ .{ .included = "bb" }, .most, 2, 4 },
        .{ .{ .included = "c" }, .{ .included = "b" }, 2, 2 },
        .{ .most, .least, 4, 4 },
        .{ .least, .least, 0, 0 },
    }) |case| {
        const places = members.betweenMembers(case[0], case[1], false);
        try testing.expectEqual(Places{ .start = case[2], .end = case[3] }, places);
    }
}

test "a range of members with different scores stays inside the set" {
    const gpa = testing.allocator;
    var members: SortedMembers = .empty;
    defer members.deinit(gpa);
    for ([_][]const u8{ "x", "a", "d", "b" }, 0..) |member, score| {
        try members.put(gpa, member, @floatFromInt(score));
    }
    for ([_]struct { MemberLimit, MemberLimit, usize, usize, usize, usize }{
        .{ .least, .most, 0, 4, 0, 4 },
        .{ .{ .included = "a" }, .{ .included = "a" }, 0, 0, 0, 0 },
        .{ .{ .included = "b" }, .most, 0, 4, 2, 4 },
        .{ .{ .included = "c" }, .most, 0, 0, 0, 0 },
        .{ .{ .included = "b" }, .{ .excluded = "a" }, 0, 0, 0, 0 },
        .{ .most, .least, 0, 0, 0, 0 },
    }) |case| {
        const places = members.betweenMembers(case[0], case[1], false);
        try testing.expectEqual(Places{ .start = case[2], .end = case[3] }, places);
        const reverse = members.betweenMembers(case[0], case[1], true);
        try testing.expectEqual(Places{ .start = case[4], .end = case[5] }, reverse);
    }
}

test "it is what a list of all pairs says" {
    const gpa = testing.allocator;
    var members: SortedMembers = .empty;
    defer members.deinit(gpa);
    var scores: [40]?f64 = @splat(null);
    var prng: std.Random.DefaultPrng = .init(5);
    const random = prng.random();
    for (0..5000) |_| {
        const index = random.uintLessThan(u8, scores.len);
        const member = &[_]u8{index};
        if (random.boolean()) {
            const score: f64 = @floatFromInt(random.intRangeAtMost(i8, -5, 5));
            try members.put(gpa, member, score);
            scores[index] = score;
        } else {
            try testing.expectEqual(scores[index] != null, members.remove(gpa, member));
            scores[index] = null;
        }
        var count: usize = 0;
        for (scores, 0..) |score, i| {
            try testing.expectEqual(score, members.scoreOf(&.{@intCast(i)}));
            if (score != null) count += 1;
        }
        try testing.expectEqual(count, members.count());
        const entries = members.entries.items;
        try testing.expect(std.sort.isSorted(Entry, entries, {}, Entry.isBefore));
    }
}
