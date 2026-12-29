//! The members of a sorted set: texts, no two of them equal, each with a score that is a number.
//!
//! They have an order: by their score, and by their bytes where the scores are the same. A place
//! is an index in this order. To look for a member by its name, there is a map to its score too.
//!
//! A few members are in an array, which takes the least memory. Many are in a tree, as an array
//! would have to move half of them for each one that comes or goes.
//!
//! Allocation: the allocator is the same in all calls. Members are copied into it.

const std = @import("std");
const Marks = @import("../utils/map_marks.zig").Marks;
const Tree = @import("sorted_tree.zig").Tree;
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

    pub const none: Places = .{ .start = 0, .end = 0 };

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

/// More than this go into a tree.
const list_len_max = 128;
/// So few go back into an array. It is a good deal less, so that a set does not go to and fro.
const list_len_again = 32;

pub const SortedMembers = struct {
    scores: std.StringHashMapUnmanaged(f64) = .empty,
    marks: Marks = .{},
    /// In their order. The members are the keys of `scores`.
    entries: union(enum) { list: std.ArrayList(Entry), tree: Tree } = .{ .list = .empty },

    pub const empty: SortedMembers = .{};

    pub fn deinit(self: *SortedMembers, gpa: Allocator) void {
        var it = self.iterator(self.allPlaces());
        while (it.next()) |entry| gpa.free(entry.member);
        switch (self.entries) {
            inline else => |*entries| entries.deinit(gpa),
        }
        self.scores.deinit(gpa);
        self.* = undefined;
    }

    /// Copies of entries that are in order already, no two of them with the same member.
    pub fn fromSorted(gpa: Allocator, entries: []const Entry) !SortedMembers {
        assert(std.sort.isSorted(Entry, entries, {}, Entry.isBefore));
        var self: SortedMembers = .empty;
        errdefer self.deinit(gpa);
        if (entries.len <= list_len_max) {
            try self.entries.list.ensureTotalCapacityPrecise(gpa, entries.len);
        }
        try self.scores.ensureTotalCapacity(gpa, @intCast(entries.len));
        for (entries) |entry| {
            const member = try gpa.dupe(u8, entry.member);
            errdefer gpa.free(member);
            try self.insert(gpa, .{ .score = entry.score, .member = member });
            self.scores.putAssumeCapacityNoClobber(member, entry.score);
        }
        return self;
    }

    pub fn count(self: *const SortedMembers) usize {
        const len = switch (self.entries) {
            .list => |list| list.items.len,
            .tree => |*tree| tree.count(),
        };
        assert(len == self.scores.count());
        return len;
    }

    /// The length of the longest member.
    pub fn longest(self: *const SortedMembers) usize {
        var len_max: usize = 0;
        var it = self.iterator(self.allPlaces());
        while (it.next()) |entry| len_max = @max(len_max, entry.member.len);
        return len_max;
    }

    fn allPlaces(self: *const SortedMembers) Places {
        return .{ .start = 0, .end = self.count() };
    }

    pub fn at(self: *const SortedMembers, place: usize) Entry {
        return switch (self.entries) {
            .list => |list| list.items[place],
            .tree => |*tree| tree.at(place),
        };
    }

    /// From the first place to the last. The set must not change meanwhile.
    pub fn iterator(self: *const SortedMembers, places: Places) Iterator {
        return .{
            .left = places.count(),
            .is_reverse = false,
            .part = switch (self.entries) {
                .list => |list| list.items[places.start..places.end],
                .tree => &.{},
            },
            .parts = switch (self.entries) {
                .list => null,
                .tree => |*tree| tree.partsFrom(places.start),
            },
        };
    }

    /// From the last place to the first.
    pub fn reverseIterator(self: *const SortedMembers, places: Places) Iterator {
        var it = self.iterator(places);
        it.is_reverse = true;
        if (self.entries == .tree) it.parts = self.entries.tree.partsBefore(places.end);
        return it;
    }

    pub const Iterator = struct {
        /// How many entries are still to come.
        left: usize,
        is_reverse: bool,
        /// The next of them.
        part: []const Entry,
        /// Where those after `part` are.
        parts: ?Tree.Parts,

        pub fn next(self: *Iterator) ?Entry {
            if (self.left == 0) return null;
            if (self.part.len == 0) {
                const parts = &self.parts.?;
                self.part = (if (self.is_reverse) parts.previous() else parts.next()).?;
            }
            self.left -= 1;
            const len = self.part.len;
            if (self.is_reverse) {
                defer self.part = self.part[0 .. len - 1];
                return self.part[len - 1];
            }
            defer self.part = self.part[1..];
            return self.part[0];
        }
    };

    /// All entries in their order. They are a copy in the arena if they are not in an array.
    pub fn all(self: *const SortedMembers, arena: Allocator) ![]const Entry {
        if (self.entries == .list) return self.entries.list.items;
        const copy = try arena.alloc(Entry, self.count());
        var it = self.iterator(self.allPlaces());
        for (copy) |*entry| entry.* = it.next().?;
        return copy;
    }

    pub fn scoreOf(self: *const SortedMembers, member: []const u8) ?f64 {
        return self.scores.get(member);
    }

    pub fn placeOf(self: *const SortedMembers, member: []const u8) ?usize {
        const score = self.scores.get(member) orelse return null;
        const place = self.countBelow(Entry{ .score = score, .member = member }, isBeforeEntry);
        assert(std.mem.eql(u8, self.at(place).member, member));
        return place;
    }

    /// The number of entries that are below `limit`. All of them come before the others.
    fn countBelow(
        self: *const SortedMembers,
        limit: anytype,
        comptime isBelowLimit: fn (@TypeOf(limit), Entry) bool,
    ) usize {
        return switch (self.entries) {
            .list => |list| std.sort.partitionPoint(Entry, list.items, limit, isBelowLimit),
            .tree => |*tree| tree.countBelow(limit, isBelowLimit),
        };
    }

    fn isBeforeEntry(entry: Entry, candidate: Entry) bool {
        return Entry.isBefore({}, candidate, entry);
    }

    /// Give a member a score, whether it is there already or not.
    pub fn put(self: *SortedMembers, gpa: Allocator, member: []const u8, score: f64) !void {
        assert(!std.math.isNan(score));
        if (self.scores.getEntry(member)) |found| {
            const old: Entry = .{ .score = found.value_ptr.*, .member = found.key_ptr.* };
            if (old.score == score) return;
            try self.move(gpa, old, score);
            found.value_ptr.* = score;
            return;
        }
        try self.marks.prepareToAdd(gpa, &self.scores);
        const entry: Entry = .{ .score = score, .member = try gpa.dupe(u8, member) };
        errdefer gpa.free(entry.member);
        try self.insert(gpa, entry);
        self.scores.putAssumeCapacityNoClobber(entry.member, score);
    }

    fn insert(self: *SortedMembers, gpa: Allocator, entry: Entry) !void {
        if (self.entries == .list and self.entries.list.items.len == list_len_max) {
            const tree: Tree = try .fromSorted(gpa, self.entries.list.items);
            self.entries.list.deinit(gpa);
            self.entries = .{ .tree = tree };
        }
        switch (self.entries) {
            .list => |*list| try list.insert(gpa, self.countBelow(entry, isBeforeEntry), entry),
            .tree => |*tree| try tree.insert(gpa, entry),
        }
    }

    /// Move an entry to the place for another score.
    fn move(self: *SortedMembers, gpa: Allocator, old: Entry, score: f64) !void {
        const new: Entry = .{ .score = score, .member = old.member };
        switch (self.entries) {
            .list => |*list| {
                _ = list.orderedRemove(self.countBelow(old, isBeforeEntry));
                list.insertAssumeCapacity(self.countBelow(new, isBeforeEntry), new);
            },
            .tree => |*tree| {
                if (tree.changeScore(old, score)) return;
                // Only this can fail, so it comes first
                try tree.insert(gpa, new);
                const old_place = tree.countBelow(old, isBeforeEntry);
                tree.remove(gpa, old_place, old_place + 1);
            },
        }
    }

    /// Returns whether it was there.
    pub fn remove(self: *SortedMembers, gpa: Allocator, member: []const u8) bool {
        const place = self.placeOf(member) orelse return false;
        self.removePlaces(gpa, .{ .start = place, .end = place + 1 });
        return true;
    }

    pub fn removePlaces(self: *SortedMembers, gpa: Allocator, places: Places) void {
        const is_all = places.count() == self.count();
        var it = self.iterator(places);
        while (it.next()) |entry| {
            const is_removed = self.scores.remove(entry.member);
            assert(is_removed);
            self.marks.noteRemoval(&self.scores, entry.member);
            gpa.free(entry.member);
        }
        switch (self.entries) {
            .list => |*list| list.replaceRangeAssumeCapacity(places.start, places.count(), &.{}),
            .tree => |*tree| if (is_all) {
                tree.deinit(gpa);
                self.entries = .{ .list = .empty };
            } else {
                tree.remove(gpa, places.start, places.end);
                if (tree.count() <= list_len_again) self.makeList(gpa);
            },
        }
    }

    /// Put the entries into an array if there is memory for that.
    fn makeList(self: *SortedMembers, gpa: Allocator) void {
        var list = std.ArrayList(Entry).initCapacity(gpa, self.count()) catch return;
        var it = self.iterator(self.allPlaces());
        while (it.next()) |entry| list.appendAssumeCapacity(entry);
        self.entries.tree.deinit(gpa);
        self.entries = .{ .list = list };
        self.marks.giveBack(gpa, &self.scores, 2 * list_len_max) catch {}; // It can stay so large
    }

    /// The members with a score between two limits.
    pub fn betweenScores(self: *const SortedMembers, least: ScoreLimit, most: ScoreLimit) Places {
        const start = self.countBelow(least, isBelowScore);
        const beyond: ScoreLimit = .{ .score = most.score, .is_included = !most.is_included };
        const end = self.countBelow(beyond, isBelowScore);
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
        const len = self.count();
        if (len == 0) return .none;
        const first = self.at(0);
        const last = self.at(len - 1);
        if (first.score == last.score) {
            const start = self.countBelow(least, isBelow);
            const end = self.countBelow(most, isNotAbove);
            return .{ .start = start, .end = @max(start, end) };
        }
        if (isBelow(least, last) or !isNotAbove(most, first)) return .none;
        if (is_reverse) {
            var it = self.reverseIterator(self.allPlaces());
            var end = len;
            while (!isNotAbove(most, it.next().?)) end -= 1;
            var start = end;
            it = self.reverseIterator(.{ .start = 0, .end = end });
            while (it.next()) |entry| : (start -= 1) if (isBelow(least, entry)) break;
            return .{ .start = start, .end = end };
        }
        var it = self.iterator(self.allPlaces());
        var start: usize = 0;
        while (isBelow(least, it.next().?)) start += 1;
        var end = start;
        it = self.iterator(.{ .start = start, .end = len });
        while (it.next()) |entry| : (end += 1) if (!isNotAbove(most, entry)) break;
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

fn expectMembers(expected: []const u8, members: *const SortedMembers) !void {
    var text = std.ArrayList(u8).empty;
    defer text.deinit(testing.allocator);
    var it = members.iterator(members.allPlaces());
    while (it.next()) |entry| {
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
    try expectMembers("c-inf z1 a2 b2", &members);
    try testing.expectEqual(3, members.placeOf("b"));
    try testing.expectEqual(null, members.placeOf("d"));

    try members.put(gpa, "z", 2);
    try members.put(gpa, "c", 1.5);
    try expectMembers("c1.5 a2 b2 z2", &members);
    try testing.expectEqual(1.5, members.scoreOf("c"));
    try testing.expect(members.remove(gpa, "a"));
    try testing.expect(!members.remove(gpa, "a"));
    try testing.expectEqual(null, members.scoreOf("a"));

    var copy: SortedMembers = try .fromSorted(gpa, members.entries.list.items);
    defer copy.deinit(gpa);
    members.removePlaces(gpa, .{ .start = 0, .end = 2 });
    try expectMembers("z2", &members);
    try expectMembers("c1.5 b2 z2", &copy);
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

    for (members.entries.list.items) |entry| members.scores.getPtr(entry.member).?.* = 0;
    for (members.entries.list.items) |*entry| entry.score = 0;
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

test "it is what a list of all pairs says, however many there are" {
    const gpa = testing.allocator;
    var members: SortedMembers = .empty;
    defer members.deinit(gpa);
    var scores: [1000]?f64 = @splat(null);
    var prng: std.Random.DefaultPrng = .init(5);
    const random = prng.random();
    var has_been_tree = false;
    for (0..30_000) |round| {
        const index = random.uintLessThan(u16, scores.len);
        const member = std.mem.asBytes(&index);
        // It gets large and small in turn
        const is_growing = round / 3000 % 2 == 0;
        if (random.uintLessThan(usize, 8) < @as(usize, if (is_growing) 7 else 2)) {
            const score: f64 = @floatFromInt(random.intRangeAtMost(i8, -5, 5));
            try members.put(gpa, member, score);
            scores[index] = score;
        } else {
            try testing.expectEqual(scores[index] != null, members.remove(gpa, member));
            scores[index] = null;
        }
        try testing.expectEqual(scores[index], members.scoreOf(member));
        const is_tree = members.entries == .tree;
        if (is_tree) has_been_tree = true;
        const len = members.count();
        try testing.expect(if (is_tree) len > list_len_again else len <= list_len_max);
        if (round % 100 == 0) try expectPairs(&members, &scores);
    }
    try testing.expect(has_been_tree);
    members.removePlaces(gpa, members.allPlaces());
    try expectPairs(&members, &@splat(null));
}

fn expectPairs(members: *const SortedMembers, scores: *const [1000]?f64) !void {
    var count: usize = 0;
    for (scores, 0..) |score, i| {
        const index: u16 = @intCast(i);
        try testing.expectEqual(score, members.scoreOf(std.mem.asBytes(&index)));
        if (score != null) count += 1;
    }
    try testing.expectEqual(count, members.count());

    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const entries = try members.all(arena_state.allocator());
    try testing.expectEqual(count, entries.len);
    try testing.expect(std.sort.isSorted(Entry, entries, {}, Entry.isBefore));
    const middle: Places = .{ .start = count / 3, .end = count - count / 4 };
    var it = members.reverseIterator(middle);
    for (0..middle.count()) |i| {
        try testing.expectEqual(entries[middle.end - 1 - i], it.next().?);
    }
    try testing.expectEqual(null, it.next());
    for (entries, 0..) |entry, place| {
        const index = std.mem.bytesToValue(u16, entry.member[0..2]);
        try testing.expectEqual(scores[index], entry.score);
        try testing.expectEqual(place, members.placeOf(entry.member));
    }
}
