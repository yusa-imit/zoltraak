//! The members of a sorted set: texts, no two of them equal, each with a score that is a number.
//!
//! They have an order: by their score, and by their bytes where the scores are the same. A place
//! is an index in this order.
//!
//! A few members are in one block of memory, which takes the least of it. Many are in a tree, as a
//! block would have to move half of them for each one that comes or goes. There is a map too then,
//! to look for a member by its name. Both grow a little at a time.
//!
//! Allocation: the allocator is the same in all calls. Members are copied into it.

const std = @import("std");
const PackedEntries = @import("packed_entries.zig").PackedEntries;
const PartedMap = @import("../utils/parted_map.zig").PartedMap;
const TreeOf = @import("sorted_tree.zig").TreeOf;
const assert = std.debug.assert;
const text_behind = @import("../utils/text_behind.zig");

const Allocator = std.mem.Allocator;

pub const Entry = struct {
    score: f64,
    member: []const u8,

    pub fn isBefore(_: void, a: Entry, b: Entry) bool {
        return isOneBefore(a, b);
    }

    fn name(self: Entry) []const u8 {
        return self.member;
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

/// So few leave the tree again, if a block would not be more than half full. It is a good deal less
/// than what a block can hold, so that a set does not go to and fro.
const few_again = 32;

pub const SortedMembers = union(enum) {
    few: Few,
    many: *Many,

    /// Each entry has its member and the bytes of its score. They are in their order.
    const Few = PackedEntries(2, .named);

    pub const empty: SortedMembers = .{ .few = .empty };

    pub fn deinit(self: *SortedMembers, gpa: Allocator) void {
        switch (self.*) {
            .few => |*few| few.deinit(gpa),
            .many => |many| many.destroy(gpa),
        }
        self.* = undefined;
    }

    /// Copies of entries that are in order already, no two of them with the same member.
    pub fn fromSorted(gpa: Allocator, entries: []const Entry) Allocator.Error!SortedMembers {
        assert(std.sort.isSorted(Entry, entries, {}, Entry.isBefore));
        var few: Few = .empty;
        errdefer few.deinit(gpa);
        for (entries, 0..) |*entry, place| {
            const texts: Few.Entry = .{ entry.member, std.mem.asBytes(&entry.score) };
            if (!few.hasRoomFor(texts)) {
                const many: *Many = try .create(gpa, entries);
                few.deinit(gpa);
                return .{ .many = many };
            }
            try few.insert(gpa, place, texts);
        }
        return .{ .few = few };
    }

    pub fn count(self: *const SortedMembers) usize {
        return switch (self.*) {
            .few => |*few| few.count(),
            .many => |many| many.count(),
        };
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

    /// The entry at a place. It is good until the set changes.
    pub fn at(self: *const SortedMembers, place: usize) Entry {
        return switch (self.*) {
            .few => |*few| entryOf(few, place),
            .many => |many| many.tree.at(place).entry(),
        };
    }

    fn entryOf(few: *const Few, place: usize) Entry {
        const score = std.mem.bytesToValue(f64, few.at(place, 1)[0..8]);
        return .{ .score = score, .member = few.at(place, 0) };
    }

    /// From the first place to the last. The set must not change meanwhile.
    pub fn iterator(self: *const SortedMembers, places: Places) Iterator {
        return .{ .left = places.count(), .is_reverse = false, .source = switch (self.*) {
            .few => |*few| .{ .few = .{ .entries = few, .place = places.start } },
            .many => |many| .{ .many = .{ .parts = many.tree.partsFrom(places.start) } },
        } };
    }

    /// From the last place to the first.
    pub fn reverseIterator(self: *const SortedMembers, places: Places) Iterator {
        return .{ .left = places.count(), .is_reverse = true, .source = switch (self.*) {
            .few => |*few| .{ .few = .{ .entries = few, .place = places.end } },
            .many => |many| .{ .many = .{ .parts = many.tree.partsBefore(places.end) } },
        } };
    }

    pub const Iterator = struct {
        /// How many entries are still to come.
        left: usize,
        is_reverse: bool,
        source: union(enum) {
            /// The place of the next one, or in reverse the one behind it.
            few: struct { entries: *const Few, place: usize },
            /// The next of them, and where those after them are.
            many: struct { part: []const Item = &.{}, parts: Tree.Parts },
        },

        pub fn next(self: *Iterator) ?Entry {
            if (self.left == 0) return null;
            self.left -= 1;
            switch (self.source) {
                .few => |*it| {
                    if (self.is_reverse) it.place -= 1;
                    defer if (!self.is_reverse) {
                        it.place += 1;
                    };
                    return entryOf(it.entries, it.place);
                },
                .many => |*it| {
                    if (it.part.len == 0) {
                        const part = if (self.is_reverse) it.parts.previous() else it.parts.next();
                        it.part = part.?;
                    }
                    const len = it.part.len;
                    if (self.is_reverse) {
                        defer it.part = it.part[0 .. len - 1];
                        return it.part[len - 1].entry();
                    }
                    defer it.part = it.part[1..];
                    return it.part[0].entry();
                },
            }
        }
    };

    /// All entries in their order. Their members are not copies.
    pub fn all(self: *const SortedMembers, gpa: Allocator) Allocator.Error![]const Entry {
        const entries = try gpa.alloc(Entry, self.count());
        var it = self.iterator(self.allPlaces());
        for (entries) |*entry| entry.* = it.next().?;
        return entries;
    }

    pub fn scoreOf(self: *const SortedMembers, member: []const u8) ?f64 {
        return switch (self.*) {
            .few => |*few| entryOf(few, few.find(member) orelse return null).score,
            .many => |many| (many.by_name.get(member) orelse return null).score,
        };
    }

    pub fn placeOf(self: *const SortedMembers, member: []const u8) ?usize {
        if (self.* == .few) return self.few.find(member);
        const found = self.many.by_name.get(member) orelse return null;
        const place = self.countBelow(Item.of(found), isBeforeEntry);
        assert(std.mem.eql(u8, self.at(place).member, member));
        return place;
    }

    /// The number of entries that are below `limit`, of which all come before the others.
    /// `isBelowLimit` gets the limit and something that has a score and a name.
    fn countBelow(
        self: *const SortedMembers,
        limit: anytype,
        comptime isBelowLimit: anytype,
    ) usize {
        if (self.* == .many) return self.many.tree.countBelow(limit, isBelowLimit);
        var start: usize = 0;
        var end = self.count();
        while (start < end) {
            const middle = start + (end - start) / 2;
            if (isBelowLimit(limit, self.at(middle))) start = middle + 1 else end = middle;
        }
        return start;
    }

    fn isBeforeEntry(entry: anytype, candidate: anytype) bool {
        return isOneBefore(candidate, entry);
    }

    /// Give a member a score, whether it is there already or not. The member may not be a text of
    /// this set.
    pub fn put(
        self: *SortedMembers,
        gpa: Allocator,
        member: []const u8,
        score: f64,
    ) Allocator.Error!void {
        assert(!std.math.isNan(score));
        if (self.* == .few) {
            const few = &self.few;
            const new: Entry = .{ .score = score, .member = member };
            const place = self.countBelow(new, isBeforeEntry);
            if (few.find(member)) |place_old| {
                // It is itself one of those before its new place
                const is_later = place > place_old;
                few.setLast(place_old, std.mem.asBytes(&score));
                few.relocate(place_old, if (is_later) place - 1 else place);
                return;
            }
            const texts: Few.Entry = .{ member, std.mem.asBytes(&score) };
            if (few.hasRoomFor(texts)) return few.insert(gpa, place, texts);
            try self.makeMany(gpa);
        }
        try self.many.put(gpa, member, score);
    }

    fn makeMany(self: *SortedMembers, gpa: Allocator) Allocator.Error!void {
        const entries = try self.all(gpa);
        defer gpa.free(entries);
        const many: *Many = try .create(gpa, entries);
        self.few.deinit(gpa);
        self.* = .{ .many = many };
    }

    /// Returns whether it was there.
    pub fn remove(self: *SortedMembers, gpa: Allocator, member: []const u8) bool {
        const place = self.placeOf(member) orelse return false;
        self.removePlaces(gpa, .{ .start = place, .end = place + 1 });
        return true;
    }

    pub fn removePlaces(self: *SortedMembers, gpa: Allocator, places: Places) void {
        if (self.* == .few) return self.few.remove(gpa, places.start, places.count());
        if (places.count() == self.count()) {
            self.deinit(gpa);
            self.* = .empty;
            return;
        }
        var it = self.iterator(places);
        while (it.next()) |entry| self.many.forget(gpa, entry.member);
        self.many.tree.remove(gpa, places.start, places.end);
        if (self.count() <= few_again) self.makeFew(gpa) catch {}; // It can stay in the tree
    }

    /// Put the entries into one block if they are not too long for that.
    fn makeFew(self: *SortedMembers, gpa: Allocator) Allocator.Error!void {
        var few: Few = .empty;
        errdefer few.deinit(gpa);
        var len: usize = 0;
        var it = self.iterator(self.allPlaces());
        while (it.next()) |entry| len += entry.member.len;
        if (len > Few.size_max / 2) return;
        it = self.iterator(self.allPlaces());
        while (it.next()) |entry| {
            try few.insert(gpa, few.count(), .{ entry.member, std.mem.asBytes(&entry.score) });
        }
        self.deinit(gpa);
        self.* = .{ .few = few };
    }

    /// The members with a score between two limits.
    pub fn betweenScores(self: *const SortedMembers, least: ScoreLimit, most: ScoreLimit) Places {
        const start = self.countBelow(least, isBelowScore);
        const beyond: ScoreLimit = .{ .score = most.score, .is_included = !most.is_included };
        const end = self.countBelow(beyond, isBelowScore);
        return .{ .start = start, .end = @max(start, end) };
    }

    /// Whether an entry comes before a range that begins with `limit`.
    fn isBelowScore(limit: ScoreLimit, entry: anytype) bool {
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
    fn isBelow(least: MemberLimit, entry: anytype) bool {
        return switch (least) {
            .least => false,
            .most => true,
            .included => |member| std.mem.order(u8, entry.name(), member) == .lt,
            .excluded => |member| std.mem.order(u8, entry.name(), member) != .gt,
        };
    }

    /// Whether an entry does not come after a range that ends with `most`.
    fn isNotAbove(most: MemberLimit, entry: anytype) bool {
        return switch (most) {
            .least => false,
            .most => true,
            .included => |member| std.mem.order(u8, entry.name(), member) != .gt,
            .excluded => |member| std.mem.order(u8, entry.name(), member) == .lt,
        };
    }

    /// Put entries that are in no order into theirs.
    pub fn sort(entries: []Entry) void {
        std.mem.sort(Entry, entries, {}, Entry.isBefore);
    }
};

/// A member of a large set, with its text behind it.
pub const Member = extern struct {
    score: f64 align(4),
    len: u32 = undefined,

    pub fn name(self: *Member) []const u8 {
        return text_behind.of(self);
    }
};

/// What the tree has of a member. The score is here too, so that it can find a place without a
/// look at many of them.
const Item = struct {
    score: f64,
    member: *Member,

    fn of(member: *Member) Item {
        return .{ .score = member.score, .member = member };
    }

    fn entry(self: Item) Entry {
        return .{ .score = self.score, .member = self.member.name() };
    }

    fn name(self: Item) []const u8 {
        return self.member.name();
    }

    pub fn isBefore(self: Item, other: Item) bool {
        return isOneBefore(self, other);
    }
};

/// Both have a score and a name.
fn isOneBefore(one: anytype, other: anytype) bool {
    if (one.score != other.score) return one.score < other.score;
    return std.mem.lessThan(u8, one.name(), other.name());
}

/// 2 KB, of which half is moved to insert one.
const Tree = TreeOf(Item, 128, 64);

pub const Many = struct {
    /// The members belong to this.
    by_name: Map = .{},
    tree: Tree,

    const Map = PartedMap(*Member, Member.name);

    /// What each member takes here, if about two of three places have one.
    pub const places_size = (Map.place_size + @sizeOf(Item)) * 3 / 2;

    fn create(gpa: Allocator, entries: []const Entry) Allocator.Error!*Many {
        const many = try gpa.create(Many);
        errdefer gpa.destroy(many);
        var members: Map = .{};
        errdefer freeMembers(&members, gpa);
        const items = try gpa.alloc(Item, entries.len);
        defer gpa.free(items);
        for (items, entries) |*item, entry| {
            const room = try members.makeRoom(gpa, entry.member);
            item.* = .of(try text_behind.create(gpa, Member{ .score = entry.score }, entry.member));
            room.fill(item.member);
        }
        many.* = .{ .by_name = members, .tree = try .fromSorted(gpa, items) };
        return many;
    }

    fn freeMembers(members: *Map, gpa: Allocator) void {
        var it = members.iterator();
        while (it.next()) |member| text_behind.destroy(gpa, member);
        members.deinit(gpa);
    }

    fn destroy(self: *Many, gpa: Allocator) void {
        self.tree.deinit(gpa);
        freeMembers(&self.by_name, gpa);
        gpa.destroy(self);
    }

    fn count(self: *const Many) usize {
        assert(self.tree.count() == self.by_name.count());
        return self.tree.count();
    }

    fn put(self: *Many, gpa: Allocator, name: []const u8, score: f64) Allocator.Error!void {
        if (self.by_name.get(name)) |member| {
            if (member.score == score) return;
            try self.move(gpa, member, score);
            member.score = score;
            return;
        }
        const room = try self.by_name.makeRoom(gpa, name);
        const member = try text_behind.create(gpa, Member{ .score = score }, name);
        errdefer text_behind.destroy(gpa, member);
        try self.tree.insert(gpa, .of(member));
        room.fill(member);
    }

    /// Move a member in the tree to the place for another score.
    fn move(self: *Many, gpa: Allocator, member: *Member, score: f64) Allocator.Error!void {
        const old: Item = .of(member);
        if (self.tree.changeScore(old, score)) return;
        // Only this can fail, so it comes first
        try self.tree.insert(gpa, .{ .score = score, .member = member });
        const place = self.tree.countBelow(old, SortedMembers.isBeforeEntry);
        self.tree.remove(gpa, place, place + 1);
    }

    /// Free a member. The tree has still to remove its entry.
    fn forget(self: *Many, gpa: Allocator, name: []const u8) void {
        text_behind.destroy(gpa, self.by_name.fetchRemoveAndShrink(gpa, name).?);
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

    const entries = try members.all(gpa);
    defer gpa.free(entries);
    var copy: SortedMembers = try .fromSorted(gpa, entries);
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

    for ([_][]const u8{ "a", "b", "c", "d" }) |member| try members.put(gpa, member, 0);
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

test "members go into a tree and leave it, unless they are too long for a block" {
    const gpa = testing.allocator;
    const text: [1000]u8 = @splat('x');
    for ([_]usize{ 2, 300 }) |len| {
        var members: SortedMembers = .empty;
        defer members.deinit(gpa);
        const most: usize = if (len == 2) 400 else 40;
        for (0..most) |i| {
            var member = text[0..1000].*;
            std.mem.writeInt(u16, member[0..2], @intCast(i), .big);
            try members.put(gpa, member[0..len], @floatFromInt(i));
        }
        try testing.expect(members == .many);
        for (0..most) |i| {
            try testing.expectEqual(i, std.mem.readInt(u16, members.at(i).member[0..2], .big));
        }
        members.removePlaces(gpa, .{ .start = 10, .end = most - few_again + 9 });
        try testing.expect(members == .many);
        members.removePlaces(gpa, .{ .start = 0, .end = 1 });
        try testing.expectEqual(len == 2, members == .few);
        try testing.expectEqual(few_again, members.count());
        try testing.expectEqual(9, members.at(8).score);
        try testing.expectEqual(@as(f64, @floatFromInt(most - 1)), members.at(few_again - 1).score);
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
        if (members == .many) has_been_tree = true;
        try testing.expect(members == .few or members.count() > few_again);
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
