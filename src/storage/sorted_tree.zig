//! The entries of a large sorted set in their order. An array would have to move half of them for
//! each one that comes or goes.
//!
//! It is a B+ tree. Every leaf has some entries, and a branch knows for each of its children how
//! many entries are under it and which one is the first. So to find an entry, or the place of one,
//! or the one at a place, takes a step for each level, and there are four for a million entries.
//!
//!   - No node is empty, and all leaves are at the same height.
//!   - A node that has got small is merged with one beside it when both fit into three quarters of
//!     one. So two that stand beside each other are at least so full together, or neither is small.
//!   - Entries that come in order leave full leaves behind, as only the last node is split at its
//!     end.
//!
//! Allocation: one node at a time, before anything changes. To remove needs no memory. The entries
//! belong to the caller: this never looks at the member of one that is being removed.

const std = @import("std");
const Entry = @import("sorted_members.zig").Entry;

const Allocator = std.mem.Allocator;
const assert = std.debug.assert;
const testing = std.testing;

/// 3 KB, of which half is moved to insert one.
pub const Tree = TreeOf(128, 64);

/// More levels than there can be, as a node has at least two children on average.
const height_max = 64;

fn TreeOf(comptime leaf_len_max: usize, comptime branch_len_max: usize) type {
    return struct {
        const Self = @This();

        /// All entries. `first` is the first of them.
        root: Child,
        /// The number of branches above each leaf.
        height: usize,

        /// Which one it is follows from its height.
        const Node = union { leaf: *Leaf, branch: *Branch };

        const Child = struct { node: Node, count: usize, first: Entry };

        const Leaf = struct {
            len: usize,
            previous: ?*Leaf,
            next: ?*Leaf,
            entries: [leaf_len_max]Entry,

            fn all(self: *Leaf) []Entry {
                return self.entries[0..self.len];
            }
        };

        const Branch = struct {
            len: usize,
            children: [branch_len_max]Child,

            fn all(self: *Branch) []Child {
                return self.children[0..self.len];
            }

            fn insert(self: *Branch, index: usize, child: Child) void {
                self.len += 1;
                const children = self.all();
                @memmove(children[index + 1 ..], children[index .. children.len - 1]);
                children[index] = child;
            }

            fn remove(self: *Branch, index: usize) void {
                const children = self.all();
                @memmove(children[index .. children.len - 1], children[index + 1 ..]);
                self.len -= 1;
            }
        };

        /// An entry in a leaf, or the end of one.
        const Spot = struct { leaf: *Leaf, index: usize };

        /// `entries` are in order, and there is at least one.
        pub fn fromSorted(gpa: Allocator, entries: []const Entry) !Self {
            const leaf = try gpa.create(Leaf);
            leaf.* = .{ .len = 1, .previous = null, .next = null, .entries = undefined };
            leaf.entries[0] = entries[0];
            var self: Self = .{
                .root = .{ .node = .{ .leaf = leaf }, .count = 1, .first = entries[0] },
                .height = 0,
            };
            errdefer self.deinit(gpa);
            for (entries[1..]) |entry| try self.insert(gpa, entry);
            return self;
        }

        /// Free everything but the entries.
        pub fn deinit(self: *Self, gpa: Allocator) void {
            free(gpa, self.root.node, self.height);
            self.* = undefined;
        }

        fn free(gpa: Allocator, node: Node, height: usize) void {
            if (height == 0) return gpa.destroy(node.leaf);
            for (node.branch.all()) |child| free(gpa, child.node, height - 1);
            gpa.destroy(node.branch);
        }

        pub fn count(self: *const Self) usize {
            return self.root.count;
        }

        /// The bytes of all nodes.
        pub fn size(self: *const Self) usize {
            return sizeOf(self.root.node, self.height);
        }

        fn sizeOf(node: Node, height: usize) usize {
            if (height == 0) return @sizeOf(Leaf);
            var sum: usize = @sizeOf(Branch);
            for (node.branch.all()) |child| sum += sizeOf(child.node, height - 1);
            return sum;
        }

        pub fn at(self: *const Self, place: usize) Entry {
            const spot = self.spotOf(place);
            return spot.leaf.entries[spot.index];
        }

        fn spotOf(self: *const Self, place: usize) Spot {
            assert(place < self.root.count);
            var rest = place;
            var node = self.root.node;
            for (0..self.height) |_| {
                node = node.branch.children[indexOfPlace(node.branch, &rest)].node;
            }
            return .{ .leaf = node.leaf, .index = rest };
        }

        /// The child that has the entry at `place`, which becomes the place among those of the
        /// child.
        fn indexOfPlace(branch: *Branch, place: *usize) usize {
            for (branch.all(), 0..) |*child, index| {
                if (place.* < child.count) return index;
                place.* -= child.count;
            }
            unreachable; // proof: the counts of the children add up to more than the place
        }

        /// The number of entries that are below `limit`. All of them come before the others.
        pub fn countBelow(
            self: *const Self,
            limit: anytype,
            comptime isBelow: fn (@TypeOf(limit), Entry) bool,
        ) usize {
            var place: usize = 0;
            var node = self.root.node;
            for (0..self.height) |_| {
                const children = node.branch.all();
                const index = lastBelow(children, limit, isBelow);
                for (children[0..index]) |*child| place += child.count;
                node = children[index].node;
            }
            return place + std.sort.partitionPoint(Entry, node.leaf.all(), limit, isBelow);
        }

        /// The last child that begins below `limit`, or the first one if none does.
        fn lastBelow(
            children: []const Child,
            limit: anytype,
            comptime isBelow: fn (@TypeOf(limit), Entry) bool,
        ) usize {
            const Beginning = struct {
                fn isChildBelow(wanted: @TypeOf(limit), child: Child) bool {
                    return isBelow(wanted, child.first);
                }
            };
            const beginning = Beginning.isChildBelow;
            return std.sort.partitionPoint(Child, children, limit, beginning) -| 1;
        }

        fn isBeforeEntry(entry: Entry, candidate: Entry) bool {
            return Entry.isBefore({}, candidate, entry);
        }

        /// Put an entry into its place. No other one is equal to it.
        pub fn insert(self: *Self, gpa: Allocator, entry: Entry) !void {
            // What is full is split on the way down, so there is room for another node above
            const is_last = isBeforeEntry(entry, self.at(self.root.count - 1));
            if (self.isFull(&self.root, self.height)) try self.growRoot(gpa);
            var path: [height_max]*Child = undefined;
            var child = &self.root;
            for (0..self.height) |depth| {
                path[depth] = child;
                const branch = child.node.branch;
                const height = self.height - depth - 1;
                var index = lastBelow(branch.all(), entry, isBeforeEntry);
                if (self.isFull(&branch.children[index], height)) {
                    try split(gpa, branch, index, height, is_last);
                    index = lastBelow(branch.all(), entry, isBeforeEntry);
                }
                child = &branch.children[index];
            }
            const leaf = child.node.leaf;
            const index = std.sort.partitionPoint(Entry, leaf.all(), entry, isBeforeEntry);
            leaf.len += 1;
            const entries = leaf.all();
            @memmove(entries[index + 1 ..], entries[index .. entries.len - 1]);
            entries[index] = entry;
            path[self.height] = child;
            for (path[0 .. self.height + 1]) |above| {
                above.count += 1;
                if (Entry.isBefore({}, entry, above.first)) above.first = entry;
            }
        }

        fn isFull(_: *const Self, child: *const Child, height: usize) bool {
            if (height == 0) return child.node.leaf.len == leaf_len_max;
            return child.node.branch.len == branch_len_max;
        }

        fn growRoot(self: *Self, gpa: Allocator) !void {
            assert(self.height + 1 < height_max);
            const branch = try gpa.create(Branch);
            branch.len = 1;
            branch.children[0] = self.root;
            self.root.node = .{ .branch = branch };
            self.height += 1;
        }

        /// Move the end of a full child into a new one after it. That is a half, or only a bit if
        /// the next entry is the last of all, as another one after it may follow.
        fn split(
            gpa: Allocator,
            branch: *Branch,
            index: usize,
            height: usize,
            is_last: bool,
        ) !void {
            const child = &branch.children[index];
            var new: Child = undefined;
            if (height == 0) {
                const old = child.node.leaf;
                const leaf = try gpa.create(Leaf);
                const start = if (is_last) old.len - 1 else old.len / 2;
                const moved = old.all()[start..];
                leaf.* = .{
                    .len = moved.len,
                    .previous = old,
                    .next = old.next,
                    .entries = undefined,
                };
                @memcpy(leaf.all(), moved);
                if (old.next) |next| next.previous = leaf;
                old.next = leaf;
                old.len = start;
                new = .{ .node = .{ .leaf = leaf }, .count = moved.len, .first = moved[0] };
            } else {
                const old = child.node.branch;
                const added = try gpa.create(Branch);
                const start = if (is_last) old.len - 1 else old.len / 2;
                const moved = old.all()[start..];
                added.len = moved.len;
                @memcpy(added.all(), moved);
                old.len = start;
                new = .{ .node = .{ .branch = added }, .count = 0, .first = moved[0].first };
                for (moved) |*grandchild| new.count += grandchild.count;
            }
            child.count -= new.count;
            branch.insert(index + 1, new);
        }

        /// Give an entry another score if it stays where it is. Else nothing changes, and this
        /// returns false.
        pub fn changeScore(self: *Self, entry: Entry, score: f64) bool {
            var node = self.root.node;
            for (0..self.height) |_| {
                const children = node.branch.all();
                // Its own beginning is not below it
                const index = std.sort.partitionPoint(Child, children, entry, isNotAfter) -| 1;
                node = children[index].node;
            }
            const entries = node.leaf.all();
            const index = std.sort.partitionPoint(Entry, entries, entry, isBeforeEntry);
            assert(entries[index].member.ptr == entry.member.ptr);
            // The branches know the first one, and what follows the last one is in another leaf
            if (index == 0 or index + 1 == entries.len) return false;
            const changed: Entry = .{ .score = score, .member = entry.member };
            if (!Entry.isBefore({}, entries[index - 1], changed)) return false;
            if (!Entry.isBefore({}, changed, entries[index + 1])) return false;
            entries[index] = changed;
            return true;
        }

        fn isNotAfter(entry: Entry, child: Child) bool {
            return !Entry.isBefore({}, entry, child.first);
        }

        /// Remove the entries from one place to another, without that one. Some have to stay.
        pub fn remove(self: *Self, gpa: Allocator, start: usize, end: usize) void {
            assert(end <= self.root.count);
            assert(end - start < self.root.count);
            var left = end - start;
            while (left > 0) left -= self.removeInLeaf(gpa, start, left);
        }

        /// Remove at most `len_max` entries that are in the same leaf. Returns how many.
        fn removeInLeaf(self: *Self, gpa: Allocator, place: usize, len_max: usize) usize {
            var path: [height_max]struct { *Branch, usize } = undefined;
            var rest = place;
            var node = self.root.node;
            for (path[0..self.height]) |*step| {
                const index = indexOfPlace(node.branch, &rest);
                step.* = .{ node.branch, index };
                node = node.branch.children[index].node;
            }
            const leaf = node.leaf;
            const len = @min(len_max, leaf.len - rest);
            const entries = leaf.all();
            @memmove(entries[rest .. entries.len - len], entries[rest + len ..]);
            leaf.len -= len;
            for (0..self.height) |height| {
                const branch, const index = path[self.height - height - 1];
                const child = &branch.children[index];
                child.count -= len;
                if (child.count == 0) {
                    destroy(gpa, child.node, height);
                    branch.remove(index);
                    continue;
                }
                child.first = firstOf(child.node, height);
                mergeIfSmall(gpa, branch, index, height);
            }
            self.root.count -= len;
            while (self.height > 0 and self.root.node.branch.len == 1) {
                const branch = self.root.node.branch;
                self.root = branch.children[0];
                self.height -= 1;
                gpa.destroy(branch);
            }
            self.root.first = firstOf(self.root.node, self.height);
            return len;
        }

        fn firstOf(node: Node, height: usize) Entry {
            return if (height == 0) node.leaf.entries[0] else node.branch.children[0].first;
        }

        /// Free a node without its children, and take it out of the row of leaves.
        fn destroy(gpa: Allocator, node: Node, height: usize) void {
            if (height > 0) return gpa.destroy(node.branch);
            const leaf = node.leaf;
            if (leaf.previous) |previous| previous.next = leaf.next;
            if (leaf.next) |next| next.previous = leaf.previous;
            gpa.destroy(leaf);
        }

        fn mergeIfSmall(gpa: Allocator, branch: *Branch, index: usize, height: usize) void {
            const len_max: usize = if (height == 0) leaf_len_max else branch_len_max;
            const len = lenOf(branch.children[index].node, height);
            if (len >= len_max / 4) return;
            for ([_]usize{ index, index -% 1 }) |left_index| {
                if (left_index >= branch.len - 1) continue; // There is no left or no right one
                const left = &branch.children[left_index];
                const right = branch.children[left_index + 1];
                const sum = lenOf(left.node, height) + lenOf(right.node, height);
                if (sum > len_max / 4 * 3) continue;
                if (height == 0) {
                    const into = left.node.leaf;
                    const moved = right.node.leaf.all();
                    @memcpy(into.entries[into.len..][0..moved.len], moved);
                    into.len = sum;
                } else {
                    const into = left.node.branch;
                    const moved = right.node.branch.all();
                    @memcpy(into.children[into.len..][0..moved.len], moved);
                    into.len = sum;
                }
                left.count += right.count;
                destroy(gpa, right.node, height);
                return branch.remove(left_index + 1);
            }
        }

        fn lenOf(node: Node, height: usize) usize {
            return if (height == 0) node.leaf.len else node.branch.len;
        }

        /// The entries from a place on, a leaf at a time, or those before it from there back.
        /// Nothing may change meanwhile.
        pub const Parts = struct {
            leaf: ?*Leaf,
            /// The entry in it with which the next part begins, or before which it ends.
            index: usize,

            pub fn next(self: *Parts) ?[]const Entry {
                const leaf = self.leaf orelse return null;
                defer {
                    self.leaf = leaf.next;
                    self.index = 0;
                }
                return leaf.all()[self.index..];
            }

            pub fn previous(self: *Parts) ?[]const Entry {
                const leaf = self.leaf orelse return null;
                defer {
                    self.leaf = leaf.previous;
                    self.index = if (leaf.previous) |before| before.len else 0;
                }
                return leaf.all()[0..self.index];
            }
        };

        /// To go on with `next`.
        pub fn partsFrom(self: *const Self, place: usize) Parts {
            if (place == self.root.count) return .{ .leaf = null, .index = 0 };
            const spot = self.spotOf(place);
            return .{ .leaf = spot.leaf, .index = spot.index };
        }

        /// To go on with `previous`.
        pub fn partsBefore(self: *const Self, place: usize) Parts {
            if (place == 0) return .{ .leaf = null, .index = 0 };
            const spot = self.spotOf(place - 1);
            return .{ .leaf = spot.leaf, .index = spot.index + 1 };
        }

        /// Whether all is as it is described above. For tests.
        fn check(self: *const Self) !void {
            var previous: ?*Leaf = null;
            const len = try checkNode(&self.root, self.height, &previous);
            try testing.expectEqual(self.root.count, len);
            try testing.expectEqual(null, previous.?.next);
            if (self.height > 0) try testing.expect(self.root.node.branch.len > 1);
        }

        fn checkNode(child: *const Child, height: usize, previous: *?*Leaf) !usize {
            const first = firstOf(child.node, height);
            try testing.expectEqual(first.score, child.first.score);
            try testing.expectEqual(first.member.ptr, child.first.member.ptr);
            const len = lenOf(child.node, height);
            try testing.expect(len > 0);
            if (height == 0) {
                const leaf = child.node.leaf;
                try testing.expectEqual(previous.*, leaf.previous);
                if (previous.*) |before| try testing.expectEqual(leaf, before.next);
                previous.* = leaf;
                try testing.expectEqual(len, child.count);
                return len;
            }
            var sum: usize = 0;
            const children = child.node.branch.all();
            const len_max: usize = if (height == 1) leaf_len_max else branch_len_max;
            for (children, 0..) |*grandchild, index| {
                sum += try checkNode(grandchild, height - 1, previous);
                if (index == 0) continue;
                const before = lenOf(children[index - 1].node, height - 1);
                const here = lenOf(grandchild.node, height - 1);
                // A split at the end leaves a small one there
                const is_end = index + 1 == children.len;
                try testing.expect(is_end or @min(before, here) >= len_max / 4 or
                    before + here > len_max / 4 * 3);
            }
            try testing.expectEqual(child.count, sum);
            return sum;
        }
    };
}

/// Compares a tree with a list of the same entries.
fn expectEntries(tree: anytype, expected: []const Entry) !void {
    try tree.check();
    try testing.expectEqual(expected.len, tree.count());
    var parts = tree.partsFrom(0);
    var place: usize = 0;
    while (parts.next()) |part| for (part) |entry| {
        try testing.expectEqual(expected[place], entry);
        place += 1;
    };
    try testing.expectEqual(expected.len, place);
    parts = tree.partsBefore(expected.len);
    while (parts.previous()) |part| {
        place -= part.len;
        for (part, expected[place..][0..part.len]) |entry, wanted| {
            try testing.expectEqual(wanted, entry);
        }
    }
    try testing.expectEqual(0, place);
}

fn isScoreBelow(score: f64, entry: Entry) bool {
    return entry.score < score;
}

fn numbered(number: usize) Entry {
    // The members only have to differ from each other
    const names = comptime names: {
        @setEvalBranchQuota(100_000);
        var all: [1000][3]u8 = undefined;
        for (&all, 0..) |*name, i| name.* = .{ '0' + i / 100, '0' + i / 10 % 10, '0' + i % 10 };
        break :names all;
    };
    return .{ .score = @floatFromInt(number / 3), .member = &names[number] };
}

test "it is what a list says, whatever comes and goes" {
    const gpa = testing.allocator;
    for (0..8) |seed| {
        var prng: std.Random.DefaultPrng = .init(seed);
        const random = prng.random();
        var expected: std.ArrayList(Entry) = .empty;
        defer expected.deinit(gpa);
        try expected.append(gpa, numbered(500));
        var tree: TreeOf(4, 4) = try .fromSorted(gpa, expected.items);
        defer tree.deinit(gpa);
        for (0..1500) |round| {
            // It grows and shrinks in turn
            const chance: usize = if (round / 300 % 2 == 0) 7 else 3;
            const grows = random.uintLessThan(usize, 10) < chance;
            const entry = numbered(random.uintLessThan(usize, 1000));
            const items = expected.items;
            const place = std.sort.partitionPoint(Entry, items, entry, struct {
                fn isBelow(wanted: Entry, candidate: Entry) bool {
                    return Entry.isBefore({}, candidate, wanted);
                }
            }.isBelow);
            const is_there = place < items.len and items[place].member.ptr == entry.member.ptr;
            if (grows and !is_there) {
                try tree.insert(gpa, entry);
                try expected.insert(gpa, place, entry);
            } else if (!grows and items.len > 1) {
                const start = @min(place, items.len - 1);
                const len = @min(random.intRangeAtMost(usize, 1, 6), items.len - @max(start, 1));
                tree.remove(gpa, start, start + len);
                expected.replaceRangeAssumeCapacity(start, len, &.{});
            }
            const score: f64 = @floatFromInt(random.uintLessThan(usize, 340));
            const below = std.sort.partitionPoint(Entry, expected.items, score, isScoreBelow);
            try testing.expectEqual(below, tree.countBelow(score, isScoreBelow));
            const some = random.uintLessThan(usize, expected.items.len);
            try testing.expectEqual(expected.items[some], tree.at(some));
            if (round % 20 == 0) try expectEntries(&tree, expected.items);
        }
        try expectEntries(&tree, expected.items);
    }
}

test "a score changes in place if the entry stays there" {
    const gpa = testing.allocator;
    var entries: [40]Entry = undefined;
    for (&entries, 0..) |*entry, i| entry.* = numbered(i * 3);
    var tree: TreeOf(4, 4) = try .fromSorted(gpa, &entries);
    defer tree.deinit(gpa);
    var changed_count: usize = 0;
    for (&entries) |*entry| {
        if (!tree.changeScore(entry.*, entry.score + 0.5)) continue;
        entry.score += 0.5;
        changed_count += 1;
        try testing.expect(!tree.changeScore(entry.*, entry.score + 1));
        try testing.expect(!tree.changeScore(entry.*, entry.score - 2));
    }
    // One of the three in each leaf, and another one in the last
    try testing.expectEqual(14, changed_count);
    try expectEntries(&tree, &entries);
}

test "entries in order fill the leaves" {
    const gpa = testing.allocator;
    var entries: [400]Entry = undefined;
    for (&entries, 0..) |*entry, i| entry.* = numbered(i);
    var tree: TreeOf(8, 8) = try .fromSorted(gpa, &entries);
    defer tree.deinit(gpa);
    try expectEntries(&tree, &entries);
    var leaf_count: usize = 0;
    var parts = tree.partsFrom(0);
    while (parts.next()) |_| leaf_count += 1;
    try testing.expect(leaf_count <= entries.len / 7 + 1);
}

test "when there is no memory for a node, nothing has changed" {
    var entries: [200]Entry = undefined;
    for (&entries, 0..) |*entry, i| entry.* = numbered(i * 2);
    for (0..60) |fail_index| {
        var failing: testing.FailingAllocator = .init(testing.allocator, .{});
        const gpa = failing.allocator();
        var tree: TreeOf(4, 4) = try .fromSorted(gpa, &entries);
        defer tree.deinit(gpa);
        failing.fail_index = failing.alloc_index;
        const entry = numbered(fail_index * 6 + 1);
        tree.insert(gpa, entry) catch |err| {
            try testing.expectEqual(error.OutOfMemory, err);
            try expectEntries(&tree, &entries);
        };
    }
}
