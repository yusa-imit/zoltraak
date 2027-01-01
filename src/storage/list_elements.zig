//! The elements of a list, which are texts in the order that the commands gave them.
//!
//! They are in blocks of some kilobytes, one after another. A list that fits into one block is
//! nothing but that. So it takes the same time to add or remove an element at either end, however
//! long the list is. To get to one in the middle, one goes along the blocks from the nearer end.
//!
//! Allocation: the allocator is the same in all calls. Elements are copied into it.

const std = @import("std");
const assert = std.debug.assert;
const PackedEntries = @import("packed_entries.zig").PackedEntries;

const Allocator = std.mem.Allocator;

pub const End = enum { head, tail };

const Few = PackedEntries(1, .unnamed);

pub const ListElements = union(enum) {
    few: Few,
    many: *Many,

    pub const empty: ListElements = .{ .few = .empty };

    pub fn deinit(self: *ListElements, gpa: Allocator) void {
        switch (self.*) {
            .few => |*few| few.deinit(gpa),
            .many => |many| many.destroy(gpa),
        }
        self.* = undefined;
    }

    pub fn clone(self: *const ListElements, gpa: Allocator) Allocator.Error!ListElements {
        return switch (self.*) {
            .few => |*few| .{ .few = try few.clone(gpa) },
            .many => |many| .{ .many = try many.clone(gpa) },
        };
    }

    pub fn count(self: *const ListElements) usize {
        return switch (self.*) {
            .few => |*few| few.count(),
            .many => |many| many.count,
        };
    }

    /// The element at a place between 0 and the count. It is good until the list changes.
    pub fn at(self: *const ListElements, index: usize) []const u8 {
        switch (self.*) {
            .few => |*few| return few.at(index, 0),
            .many => |many| {
                const spot = many.find(index);
                return many.chunks.at(spot.chunk).at(spot.offset);
            },
        }
    }

    /// The length of the longest element, and of all of them together.
    pub fn sizes(self: *const ListElements) struct { longest: usize, total: usize } {
        var longest: usize = 0;
        var total: usize = 0;
        var it = self.iterator(.head, 0);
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

    /// From an end to the other one, without the first `skipped` elements. The list must not
    /// change meanwhile.
    pub fn iterator(self: *const ListElements, from: End, skipped: usize) Iterator {
        const len = self.count();
        var it: Iterator = .{ .list = self, .from = from, .left = len - @min(skipped, len) };
        if (it.left == 0) return it;
        const first = if (from == .head) skipped else len - 1 - skipped;
        const spot: Spot = switch (self.*) {
            .few => .{ .chunk = 0, .offset = first },
            .many => |many| many.find(first),
        };
        it.chunk = spot.chunk;
        it.offset = spot.offset;
        return it;
    }

    pub const Iterator = struct {
        list: *const ListElements,
        from: End,
        /// How many elements are still to come.
        left: usize,
        /// Where the next one is.
        chunk: usize = 0,
        offset: usize = 0,

        pub fn next(self: *Iterator) ?[]const u8 {
            if (self.left == 0) return null;
            self.left -= 1;
            const chunk = self.list.chunkAt(self.chunk);
            const element = chunk.at(self.offset);
            if (self.left == 0) return element;
            switch (self.from) {
                .head => {
                    self.offset += 1;
                    if (self.offset < chunk.count) return element;
                    self.chunk += 1;
                    self.offset = 0;
                },
                .tail => {
                    if (self.offset == 0) {
                        self.chunk -= 1;
                        self.offset = self.list.chunkAt(self.chunk).count;
                    }
                    self.offset -= 1;
                },
            }
            return element;
        }
    };

    fn chunkAt(self: *const ListElements, index: usize) Chunk {
        return switch (self.*) {
            .few => |few| .ofFew(few),
            .many => |many| many.chunks.at(index),
        };
    }

    /// The element may not be one of this list, here and in what follows.
    pub fn push(
        self: *ListElements,
        gpa: Allocator,
        end: End,
        element: []const u8,
    ) Allocator.Error!void {
        try self.insert(gpa, if (end == .head) 0 else self.count(), element);
    }

    /// Put an element in front of the one at `index`, or at the end if that is the count.
    pub fn insert(
        self: *ListElements,
        gpa: Allocator,
        index: usize,
        element: []const u8,
    ) Allocator.Error!void {
        assert(index <= self.count());
        if (self.* == .few) {
            if (self.few.hasRoomFor(.{element})) return self.few.insert(gpa, index, .{element});
            const many: *Many = try .create(gpa, &self.few);
            self.* = .{ .many = many };
        }
        try self.many.insert(gpa, index, element);
    }

    pub fn replace(
        self: *ListElements,
        gpa: Allocator,
        index: usize,
        element: []const u8,
    ) Allocator.Error!void {
        const spot: Spot = switch (self.*) {
            .few => .{ .chunk = 0, .offset = index },
            .many => |many| many.find(index),
        };
        const short: ?*Few = switch (self.*) {
            .few => |*few| few,
            .many => |many| switch (many.chunks.atPtr(spot.chunk).elements) {
                .short => |*few| few,
                .long => null,
            },
        };
        if (short) |entries| if (entries.canReplace(spot.offset, 0, element)) {
            return entries.replace(gpa, spot.offset, 0, element);
        };
        try self.insert(gpa, index, element);
        self.many.remove(gpa, self.many.find(index + 1));
        self.leaveChunks(gpa);
    }

    /// Remove so many elements at an end.
    pub fn drop(self: *ListElements, gpa: Allocator, end: End, dropped: usize) void {
        const len = self.count();
        switch (self.*) {
            .few => |*few| few.remove(gpa, if (end == .head) 0 else len - dropped, dropped),
            .many => |many| many.drop(gpa, end, dropped),
        }
        self.leaveChunks(gpa);
    }

    /// Keep the elements from `start` to before `end` and remove the others.
    pub fn trim(self: *ListElements, gpa: Allocator, start: usize, end: usize) void {
        assert(start <= end);
        self.drop(gpa, .tail, self.count() - end);
        self.drop(gpa, .head, start);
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
        const removed = switch (self.*) {
            .few => |*few| removeEqualFew(few, gpa, element, from, count_max),
            .many => |many| many.removeEqual(gpa, element, from, count_max),
        };
        self.leaveChunks(gpa);
        return removed;
    }

    /// Go back to one block if there are no more.
    fn leaveChunks(self: *ListElements, gpa: Allocator) void {
        if (self.* == .few) return;
        const few = self.many.onlyFew() orelse return;
        self.many.chunks.deinit(gpa);
        gpa.destroy(self.many);
        self.* = .{ .few = few };
    }
};

fn removeEqualFew(
    few: *Few,
    gpa: Allocator,
    element: []const u8,
    from: End,
    count_max: usize,
) usize {
    var removed: usize = 0;
    var left = few.count();
    while (left > 0 and removed < count_max) {
        left -= 1;
        const offset = if (from == .tail) left else few.count() - 1 - left;
        if (!std.mem.eql(u8, few.at(offset, 0), element)) continue;
        few.remove(gpa, offset, 1);
        removed += 1;
    }
    return removed;
}

/// Some elements that follow each other.
const Chunk = struct {
    /// To know it without a look into the block makes the way along many chunks a short one.
    count: usize,
    elements: union(enum) {
        short: Few,
        /// A single one that is too long for a block with others.
        long: []const u8,
    },

    fn ofFew(few: Few) Chunk {
        return .{ .count = few.count(), .elements = .{ .short = few } };
    }

    fn of(gpa: Allocator, element: []const u8) Allocator.Error!Chunk {
        var few: Few = .empty;
        if (!few.hasRoomFor(.{element})) {
            return .{ .count = 1, .elements = .{ .long = try gpa.dupe(u8, element) } };
        }
        try few.insert(gpa, 0, .{element});
        return .ofFew(few);
    }

    fn deinit(self: *Chunk, gpa: Allocator) void {
        switch (self.elements) {
            .short => |*few| few.deinit(gpa),
            .long => |element| gpa.free(element),
        }
        self.* = undefined;
    }

    fn clone(self: *const Chunk, gpa: Allocator) Allocator.Error!Chunk {
        return .{ .count = self.count, .elements = switch (self.elements) {
            .short => |*few| .{ .short = try few.clone(gpa) },
            .long => |element| .{ .long = try gpa.dupe(u8, element) },
        } };
    }

    fn at(self: *const Chunk, offset: usize) []const u8 {
        return switch (self.elements) {
            .short => |*few| few.at(offset, 0),
            .long => |element| element,
        };
    }

    fn hasRoomFor(self: *const Chunk, element: []const u8) bool {
        return self.elements == .short and self.elements.short.hasRoomFor(.{element});
    }

    fn insert(self: *Chunk, gpa: Allocator, offset: usize, element: []const u8) !void {
        try self.elements.short.insert(gpa, offset, .{element});
        self.count += 1;
    }

    /// All of them can go only in a chunk with a short one.
    fn remove(self: *Chunk, gpa: Allocator, offset: usize, removed: usize) void {
        self.elements.short.remove(gpa, offset, removed);
        self.count -= removed;
    }
};

/// Where an element is.
const Spot = struct { chunk: usize, offset: usize };

const Many = struct {
    /// None of them is empty.
    chunks: std.Deque(Chunk) = .empty,
    /// Of the elements.
    count: usize = 0,

    /// Takes what is in `few` and leaves it undefined.
    fn create(gpa: Allocator, few: *Few) Allocator.Error!*Many {
        const many = try gpa.create(Many);
        errdefer gpa.destroy(many);
        many.* = .{};
        if (few.count() > 0) {
            try many.chunks.pushBack(gpa, .ofFew(few.*));
            many.count = few.count();
        }
        few.* = undefined;
        return many;
    }

    fn destroy(self: *Many, gpa: Allocator) void {
        for (0..self.chunks.len) |index| self.chunks.atPtr(index).deinit(gpa);
        self.chunks.deinit(gpa);
        gpa.destroy(self);
    }

    fn clone(self: *const Many, gpa: Allocator) Allocator.Error!*Many {
        var none: Few = .empty;
        const copy: *Many = try .create(gpa, &none);
        errdefer copy.destroy(gpa);
        try copy.chunks.ensureTotalCapacity(gpa, self.chunks.len);
        for (0..self.chunks.len) |index| {
            copy.chunks.pushBackAssumeCapacity(try self.chunks.at(index).clone(gpa));
        }
        copy.count = self.count;
        return copy;
    }

    /// All elements, if they are in one block.
    fn onlyFew(self: *const Many) ?Few {
        if (self.chunks.len > 1) return null;
        if (self.chunks.len == 0) return .empty;
        const elements = self.chunks.at(0).elements;
        return if (elements == .short) elements.short else null;
    }

    fn find(self: *const Many, index: usize) Spot {
        assert(index < self.count);
        if (index < self.count / 2) {
            var chunk: usize = 0;
            var offset = index;
            while (true) : (chunk += 1) {
                const len = self.chunks.at(chunk).count;
                if (offset < len) return .{ .chunk = chunk, .offset = offset };
                offset -= len;
            }
        }
        var chunk = self.chunks.len;
        var start = self.count;
        while (start > index) {
            chunk -= 1;
            start -= self.chunks.at(chunk).count;
        }
        return .{ .chunk = chunk, .offset = index - start };
    }

    fn insert(
        self: *Many,
        gpa: Allocator,
        index: usize,
        element: []const u8,
    ) Allocator.Error!void {
        // If there is a chunk before this place and one after it, either will do
        var spot: Spot = if (index < self.count)
            self.find(index)
        else
            .{ .chunk = self.chunks.len, .offset = 0 };
        if (spot.offset > 0 and !self.chunks.at(spot.chunk).hasRoomFor(element)) {
            try self.split(gpa, spot);
            spot = .{ .chunk = spot.chunk + 1, .offset = 0 };
        }
        if (spot.chunk < self.chunks.len and self.chunks.at(spot.chunk).hasRoomFor(element)) {
            try self.chunks.atPtr(spot.chunk).insert(gpa, spot.offset, element);
        } else if (spot.chunk > 0 and self.chunks.at(spot.chunk - 1).hasRoomFor(element)) {
            const chunk = self.chunks.atPtr(spot.chunk - 1);
            try chunk.insert(gpa, chunk.count, element);
        } else {
            var chunk: Chunk = try .of(gpa, element);
            errdefer chunk.deinit(gpa);
            try self.insertChunk(gpa, spot.chunk, chunk);
        }
        self.count += 1;
    }

    /// Put the elements of a chunk from a place on into another one behind it.
    fn split(self: *Many, gpa: Allocator, spot: Spot) Allocator.Error!void {
        var second = try self.chunks.at(spot.chunk).clone(gpa);
        errdefer second.deinit(gpa);
        second.remove(gpa, 0, spot.offset);
        try self.insertChunk(gpa, spot.chunk + 1, second);
        const first = self.chunks.atPtr(spot.chunk);
        first.remove(gpa, spot.offset, first.count - spot.offset);
    }

    fn insertChunk(self: *Many, gpa: Allocator, index: usize, chunk: Chunk) Allocator.Error!void {
        if (index < self.chunks.len / 2) {
            try self.chunks.pushFront(gpa, chunk);
            for (0..index) |moved| self.chunks.atPtr(moved).* = self.chunks.at(moved + 1);
        } else {
            try self.chunks.pushBack(gpa, chunk);
            var moved = self.chunks.len - 1;
            while (moved > index) : (moved -= 1) {
                self.chunks.atPtr(moved).* = self.chunks.at(moved - 1);
            }
        }
        self.chunks.atPtr(index).* = chunk;
    }

    /// Free a chunk, and close the gap.
    fn removeChunk(self: *Many, gpa: Allocator, index: usize) void {
        self.chunks.atPtr(index).deinit(gpa);
        if (index < self.chunks.len / 2) {
            var moved = index;
            while (moved > 0) : (moved -= 1) {
                self.chunks.atPtr(moved).* = self.chunks.at(moved - 1);
            }
            _ = self.chunks.popFront();
        } else {
            for (index..self.chunks.len - 1) |moved| {
                self.chunks.atPtr(moved).* = self.chunks.at(moved + 1);
            }
            _ = self.chunks.popBack();
        }
    }

    fn remove(self: *Many, gpa: Allocator, spot: Spot) void {
        const chunk = self.chunks.atPtr(spot.chunk);
        if (chunk.count == 1) self.removeChunk(gpa, spot.chunk) else {
            chunk.remove(gpa, spot.offset, 1);
        }
        self.count -= 1;
    }

    fn drop(self: *Many, gpa: Allocator, end: End, dropped: usize) void {
        assert(dropped <= self.count);
        self.count -= dropped;
        var left = dropped;
        while (left > 0) {
            const index = if (end == .head) 0 else self.chunks.len - 1;
            const chunk = self.chunks.atPtr(index);
            const len = chunk.count;
            if (len > left) {
                return chunk.remove(gpa, if (end == .head) 0 else len - left, left);
            }
            self.removeChunk(gpa, index);
            left -= len;
        }
    }

    fn removeEqual(
        self: *Many,
        gpa: Allocator,
        element: []const u8,
        from: End,
        count_max: usize,
    ) usize {
        var removed: usize = 0;
        var left = self.chunks.len;
        while (left > 0 and removed < count_max) {
            left -= 1;
            const index = if (from == .tail) left else self.chunks.len - 1 - left;
            const chunk = self.chunks.atPtr(index);
            switch (chunk.elements) {
                .long => |long| if (std.mem.eql(u8, long, element)) {
                    self.removeChunk(gpa, index);
                    removed += 1;
                },
                .short => |*few| {
                    removed += removeEqualFew(few, gpa, element, from, count_max - removed);
                    chunk.count = few.count();
                    if (chunk.count == 0) self.removeChunk(gpa, index);
                },
            }
        }
        self.count -= removed;
        return removed;
    }
};

const testing = std.testing;

fn expectElements(expected: []const []const u8, list: *const ListElements) !void {
    try testing.expectEqual(expected.len, list.count());
    var it = list.iterator(.head, 0);
    for (expected) |element| try testing.expectEqualStrings(element, it.next().?);
    try testing.expectEqual(null, it.next());
    const skipped = expected.len / 3;
    it = list.iterator(.tail, skipped);
    for (skipped..expected.len) |index| {
        try testing.expectEqualStrings(expected[expected.len - 1 - index], it.next().?);
    }
    try testing.expectEqual(null, it.next());
    it = list.iterator(.head, expected.len);
    try testing.expectEqual(null, it.next());
}

test "a list of any length changes as an array does" {
    const gpa = testing.allocator;
    var arena_state: std.heap.ArenaAllocator = .init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var prng: std.Random.DefaultPrng = .init(11);
    const random = prng.random();
    for ([_]usize{ 10, 200, 3000 }) |len_max| {
        var list: ListElements = .empty;
        defer list.deinit(gpa);
        var expected: std.ArrayList([]const u8) = .empty;
        var has_been_many = false;
        for (0..4000) |step| {
            const len = expected.items.len;
            // It gets long and short in turn
            const is_growing = step / 1000 % 2 == 0;
            const element = try randomElement(arena, random, len_max);
            const index = random.uintAtMost(usize, len);
            if (random.uintLessThan(u8, 10) < @as(u8, if (is_growing) 8 else 4)) {
                switch (random.uintLessThan(u8, 3)) {
                    0 => {
                        try list.push(gpa, .head, element);
                        try expected.insert(arena, 0, element);
                    },
                    1 => {
                        try list.push(gpa, .tail, element);
                        try expected.append(arena, element);
                    },
                    else => {
                        try list.insert(gpa, index, element);
                        try expected.insert(arena, index, element);
                    },
                }
            } else if (index < len) switch (random.uintLessThan(u8, 8)) {
                0 => {
                    const end: End = if (random.boolean()) .head else .tail;
                    const removed_max = random.uintAtMost(usize, 20);
                    const wanted = try arena.dupe(u8, expected.items[index]);
                    const removed = removeEqualSlowly(&expected, wanted, end, removed_max);
                    const result = list.removeEqual(gpa, wanted, end, removed_max);
                    try testing.expectEqual(removed, result);
                },
                1, 2 => {
                    try list.replace(gpa, index, element);
                    expected.items[index] = element;
                },
                3 => {
                    const start = @min(index, random.uintAtMost(usize, 5));
                    const end = @max(start, len - random.uintAtMost(usize, @min(5, len)));
                    list.trim(gpa, start, end);
                    expected.shrinkRetainingCapacity(end);
                    expected.replaceRangeAssumeCapacity(0, start, &.{});
                },
                else => {
                    const dropped = @min(random.uintAtMost(usize, 3), len);
                    const is_head = random.boolean();
                    list.drop(gpa, if (is_head) .head else .tail, dropped);
                    const start = if (is_head) 0 else len - dropped;
                    expected.replaceRangeAssumeCapacity(start, dropped, &.{});
                },
            };
            if (list == .many) has_been_many = true;
            if (step % 50 == 0) try expectElements(expected.items, &list);
            if (expected.items.len > 0) {
                const wanted = random.uintLessThan(usize, expected.items.len);
                try testing.expectEqualStrings(expected.items[wanted], list.at(wanted));
            }
        }
        try testing.expect(has_been_many);
        var copy = try list.clone(gpa);
        defer copy.deinit(gpa);
        list.drop(gpa, .tail, list.count());
        try testing.expect(list == .few);
        try expectElements(&.{}, &list);
        try expectElements(expected.items, &copy);
    }
}

/// Some of them are equal, and some are too long for a block.
fn randomElement(arena: Allocator, random: std.Random, len_max: usize) ![]const u8 {
    if (random.boolean()) return if (random.boolean()) "a" else "b";
    const is_long = random.uintLessThan(u8, 100) == 0;
    const element = try arena.alloc(u8, if (is_long) 5000 else random.uintAtMost(usize, len_max));
    @memset(element, random.intRangeAtMost(u8, 'a', 'z'));
    return element;
}

fn removeEqualSlowly(
    elements: *std.ArrayList([]const u8),
    element: []const u8,
    from: End,
    count_max: usize,
) usize {
    var removed: usize = 0;
    while (removed < count_max) : (removed += 1) {
        const index = for (0..elements.items.len) |step| {
            const index = if (from == .head) step else elements.items.len - 1 - step;
            if (std.mem.eql(u8, elements.items[index], element)) break index;
        } else break;
        _ = elements.orderedRemove(index);
    }
    return removed;
}

test "a place counts from either end" {
    const gpa = testing.allocator;
    var list: ListElements = .empty;
    defer list.deinit(gpa);
    for ([_][]const u8{ "b", "cc", "d" }) |element| try list.push(gpa, .tail, element);
    try list.push(gpa, .head, "a");
    try testing.expectEqual(2, list.sizes().longest);
    try testing.expectEqual(5, list.sizes().total);
    try testing.expectEqual(3, list.place(-1));
    try testing.expectEqual(0, list.place(-4));
    try testing.expectEqual(null, list.place(-5));
    try testing.expectEqual(null, list.place(4));
    try testing.expectEqual(null, list.place(std.math.minInt(i64)));
}

test "a list without memory for a change stays as it was" {
    const gpa = testing.allocator;
    const text: [1500]u8 = @splat('x');
    var fail_index: usize = 0;
    var changes: usize = 0;
    while (changes < 3) : (fail_index += 1) {
        changes = 0;
        for (0..3) |change| {
            var list: ListElements = .empty;
            defer list.deinit(gpa);
            // One block has room for two of them
            for (0..if (change == 0) 2 else 4) |_| try list.push(gpa, .tail, &text);
            const len = list.count();
            var failing: testing.FailingAllocator =
                .init(gpa, .{ .fail_index = fail_index, .resize_fail_index = 0 });
            const few = failing.allocator();
            const result = switch (change) {
                0 => list.push(few, .head, &text),
                1 => list.insert(few, 1, &text),
                else => list.replace(few, 1, &(text ++ text ++ text)),
            };
            const len_new = if (change == 2) len else len + 1;
            if (result) |_| changes += 1 else |err| switch (err) {
                error.OutOfMemory => {},
            }
            try testing.expectEqual(if (result) |_| len_new else |_| len, list.count());
            var it = list.iterator(.head, 0);
            while (it.next()) |element| try testing.expect(element.len % text.len == 0);
        }
    }
    try testing.expect(fail_index > 2);
}
