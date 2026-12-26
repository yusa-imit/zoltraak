//! Things in the order of their IDs, which are those of entries in a stream.
//!
//! Most of what comes has the highest ID yet, and most of what goes the lowest. Both take the same
//! time however many there are. To find anything takes a binary search.
//!
//! What goes from the middle leaves a gap, so nothing has to move. Once there are more gaps than
//! things, they are closed, which takes each removal the time for a few moves on average. There is
//! never a gap at either end.
//!
//! Allocation: the allocator is the same in all calls. What a thing owns is for the caller to free.

const std = @import("std");
const assert = std.debug.assert;
const StreamId = @import("stream_id.zig").StreamId;

const Allocator = std.mem.Allocator;

/// Below so many places it is not worth to give memory back.
const capacity_kept = 64;

pub const Order = enum { ascending, descending };

pub fn IdMap(comptime T: type) type {
    return struct {
        const Self = @This();

        places: std.Deque(Place) = .empty,
        gaps_count: usize = 0,

        const Place = struct {
            id: StreamId,
            /// Null for a gap.
            item: ?T,
        };

        pub const Entry = struct { id: StreamId, item: *T };

        pub const empty: Self = .{};

        pub fn deinit(self: *Self, gpa: Allocator) void {
            self.places.deinit(gpa);
            self.* = undefined;
        }

        pub fn count(self: *const Self) usize {
            return self.places.len - self.gaps_count;
        }

        pub fn first(self: *const Self) ?Entry {
            return entryOf(self.places.frontPtr() orelse return null);
        }

        pub fn last(self: *const Self) ?Entry {
            return entryOf(self.places.backPtr() orelse return null);
        }

        fn entryOf(place: *Place) Entry {
            return .{ .id = place.id, .item = &place.item.? };
        }

        /// It is good until something is added or removed.
        pub fn get(self: *const Self, id: StreamId) ?*T {
            const index = self.findFrom(id);
            if (index == self.places.len) return null;
            const place = self.places.atPtr(index);
            if (place.id.number() != id.number()) return null;
            return if (place.item) |*item| item else null;
        }

        /// The first place whose ID is `id` or higher, or how many there are.
        fn findFrom(self: *const Self, id: StreamId) usize {
            const front = self.places.frontPtr() orelse return 0;
            if (!front.id.isBefore(id)) return 0;
            if (self.places.backPtr().?.id.isBefore(id)) return self.places.len;
            var low: usize = 0;
            var high = self.places.len;
            while (low < high) {
                const middle = low + (high - low) / 2;
                if (self.places.atPtr(middle).id.isBefore(id)) low = middle + 1 else high = middle;
            }
            return low;
        }

        /// Make room for one more, so that the next `put` cannot fail.
        pub fn ensureUnusedCapacity(self: *Self, gpa: Allocator) Allocator.Error!void {
            try self.places.ensureUnusedCapacity(gpa, 1);
        }

        /// Add something whose ID is not there yet.
        pub fn put(self: *Self, gpa: Allocator, id: StreamId, item: T) Allocator.Error!void {
            const index = self.findFrom(id);
            if (index < self.places.len and self.places.at(index).id.number() == id.number()) {
                const place = self.places.atPtr(index);
                assert(place.item == null);
                place.item = item;
                self.gaps_count -= 1;
                return;
            }
            try self.openPlace(gpa, index);
            self.places.atPtr(index).* = .{ .id = id, .item = item };
        }

        /// Move what is on the shorter side of `index`.
        fn openPlace(self: *Self, gpa: Allocator, index: usize) Allocator.Error!void {
            if (index < self.places.len / 2) {
                try self.places.pushFront(gpa, undefined);
                for (0..index) |moved| {
                    self.places.atPtr(moved).* = self.places.at(moved + 1);
                }
            } else {
                try self.places.pushBack(gpa, undefined);
                var moved = self.places.len - 1;
                while (moved > index) : (moved -= 1) {
                    self.places.atPtr(moved).* = self.places.at(moved - 1);
                }
            }
        }

        /// Take something out. Null if it is not there.
        pub fn remove(self: *Self, gpa: Allocator, id: StreamId) ?T {
            const item = self.get(id) orelse return null;
            const removed = item.*;
            self.places.atPtr(self.findFrom(id)).item = null;
            self.gaps_count += 1;
            while (self.isGap(self.places.frontPtr())) _ = self.places.popFront();
            while (self.isGap(self.places.backPtr())) _ = self.places.popBack();
            if (self.gaps_count > self.count()) self.closeGaps();
            self.shrink(gpa);
            return removed;
        }

        /// If it is a gap, then count it no more, because it goes.
        fn isGap(self: *Self, place: ?*const Place) bool {
            if ((place orelse return false).item != null) return false;
            self.gaps_count -= 1;
            return true;
        }

        fn closeGaps(self: *Self) void {
            var kept: usize = 0;
            for (0..self.places.len) |index| {
                const place = self.places.at(index);
                if (place.item == null) continue;
                self.places.atPtr(kept).* = place;
                kept += 1;
            }
            assert(kept == self.count());
            self.places.len = kept;
            self.gaps_count = 0;
        }

        /// Give memory back when most of it is unused.
        fn shrink(self: *Self, gpa: Allocator) void {
            const capacity = self.places.buffer.len;
            if (capacity <= capacity_kept or self.places.len >= capacity / 4) return;
            // Without memory for a smaller copy, the large one just stays
            var smaller = std.Deque(Place).initCapacity(gpa, capacity / 2) catch return;
            var it = self.places.iterator();
            while (it.next()) |place| smaller.pushBackAssumeCapacity(place);
            self.places.deinit(gpa);
            self.places = smaller;
        }

        /// What has an ID from `start` to `end`. It is good until something is added or removed.
        pub fn range(self: *const Self, start: StreamId, end: StreamId, order: Order) Range {
            const after = end.next();
            return .{
                .map = self,
                .low = self.findFrom(start),
                .high = if (after) |id| self.findFrom(id) else self.places.len,
                .order = order,
            };
        }

        pub fn all(self: *const Self) Range {
            return self.range(.min, .max, .ascending);
        }

        pub const Range = struct {
            map: *const Self,
            low: usize,
            high: usize,
            order: Order,

            pub fn next(self: *Range) ?Entry {
                while (self.low < self.high) {
                    const index = switch (self.order) {
                        .ascending => self.low,
                        .descending => self.high - 1,
                    };
                    switch (self.order) {
                        .ascending => self.low += 1,
                        .descending => self.high -= 1,
                    }
                    const place = self.map.places.atPtr(index);
                    if (place.item != null) return entryOf(place);
                }
                return null;
            }

            /// How many are left, but no more than `limit`.
            pub fn count(self: Range, limit: usize) usize {
                if (self.map.gaps_count == 0) return @min(limit, self.high -| self.low);
                var rest = self;
                var found: usize = 0;
                while (found < limit and rest.next() != null) found += 1;
                return found;
            }
        };
    };
}

const testing = std.testing;

test "it holds the same as a list that is searched from the start" {
    const gpa = testing.allocator;
    var source: std.Random.DefaultPrng = .init(testing.random_seed);
    const random = source.random();
    for (0..20) |_| {
        var map: IdMap(u32) = .empty;
        defer map.deinit(gpa);
        var model: [300]?u32 = @splat(null);
        for (0..2000) |step| {
            // First it grows and later it shrinks, so that it closes gaps and gives memory back
            const place = random.uintLessThan(usize, model.len);
            const id: StreamId = .{ .ms = place / 10, .seq = place % 10 };
            if (random.uintLessThan(usize, 2000) > step) {
                if (model[place] != null) continue;
                model[place] = @intCast(step);
                try map.put(gpa, id, @intCast(step));
            } else {
                try testing.expectEqual(model[place], map.remove(gpa, id));
                model[place] = null;
            }
            try testing.expect(map.gaps_count <= map.count());
        }
        try expectSame(&map, &model, random);
    }
}

fn expectSame(map: *const IdMap(u32), model: []const ?u32, random: std.Random) !void {
    var number_of: usize = 0;
    for (model, 0..) |item, place| {
        const found = map.get(.{ .ms = place / 10, .seq = place % 10 });
        try testing.expectEqual(item, if (found) |value| value.* else null);
        if (item != null) number_of += 1;
    }
    try testing.expectEqual(number_of, map.count());

    const start = random.uintLessThan(usize, model.len);
    const end = random.uintLessThan(usize, model.len);
    for ([_]Order{ .ascending, .descending }) |order| {
        var range = map.range(
            .{ .ms = start / 10, .seq = start % 10 },
            .{ .ms = end / 10, .seq = end % 10 },
            order,
        );
        const count = range.count(model.len);
        var seen: usize = 0;
        for (0..model.len) |step| {
            const place = if (order == .ascending) step else model.len - 1 - step;
            if (place < start or place > end or model[place] == null) continue;
            try testing.expectEqual(model[place].?, range.next().?.item.*);
            seen += 1;
        }
        try testing.expectEqual(null, range.next());
        try testing.expectEqual(seen, count);
    }
}

test "after much has gone, little memory is left" {
    const gpa = testing.allocator;
    var map: IdMap(u32) = .empty;
    defer map.deinit(gpa);
    for (0..10_000) |index| try map.put(gpa, .{ .ms = index, .seq = 0 }, 0);
    for (0..9_990) |index| _ = map.remove(gpa, .{ .ms = index, .seq = 0 });
    try testing.expectEqual(10, map.count());
    try testing.expect(map.places.buffer.len <= 2 * capacity_kept);
    try testing.expectEqual(9_990, map.first().?.id.ms);
}
