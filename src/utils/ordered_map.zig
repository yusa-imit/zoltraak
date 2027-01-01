//! Things that have a name and a place. Each is a block of memory of its own, and this has where
//! they are: a map finds one by its name, and an array has them in their order.
//!
//! Neither moves all that it has when it grows, so that nobody has to wait for long however many
//! there are. The array consists of rows, and only the last one of them grows.
//!
//! Allocation: the allocator is the same in all calls. The things belong to the caller.

const std = @import("std");
const assert = std.debug.assert;
const PartedMap = @import("parted_map.zig").PartedMap;

const Allocator = std.mem.Allocator;

/// `T` has a field `place`, which belongs to this map, and a method `name`.
pub fn OrderedMap(comptime T: type) type {
    return struct {
        const Self = @This();

        by_name: PartedMap(*T, nameOf) = .{},
        /// All are full but the last one that has anything.
        rows: std.ArrayList(std.ArrayList(*T)) = .empty,

        /// What a place in the map takes, with or without a name.
        pub const name_size = PartedMap(*T, nameOf).place_size;

        const row_len = 1024;
        const row_len_min = 8;

        fn nameOf(thing: *T) []const u8 {
            return thing.name();
        }

        /// The things are for the caller to free, before or after that.
        pub fn deinit(self: *Self, gpa: Allocator) void {
            self.by_name.deinit(gpa);
            for (self.rows.items) |*row| row.deinit(gpa);
            self.rows.deinit(gpa);
            self.* = undefined;
        }

        pub fn count(self: *const Self) usize {
            return self.by_name.count();
        }

        pub fn get(self: *Self, name: []const u8) ?*T {
            return self.by_name.get(name);
        }

        pub fn at(self: *const Self, place: usize) *T {
            assert(place < self.count());
            return self.rows.items[place / row_len].items[place % row_len];
        }

        /// Add a thing in the last place. None with this name may be there. After an error nothing
        /// has changed.
        pub fn add(self: *Self, gpa: Allocator, thing: *T) Allocator.Error!void {
            const place = self.count();
            const row = try self.rowFor(gpa, place);
            const room = try self.by_name.makeRoom(gpa, thing.name());
            room.fill(thing);
            thing.place = @intCast(place);
            row.appendAssumeCapacity(thing);
        }

        /// The row that a new place is in, with room for it.
        fn rowFor(self: *Self, gpa: Allocator, place: usize) Allocator.Error!*std.ArrayList(*T) {
            if (place / row_len == self.rows.items.len) {
                try self.rows.ensureUnusedCapacity(gpa, 1);
                const capacity: usize = if (place == 0) row_len_min else row_len;
                self.rows.appendAssumeCapacity(try .initCapacity(gpa, capacity));
            }
            const row = &self.rows.items[place / row_len];
            assert(row.items.len == place % row_len);
            if (row.items.len == row.capacity) {
                try row.ensureTotalCapacityPrecise(gpa, 2 * row.capacity);
            }
            return row;
        }

        /// Put `thing` where `old` is, which has the same name.
        pub fn replace(self: *Self, old: *const T, thing: *T) void {
            thing.place = old.place;
            self.by_name.replace(thing);
            self.rows.items[thing.place / row_len].items[thing.place % row_len] = thing;
        }

        /// Take a thing out. If no more than `moved_max` are behind it, they move by one place, and
        /// otherwise the last one takes its place.
        pub fn remove(self: *Self, gpa: Allocator, thing: *const T, moved_max: usize) void {
            const removed = self.by_name.fetchRemoveAndShrink(gpa, thing.name());
            assert(removed.? == thing);
            const last = self.count();
            if (last - thing.place <= moved_max) {
                for (thing.place..last) |place| self.moveFrom(place + 1, place);
            } else self.moveFrom(last, thing.place);
            _ = self.rows.items[last / row_len].pop();
            // One that is empty may be needed again soon
            const needed = self.count() / row_len + 1;
            if (self.rows.items.len <= needed + 1) return;
            var row = self.rows.pop().?;
            assert(row.items.len == 0);
            row.deinit(gpa);
        }

        fn moveFrom(self: *Self, from: usize, to: usize) void {
            const thing = self.rows.items[from / row_len].items[from % row_len];
            self.rows.items[to / row_len].items[to % row_len] = thing;
            thing.place = @intCast(to);
        }
    };
}

const testing = std.testing;

const Thing = struct {
    text: [8]u8,
    len: u8,
    place: u32 = undefined,
    version: u32 = 0,

    fn name(self: *const Thing) []const u8 {
        return self.text[0..self.len];
    }

    fn create(gpa: Allocator, number: usize) !*Thing {
        const thing = try gpa.create(Thing);
        thing.* = .{ .text = undefined, .len = 0 };
        thing.len = @intCast((try std.fmt.bufPrint(&thing.text, "{d}", .{number})).len);
        return thing;
    }
};

fn expectSame(expected: []const *Thing, map: *OrderedMap(Thing)) !void {
    try testing.expectEqual(expected.len, map.count());
    for (expected, 0..) |thing, place| {
        try testing.expectEqual(thing, map.at(place));
        try testing.expectEqual(place, thing.place);
        try testing.expectEqual(thing, map.get(thing.name()).?);
    }
}

test "things come, go and are replaced as in a simple list" {
    const gpa = testing.allocator;
    var source: std.Random.DefaultPrng = .init(testing.random_seed);
    const random = source.random();
    for ([_][2]usize{ .{ 20, 5 }, .{ 5000, 100 }, .{ 3000, 0 } }) |case| {
        const numbers_count, const moved_max = case;
        var expected: std.ArrayList(*Thing) = .empty;
        defer expected.deinit(gpa);
        defer for (expected.items) |thing| gpa.destroy(thing);
        var map: OrderedMap(Thing) = .{};
        defer map.deinit(gpa);
        for (0..4 * numbers_count) |step| {
            const thing = try Thing.create(gpa, random.uintLessThan(usize, numbers_count));
            const old = map.get(thing.name()) orelse {
                // First it grows and later it shrinks
                if (random.uintLessThan(usize, 4 * numbers_count) < step) {
                    gpa.destroy(thing);
                    continue;
                }
                try map.add(gpa, thing);
                try expected.append(gpa, thing);
                continue;
            };
            defer gpa.destroy(old);
            if (random.uintLessThan(u32, 4) == 0) {
                map.replace(old, thing);
                expected.items[old.place] = thing;
                continue;
            }
            gpa.destroy(thing);
            const place = old.place;
            map.remove(gpa, old, moved_max);
            if (expected.items.len - 1 - place <= moved_max) {
                _ = expected.orderedRemove(place);
            } else _ = expected.swapRemove(place);
        }
        try expectSame(expected.items, &map);
    }
}

/// Remembers the largest piece of memory that somebody has asked for.
const Watched = struct {
    largest: usize = 0,

    fn allocator(self: *Watched) Allocator {
        return .{ .ptr = self, .vtable = &.{
            .alloc = alloc,
            .resize = Allocator.noResize,
            .remap = Allocator.noRemap,
            .free = free,
        } };
    }

    fn alloc(ptr: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
        const self: *Watched = @ptrCast(@alignCast(ptr));
        self.largest = @max(self.largest, len);
        return testing.allocator.rawAlloc(len, alignment, ra);
    }

    fn free(_: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ra: usize) void {
        testing.allocator.rawFree(memory, alignment, ra);
    }
};

test "it never moves more than a small part of what it has" {
    var watched: Watched = .{};
    const gpa = watched.allocator();
    var map: OrderedMap(Thing) = .{};
    defer map.deinit(gpa);
    defer for (0..map.count()) |place| testing.allocator.destroy(map.at(place));
    for (0..50_000) |number| try map.add(gpa, try .create(testing.allocator, number));
    try testing.expect(watched.largest <= 32 * 1024);
}

test "after much has gone, little memory is left" {
    var counted: testing.FailingAllocator = .init(testing.allocator, .{});
    const gpa = counted.allocator();
    var map: OrderedMap(Thing) = .{};
    defer map.deinit(gpa);
    defer for (0..map.count()) |place| testing.allocator.destroy(map.at(place));
    for (0..20_000) |number| try map.add(gpa, try .create(testing.allocator, number));
    while (map.count() > 10) {
        const thing = map.at(map.count() / 2);
        map.remove(gpa, thing, 10);
        testing.allocator.destroy(thing);
    }
    try testing.expect(counted.allocated_bytes - counted.freed_bytes < 40 * 1024);
}

test "without memory a thing does not come, and the others stay" {
    for (0..8) |fail_index| {
        var failing: testing.FailingAllocator = .init(testing.allocator, .{
            .fail_index = fail_index,
            .resize_fail_index = 0,
        });
        const gpa = failing.allocator();
        var things: [20]Thing = undefined;
        var map: OrderedMap(Thing) = .{};
        defer map.deinit(gpa);
        for (&things, 0..) |*thing, number| {
            const made = try Thing.create(testing.allocator, number);
            defer testing.allocator.destroy(made);
            thing.* = made.*;
            map.add(gpa, thing) catch |err| {
                switch (err) {
                    error.OutOfMemory => {},
                }
                try testing.expectEqual(number, map.count());
                try testing.expectEqual(null, map.get(thing.name()));
                failing.fail_index = std.math.maxInt(usize);
                try map.add(gpa, thing);
            };
        }
        for (&things, 0..) |*thing, place| {
            try testing.expectEqual(thing, map.at(place));
            try testing.expectEqual(thing, map.get(thing.name()).?);
        }
    }
}
