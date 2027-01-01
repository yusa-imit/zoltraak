//! A hash map that grows a little at a time, so that nobody has to wait for long. It has keys and
//! nothing beside them: each is a string, or points to something that has one.
//!
//! A map of the standard library moves all it has to a new place when it is full, and with a
//! million keys that takes a tenth of a second. This one has many of them, its parts. The first
//! bits of the hash of a key, its lane, say in which part it is. A part that is full is split in
//! two, by one bit more, and the others stay as they are.
//!
//!   - The directory leads from the first `depth` bits of a lane to a part. A part whose keys have
//!     fewer bits in common is there more than once, in places beside each other.
//!   - So parts are in the order of their lanes, and one that is split makes room for two at the
//!     same place in the order. Whoever goes through the map in steps can go on after that.
//!   - Two parts that are nearly empty become one again.
//!   - A part knows when somebody has to look at its keys next, and no one before that.
//!
//! Allocation: before anything changes, and the parts are the largest blocks. To remove needs no
//! memory. The keys belong to the caller.

const std = @import("std");
const map_scan = @import("map_scan.zig");

const Allocator = std.mem.Allocator;
const Marks = @import("map_marks.zig").Marks;
const assert = std.debug.assert;
const context: std.hash_map.StringContext = .{};
const testing = std.testing;

/// Bits of a hash from which a map of the standard library takes nothing.
pub const Lane = u24;
const Depth = std.math.Log2Int(Lane);
const depth_max = @bitSizeOf(Lane);

/// Below so many places it is not worth to give memory back, if there is one part only.
const capacity_kept = 1024;

/// `textOf` gives the string of a key. A part has 2048 places at most. To split it takes about a
/// tenth of a millisecond.
pub fn PartedMap(comptime K: type, comptime textOf: fn (K) []const u8) type {
    return PartedMapOf(K, textOf, 2048);
}

/// When nobody ever has to look at a part.
pub const never = std.math.maxInt(i64);

fn PartedMapOf(
    comptime K: type,
    comptime textOf: fn (K) []const u8,
    comptime part_places_max: u32,
) type {
    return struct {
        const Self = @This();

        /// None as long as there never was a key.
        directory: []*Part = &.{},
        depth: Depth = 0,
        /// How many parts have as many bits in common as the directory has.
        deepest_count: u32 = 0,
        len: usize = 0,
        places_count: usize = 0,
        /// What was found last, until something may move or go. Most commands look for their key
        /// more than once.
        found: ?struct { key: K, part: *Part } = null,

        const Map = std.HashMapUnmanaged(K, void, Keys, std.hash_map.default_max_load_percentage);

        /// What a key takes here. The map of the standard library has a byte for each.
        pub const place_size = @sizeOf(K) + 1;

        pub const Part = struct {
            map: Map = .empty,
            marks: Marks = .{},
            /// How many bits all lanes in it have in common.
            depth: Depth,
            /// No key in it needs anybody before that, see `noteDue`.
            due_ms: i64 = never,
        };

        /// The keys that a part has when it is full, and those below which two are merged.
        const part_len_max = part_places_max * std.hash_map.default_max_load_percentage / 100;
        const merged_len_max = part_len_max / 4;

        const Keys = struct {
            pub fn hash(_: Keys, key: K) u64 {
                return context.hash(textOf(key));
            }

            pub fn eql(_: Keys, a: K, b: K) bool {
                return std.mem.eql(u8, textOf(a), textOf(b));
            }
        };

        /// Finds a key whose hash is known.
        const Known = struct {
            code: u64,

            fn of(key: []const u8) Known {
                return .{ .code = context.hash(key) };
            }

            fn lane(self: Known) Lane {
                return @truncate(self.code >> 32);
            }

            pub fn hash(self: Known, _: []const u8) u64 {
                return self.code;
            }

            pub fn eql(_: Known, text: []const u8, key: K) bool {
                return std.mem.eql(u8, text, textOf(key));
            }
        };

        pub fn deinit(self: *Self, gpa: Allocator) void {
            var lane: ?Lane = 0;
            while (lane) |start| {
                const part = self.partAt(start) orelse break;
                lane = laneAfter(part, start);
                part.map.deinit(gpa);
                gpa.destroy(part);
            }
            gpa.free(self.directory);
            self.* = undefined;
        }

        pub fn count(self: *const Self) usize {
            return self.len;
        }

        /// How many keys there could be if each place had one.
        pub fn capacity(self: *const Self) usize {
            return self.places_count;
        }

        pub fn get(self: *Self, key: []const u8) ?K {
            if (self.found) |found| if (std.mem.eql(u8, textOf(found.key), key)) return found.key;
            const known: Known = .of(key);
            const part = self.partAt(known.lane()) orelse return null;
            const found = part.map.getKeyAdapted(key, known) orelse return null;
            self.found = .{ .key = found, .part = part };
            return found;
        }

        pub fn contains(self: *Self, key: []const u8) bool {
            return self.get(key) != null;
        }

        /// Somebody has to look at a key that is there at this time, or before.
        pub fn noteDue(self: *Self, key: []const u8, time_ms: i64) void {
            assert(self.contains(key));
            const part = self.found.?.part;
            part.due_ms = @min(part.due_ms, time_ms);
        }

        /// Make room for a key that is not there.
        pub fn makeRoom(self: *Self, gpa: Allocator, key: []const u8) !Room {
            self.found = null;
            const known: Known = .of(key);
            if (self.directory.len == 0) try self.addFirst(gpa);
            // All keys of a part may go to the same half
            while (self.shouldSplit(self.partAt(known.lane()).?)) try self.split(gpa, known.lane());
            const part = self.partAt(known.lane()).?;
            const places_before = part.map.capacity();
            defer self.places_count += part.map.capacity() - places_before;
            try part.marks.prepareToAddContext(gpa, &part.map, Keys{});
            return .{ .map = self, .part = part, .known = known };
        }

        /// Is good until another key is added.
        pub const Room = struct {
            map: *Self,
            part: *Part,
            known: Known,

            /// The key has the string for which the room was made.
            pub fn fill(self: Room, key: K) void {
                const place = self.part.map.getOrPutAssumeCapacityAdapted(textOf(key), self.known);
                assert(!place.found_existing);
                place.key_ptr.* = key;
                self.map.len += 1;
                self.map.found = .{ .key = key, .part = self.part };
            }
        };

        /// `key` takes the place of the one with the same string, which is there.
        pub fn replace(self: *Self, key: K) void {
            const known: Known = .of(textOf(key));
            const part = self.partAt(known.lane()).?;
            part.map.getKeyPtrAdapted(textOf(key), known).?.* = key;
            self.found = .{ .key = key, .part = part };
        }

        /// The other keys stay where they are.
        pub fn fetchRemove(self: *Self, key: []const u8) ?K {
            const known: Known = .of(key);
            const part = self.partAt(known.lane()) orelse return null;
            const removed = part.map.fetchRemoveAdapted(key, known) orelse return null;
            self.found = null;
            part.marks.noteRemovalOf(&part.map, known.code);
            self.len -= 1;
            return removed.key;
        }

        /// The same, but if most places are empty after that, some memory goes too. Without any for
        /// a smaller copy, a part just stays.
        pub fn fetchRemoveAndShrink(self: *Self, gpa: Allocator, key: []const u8) ?K {
            const removed = self.fetchRemove(key) orelse return null;
            if (self.isSparse()) self.giveBack(gpa, Known.of(key).lane()) catch {};
            return removed;
        }

        fn addFirst(self: *Self, gpa: Allocator) !void {
            const part = try gpa.create(Part);
            errdefer gpa.destroy(part);
            part.* = .{ .depth = 0 };
            self.directory = try gpa.dupe(*Part, &.{part});
            self.deepest_count = 1;
        }

        fn shouldSplit(self: *const Self, part: *const Part) bool {
            if (part.map.available > 0 or part.map.capacity() < part_places_max) return false;
            if (part.depth < self.depth) return true;
            // Somebody could choose keys whose lanes are all the same. They get a larger part
            const len_min = self.directory.len * (part_len_max / 32 + 1);
            return self.depth < depth_max and self.len >= len_min;
        }

        fn split(self: *Self, gpa: Allocator, lane: Lane) !void {
            const part = self.partAt(lane).?;
            if (part.depth == self.depth) try self.deepen(gpa);
            const other = try gpa.create(Part);
            errdefer gpa.destroy(other);
            var halves: [2]Map = @splat(.empty);
            errdefer for (&halves) |*half| half.deinit(gpa);
            const len_max = @max(part_len_max, part.map.count());
            for (&halves) |*half| try half.ensureTotalCapacity(gpa, len_max);

            var it = part.map.iterator();
            while (it.next()) |entry| {
                const known: Known = .of(textOf(entry.key_ptr.*));
                const bit: u1 = @truncate(known.lane() >> @intCast(depth_max - 1 - part.depth));
                move(&halves[bit], entry.key_ptr.*, known);
            }
            self.places_count += halves[0].capacity() + halves[1].capacity();
            self.places_count -= part.map.capacity();
            part.map.deinit(gpa);
            const range = self.rangeOf(part, lane);
            part.* = .{ .map = halves[0], .depth = part.depth + 1, .due_ms = part.due_ms };
            other.* = .{ .map = halves[1], .depth = part.depth, .due_ms = part.due_ms };
            if (part.depth == self.depth) self.deepest_count += 2;
            @memset(range[range.len / 2 ..], other);
        }

        fn move(target: *Map, key: K, known: Known) void {
            target.getOrPutAssumeCapacityAdapted(textOf(key), known).key_ptr.* = key;
        }

        /// Make the directory twice as long.
        fn deepen(self: *Self, gpa: Allocator) !void {
            const directory = try gpa.alloc(*Part, self.directory.len * 2);
            for (self.directory, 0..) |part, index| @memset(directory[2 * index ..][0..2], part);
            gpa.free(self.directory);
            self.directory = directory;
            self.depth += 1;
            self.deepest_count = 0;
        }

        /// Whether it is worth to call `giveBack` for all parts.
        pub fn isSparse(self: *const Self) bool {
            return self.capacity() > capacity_kept and self.len < self.capacity() / 8;
        }

        /// If most of the places of a part are empty, go on with fewer. After an error the map is
        /// as good as before.
        pub fn giveBack(self: *Self, gpa: Allocator, lane: Lane) !void {
            self.found = null;
            while (try self.merge(gpa, lane)) {}
            const part = self.partAt(lane) orelse return;
            const places_before = part.map.capacity();
            const kept: u32 = if (self.depth == 0) capacity_kept else part_places_max / 32;
            try part.marks.giveBack(gpa, &part.map, kept);
            self.places_count -= places_before - part.map.capacity();
        }

        /// Returns whether the part was merged with the other half of one that was split.
        fn merge(self: *Self, gpa: Allocator, lane: Lane) !bool {
            const part = self.partAt(lane) orelse return false;
            if (part.depth == 0) return false;
            const other = self.partAt(lane ^ @as(Lane, 1) << @intCast(depth_max - part.depth)).?;
            const len = part.map.count() + other.map.count();
            if (other.depth != part.depth or len > merged_len_max) return false;
            var merged: Map = .empty;
            try merged.ensureTotalCapacity(gpa, @max(2 * len, part_places_max / 64));
            for ([_]*Part{ part, other }) |half| {
                var it = half.map.iterator();
                while (it.next()) |entry| {
                    move(&merged, entry.key_ptr.*, .of(textOf(entry.key_ptr.*)));
                }
                self.places_count -= half.map.capacity();
                half.map.deinit(gpa);
            }
            self.places_count += merged.capacity();
            if (part.depth == self.depth) self.deepest_count -= 2;
            const due_ms = @min(part.due_ms, other.due_ms);
            part.* = .{ .map = merged, .depth = part.depth - 1, .due_ms = due_ms };
            @memset(self.rangeOf(part, lane), part);
            gpa.destroy(other);
            while (self.depth > 0 and self.deepest_count == 0) try self.flatten(gpa);
            return true;
        }

        /// Make the directory half as long, where each part is in it twice at least.
        fn flatten(self: *Self, gpa: Allocator) !void {
            const directory = try gpa.alloc(*Part, self.directory.len / 2);
            for (directory, 0..) |*part, index| part.* = self.directory[2 * index];
            gpa.free(self.directory);
            self.directory = directory;
            self.depth -= 1;
            for (directory) |part| self.deepest_count += @intFromBool(part.depth == self.depth);
        }

        pub fn partAt(self: *const Self, lane: Lane) ?*Part {
            if (self.directory.len == 0) return null;
            return self.directory[@as(u32, lane) >> (depth_max - @as(u5, self.depth))];
        }

        /// Where in the directory `part` is, which has `lane`.
        fn rangeOf(self: *const Self, part: *const Part, lane: Lane) []*Part {
            const len = @as(usize, 1) << (self.depth - part.depth);
            const index = @as(u32, lane) >> (depth_max - @as(u5, self.depth));
            return self.directory[index & ~(len - 1) ..][0..len];
        }

        /// Where the part behind `part` begins, which has `lane`. Null if there is none.
        fn laneAfter(part: *const Part, lane: Lane) ?Lane {
            const len = @as(u32, 1) << (depth_max - @as(u5, part.depth));
            const next = (lane & ~(len - 1)) + len;
            return std.math.cast(Lane, next);
        }

        /// Goes through all keys. They may be removed on the way, but none added.
        pub fn iterator(self: *const Self) Iterator {
            return .{ .map = self, .lane = 0, .inner = self.iteratorAt(0) };
        }

        pub const Iterator = struct {
            map: *const Self,
            lane: Lane,
            inner: Map.Iterator,
            /// How many places are in the parts that it has left behind.
            places_behind: usize = 0,

            pub fn next(self: *Iterator) ?K {
                while (true) {
                    if (self.inner.next()) |entry| return entry.key_ptr.*;
                    const part = self.map.partAt(self.lane) orelse return null;
                    const lane = laneAfter(part, self.lane) orelse return null;
                    self.places_behind += part.map.capacity();
                    self.lane = lane;
                    self.inner = self.map.iteratorAt(lane);
                }
            }

            pub fn placesPassed(self: *const Iterator) usize {
                return self.places_behind + self.inner.index;
            }
        };

        /// Goes through the part that has `lane`.
        pub fn iteratorAt(self: *const Self, lane: Lane) Map.Iterator {
            const empty: Map = .empty;
            const part = self.partAt(lane) orelse return empty.iterator();
            return part.map.iterator();
        }

        /// To go through the map one part at a time, while it may change. Null after the last one.
        pub fn nextLane(self: *const Self, lane: Lane) ?Lane {
            return laneAfter(self.partAt(lane) orelse return null, lane);
        }

        /// A place in one of the parts.
        pub const Place = struct { lane: Lane = 0, index: u32 = 0 };

        /// Any place. There is at least one part.
        pub fn randomPlace(self: *const Self, random: std.Random) Place {
            const lane = random.int(Lane);
            const places = self.partAt(lane).?.map.capacity();
            return .{ .lane = lane, .index = random.uintLessThan(u32, @max(1, places)) };
        }

        /// The key at a place by chance, where all places are as likely, or null if it is empty.
        pub fn randomKey(self: *const Self, random: std.Random) ?K {
            const lane = random.int(Lane);
            const part = self.partAt(lane) orelse return null;
            const places = part.map.capacity();
            // A part that has been split less often comes up more often
            const bound = if (self.depth == 0) places else @max(places, part_places_max);
            const share = @as(u64, bound) << (self.depth - part.depth);
            if (share == 0) return null;
            const index = random.uintLessThan(u64, share);
            if (index >= places or !part.map.metadata.?[index].isUsed()) return null;
            var it = part.map.iterator();
            it.index = @intCast(index);
            return it.next().?.key_ptr.*;
        }

        /// The next key in the part of `place`, from there on. Null if there is none. Moves
        /// `place` behind it, or to the next part, and from the last part to the first one.
        /// Takes from `places_left` those that it has looked at.
        pub fn nextFrom(self: *const Self, place: *Place, places_left: *usize) ?K {
            if (self.len == 0) places_left.* = 0;
            if (places_left.* == 0) return null;
            const part = self.partAt(place.lane).?;
            const places = part.map.capacity();
            var it = part.map.iterator();
            it.index = @min(place.index, places);
            const start = it.index;
            const found = it.next();
            const end = if (found == null) places else it.index;
            places_left.* -|= end - start;
            place.index = end;
            if (found) |entry| return entry.key_ptr.*;
            place.* = .{ .lane = laneAfter(part, place.lane) orelse 0 };
            return null;
        }

        /// Where SCAN goes on. Zero is the start, and the end.
        const Cursor = packed struct(u64) {
            /// How many bits the lanes of the part had in common, if it is not at its start.
            depth: Depth = 0,
            lane: Lane = 0,
            /// The cursor in the map of the part.
            inner: u35 = 0,
        };

        /// Go on through the map in steps, between which it may change. As `map_scan.step` does.
        pub fn scan(self: *const Self, cursor: u64, visitor: anytype) !u64 {
            const start: Cursor = @bitCast(cursor);
            const part = self.partAt(start.lane) orelse return 0;
            // If it has been merged with another one, that may have keys which nobody has seen
            const inner = if (part.depth < start.depth) 0 else start.inner;
            const next = try map_scan.step(part.map, Keys{}, inner, visitor);
            if (next > 0) return @bitCast(Cursor{
                .depth = part.depth,
                .lane = start.lane,
                .inner = @intCast(next),
            });
            const lane = laneAfter(part, start.lane) orelse return 0;
            return @bitCast(Cursor{ .lane = lane });
        }

        /// For tests: what was found last is still there.
        fn checkFound(self: *const Self) !void {
            const found = self.found orelse return;
            const known: Known = .of(textOf(found.key));
            try testing.expectEqual(self.partAt(known.lane()).?, found.part);
            try testing.expect(found.part.map.containsAdapted(textOf(found.key), known));
        }

        /// For tests.
        fn check(self: *const Self) !void {
            try self.checkFound();
            var len: usize = 0;
            var places: usize = 0;
            var deepest_count: u32 = 0;
            var lane: ?Lane = 0;
            while (lane) |start| : (lane = self.nextLane(start)) {
                const part = self.partAt(start) orelse break;
                for (self.rangeOf(part, start)) |other| try testing.expectEqual(part, other);
                var it = part.map.keyIterator();
                while (it.next()) |key| {
                    try testing.expectEqual(part, self.partAt(Known.of(textOf(key.*)).lane()).?);
                }
                len += part.map.count();
                places += part.map.capacity();
                deepest_count += @intFromBool(part.depth == self.depth);
            }
            try testing.expectEqual(self.len, len);
            try testing.expectEqual(self.places_count, places);
            try testing.expectEqual(self.deepest_count, deepest_count);
        }
    };
}

const part_places = 16;
const Small = PartedMapOf([]const u8, sameText, part_places);

fn sameText(text: []const u8) []const u8 {
    return text;
}

fn add(map: *Small, gpa: Allocator, name: []const u8) !void {
    (try map.makeRoom(gpa, name)).fill(name);
}

const Seen = struct {
    counts: std.StringHashMapUnmanaged(u32) = .empty,

    pub fn visit(self: *Seen, key: []const u8, _: *void) !void {
        const seen = try self.counts.getOrPutValue(testing.allocator, key, 0);
        seen.value_ptr.* += 1;
    }
};

/// Names whose hashes nobody has chosen.
fn makeNames(comptime count: usize) [count][4]u8 {
    var names: [count][4]u8 = undefined;
    for (&names, 0..) |*name, index| name.* = std.mem.toBytes(@as(u32, @intCast(index)));
    return names;
}

test "does the same as a map of the standard library" {
    const gpa = testing.allocator;
    const names = makeNames(1000);
    var map: Small = .{};
    defer map.deinit(gpa);
    // With the time when somebody has to look at the key
    var model: std.StringHashMapUnmanaged(i64) = .empty;
    defer model.deinit(gpa);
    var prng: std.Random.DefaultPrng = .init(testing.random_seed);
    const random = prng.random();
    for (0..60) |round| {
        // Come mostly, or go mostly
        const comes = round % 3 != 2;
        for (0..500) |_| {
            const name = &names[random.uintLessThan(usize, names.len)];
            const other = &names[random.uintLessThan(usize, names.len)];
            if (map.contains(other) and random.boolean()) {
                const due_ms = random.uintAtMost(u32, 1000);
                map.noteDue(other, due_ms);
                try model.put(gpa, other, due_ms);
            }
            if (random.uintLessThan(u8, 10) == 0) try map.giveBack(gpa, random.int(Lane));
            if ((random.uintLessThan(u8, 10) < 8) == comes) {
                if (map.contains(name)) continue;
                try add(&map, gpa, name);
                try model.put(gpa, name, never);
            } else {
                const removed = map.fetchRemove(name);
                try testing.expectEqual(model.remove(name), removed != null);
            }
            try map.checkFound();
        }
        try map.check();
        try testing.expectEqual(model.count(), map.count());
        for (&names) |*name| try testing.expectEqual(model.contains(name), map.contains(name));
        var it = map.iterator();
        var count: usize = 0;
        while (it.next()) |name| : (count += 1) {
            try testing.expect(map.get(name) != null);
            try testing.expect(map.found.?.part.due_ms <= model.get(name).?);
        }
        try testing.expectEqual(model.count(), count);
        // Of an empty part at the end it does not look at the places
        try testing.expect(it.placesPassed() <= map.capacity());
        try testing.expect(it.placesPassed() + part_places >= map.capacity());
    }
}

test "keys that go leave one small part" {
    const gpa = testing.allocator;
    const names = makeNames(5000);
    var map: Small = .{};
    defer map.deinit(gpa);
    for (&names) |*name| try add(&map, gpa, name);
    try testing.expect(map.directory.len >= 5000 / 13);
    try testing.expect(!map.isSparse());
    for (names[3..]) |*name| _ = map.fetchRemove(name);
    var rounds_count: usize = 0;
    while (map.isSparse()) : (rounds_count += 1) {
        try testing.expect(rounds_count < 10);
        var lane: ?Lane = 0;
        while (lane) |start| : (lane = map.nextLane(start)) try map.giveBack(gpa, start);
    }
    try map.check();
    try testing.expect(map.capacity() <= capacity_kept);
    try testing.expect(map.directory.len <= 64);
    for (names[0..3]) |*name| try testing.expect(map.contains(name));
}

test "whoever chooses keys with the same lane gets a larger part and no huge directory" {
    const gpa = testing.allocator;
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    var map: Small = .{};
    defer map.deinit(gpa);
    var index: u32 = 0;
    while (map.count() < 60) : (index += 1) {
        const name = std.mem.toBytes(index);
        if (Small.Known.of(&name).lane() >> 14 != 0) continue;
        try add(&map, gpa, try arena.allocator().dupe(u8, &name));
    }
    try map.check();
    try testing.expect(map.directory.len <= 64);
}

test "a scan visits what stays, whatever comes and goes and is split or merged" {
    const gpa = testing.allocator;
    const names = makeNames(3000);
    var prng: std.Random.DefaultPrng = .init(testing.random_seed);
    const random = prng.random();
    for (0..60) |round| {
        var map: Small = .{};
        defer map.deinit(gpa);
        const staying = random.uintAtMost(usize, 100);
        for (names[0..staying]) |*name| try add(&map, gpa, name);
        const others = names[staying..];
        const others_count = random.uintLessThan(usize, others.len);
        for (others[0..others_count]) |*name| try add(&map, gpa, name);
        var seen: Seen = .{};
        defer seen.counts.deinit(gpa);
        var cursor: u64 = 0;
        var steps_count: usize = 0;
        while (true) : (steps_count += 1) {
            cursor = try map.scan(cursor, &seen);
            if (cursor == 0) break;
            try testing.expect(steps_count < 100_000);
            for (0..random.uintAtMost(usize, 8)) |_| {
                const name = &others[random.uintLessThan(usize, others.len)];
                if (map.contains(name)) {
                    _ = map.fetchRemove(name);
                } else if (round % 2 == 0) {
                    try add(&map, gpa, name);
                }
                try map.giveBack(gpa, random.int(Lane));
            }
        }
        for (names[0..staying]) |*name| try testing.expect(seen.counts.contains(name));
    }
}

test "a scan of a map that stays as it is visits each key once, and any cursor is safe" {
    const gpa = testing.allocator;
    const names = makeNames(2000);
    var map: Small = .{};
    defer map.deinit(gpa);
    var seen: Seen = .{};
    defer seen.counts.deinit(gpa);
    try testing.expectEqual(0, try map.scan(0, &seen));
    for (&names) |*name| try add(&map, gpa, name);
    var cursor: u64 = try map.scan(0, &seen);
    while (cursor != 0) {
        // A client may keep it in a double
        try testing.expect(cursor < 1 << 53);
        cursor = try map.scan(cursor, &seen);
    }
    try testing.expectEqual(names.len, seen.counts.count());
    var counts = seen.counts.valueIterator();
    while (counts.next()) |count| try testing.expectEqual(1, count.*);
    var prng: std.Random.DefaultPrng = .init(testing.random_seed);
    for (0..1000) |_| _ = try map.scan(prng.random().int(u64), &seen);
}

test "all keys come up by chance, and in a round from any place" {
    const gpa = testing.allocator;
    const names = makeNames(300);
    var map: Small = .{};
    defer map.deinit(gpa);
    var prng: std.Random.DefaultPrng = .init(7);
    const random = prng.random();
    try testing.expectEqual(null, map.randomKey(random));
    for (&names) |*name| try add(&map, gpa, name);
    var counts: [names.len]u32 = @splat(0);
    var found_count: usize = 0;
    while (found_count < 100 * names.len) {
        const name = map.randomKey(random) orelse continue;
        counts[std.mem.bytesToValue(u32, name)] += 1;
        found_count += 1;
    }
    // 100 times each, and 10 more or less is a usual deviation
    for (counts) |count| try testing.expect(count > 50 and count < 150);

    var place = map.randomPlace(random);
    var places_left = map.capacity();
    var is_seen: [names.len]bool = @splat(false);
    while (places_left > 0) {
        const name = map.nextFrom(&place, &places_left) orelse continue;
        is_seen[std.mem.bytesToValue(u32, name)] = true;
    }
    for (is_seen) |is| try testing.expect(is);
}

test "without memory nothing changes" {
    try testing.checkAllAllocationFailures(testing.allocator, addAndRemove, .{});
}

fn addAndRemove(gpa: Allocator) !void {
    const names = comptime makeNames(100);
    var map: Small = .{};
    defer map.deinit(gpa);
    errdefer map.check() catch @panic("the map is not as it should be");
    for (&names) |*name| {
        errdefer {
            map.checkFound() catch @panic("what was found last has gone");
            for (&names) |*other| {
                if (other == name) break;
                if (!map.contains(other)) @panic("a key has gone");
            }
        }
        _ = map.get(&names[0]);
        try add(&map, gpa, name);
    }
    for (names[1..]) |*name| {
        _ = map.get(name);
        _ = map.fetchRemove(name);
        try map.checkFound();
    }
    var lane: ?Lane = 0;
    while (lane) |start| : (lane = map.nextLane(start)) {
        _ = map.get(&names[0]);
        try map.giveBack(gpa, start);
        try map.checkFound();
    }
}
