//! Keeps a hash map of the standard library fast while keys come and go.
//!
//! A key that goes leaves a mark where it was, as others may stand behind it, and whoever looks for
//! a key has to pass it. The map itself never takes these marks away. In one that always has about
//! the same number of keys, they would fill all places in the end, and each search would go through
//! most of the map.

const std = @import("std");

const Allocator = std.mem.Allocator;
const context: std.hash_map.StringContext = .{};
const testing = std.testing;

/// Goes with one `std.HashMapUnmanaged`, and hears of every key that is added or removed.
pub const Marks = struct {
    /// How many places have a mark, or more if new keys took some of them.
    count: u32 = 0,

    /// Make room for another key.
    pub fn prepareToAdd(self: *Marks, gpa: Allocator, map: anytype) !void {
        return self.prepareToAddContext(gpa, map, context);
    }

    /// The same for a map whose keys are no strings.
    pub fn prepareToAddContext(self: *Marks, gpa: Allocator, map: anytype, ctx: anytype) !void {
        const capacity = map.capacity();
        try map.ensureUnusedCapacity(gpa, 1);
        if (map.capacity() == capacity) {
            // At least a fifth of the places have no key
            const count_max = (capacity - map.count()) / 2;
            if (self.count <= count_max) return;
            self.count = countAll(map);
            if (self.count <= count_max / 2) return;
            map.rehash(ctx);
        }
        self.count = 0;
    }

    fn countAll(map: anytype) u32 {
        const places = map.metadata.?[0..map.capacity()];
        var count: u32 = 0;
        for (places) |place| count += @intFromBool(place.isTombstone());
        return count;
    }

    /// `key` has just been removed. Whoever looks for one goes on until it comes to a free place.
    /// So a mark right before one is of no use. Take such marks away.
    pub fn noteRemoval(self: *Marks, map: anytype, key: []const u8) void {
        self.noteRemovalOf(map, context.hash(key));
    }

    /// The same for a key with this hash.
    pub fn noteRemovalOf(self: *Marks, map: anytype, hash: u64) void {
        self.count += 1;
        const capacity = map.capacity();
        const places = map.metadata.?[0..capacity];
        const first = hash & (capacity - 1);
        for (0..capacity) |distance| {
            const index = (first + distance) & (capacity - 1);
            if (!places[index].isFree()) continue;
            for (1..capacity) |distance_back| {
                const place = &places[(index -% distance_back) & (capacity - 1)];
                if (!place.isTombstone()) return;
                place.* = .{};
                self.count -|= 1;
            }
        }
    }

    /// If most of the places are empty, go on with fewer. With no more than `capacity_kept` of them
    /// it is not worth that.
    pub fn giveBack(self: *Marks, gpa: Allocator, map: anytype, capacity_kept: u32) !void {
        const capacity = map.capacity();
        if (capacity <= capacity_kept or map.count() >= capacity / 8) return;
        var smaller: @TypeOf(map.*) = .empty;
        // Keys may come as quickly as they have gone
        try smaller.ensureTotalCapacity(gpa, @max(map.count() * 2, capacity_kept / 2));
        var it = map.iterator();
        while (it.next()) |entry| {
            smaller.putAssumeCapacityNoClobber(entry.key_ptr.*, entry.value_ptr.*);
        }
        map.deinit(gpa);
        map.* = smaller;
        self.count = 0;
    }
};

test "a map in which keys come and go has a free place near each of them" {
    const gpa = testing.allocator;
    var names: [3000][2]u8 = undefined;
    for (&names, 0..) |*name, i| name.* = std.mem.toBytes(@as(u16, @intCast(i)));
    var map: std.StringHashMapUnmanaged(usize) = .empty;
    defer map.deinit(gpa);
    var marks: Marks = .{};
    var prng: std.Random.DefaultPrng = .init(7);
    const random = prng.random();
    var is_there: [names.len]bool = @splat(false);
    for (0..60_000) |_| {
        const index = random.uintLessThan(usize, names.len);
        if (is_there[index]) {
            try testing.expect(map.remove(&names[index]));
            marks.noteRemoval(&map, &names[index]);
        } else {
            try marks.prepareToAdd(gpa, &map);
            map.putAssumeCapacityNoClobber(&names[index], index);
        }
        is_there[index] = !is_there[index];
    }
    for (&names, is_there, 0..) |*name, expected, index| {
        try testing.expectEqual(if (expected) index else null, map.get(name));
    }
    var free_count: usize = 0;
    for (map.metadata.?[0..map.capacity()]) |place| free_count += @intFromBool(place.isFree());
    try testing.expect(free_count > map.capacity() / 20);

    for (&names, is_there) |*name, expected| {
        if (expected and name[0] != 0) {
            _ = map.remove(name);
            marks.noteRemoval(&map, name);
        }
    }
    const capacity = map.capacity();
    try marks.giveBack(gpa, &map, 64);
    try testing.expect(map.capacity() < capacity);
    for (&names, is_there, 0..) |*name, expected, index| {
        const stays = expected and name[0] == 0;
        try testing.expectEqual(if (stays) index else null, map.get(name));
    }
}
