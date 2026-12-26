//! Goes through a hash map of the standard library in steps, between which the map may change.
//!
//! An entry that is there from the first step to the last is visited, however the map grows in
//! between, and maybe twice. That is what SCAN promises.
//!
//! A map puts an entry at the slot that the low bits of its hash say, its home, or at the next
//! free one behind that. So the entries of a home are between it and the next slot that was never
//! used. When the map grows to twice its size, those of a home go to two homes, which differ in one
//! bit more. The cursor counts the homes with the bits in reverse order, highest bit first. So
//! after any change of size the homes below the cursor are those that it has seen, as in Redis.

const std = @import("std");
const assert = std.debug.assert;

/// Visit the entries of one home, with `visitor.visit(key_ptr, value_ptr)`. The first cursor is 0,
/// and each step returns the next one, which is 0 after the last step. The visitor must not change
/// the map.
pub fn step(map: anytype, context: anytype, cursor: u64, visitor: anytype) !u64 {
    const slots_count: u64 = map.capacity();
    if (slots_count == 0) return 0;
    assert(std.math.isPowerOfTwo(slots_count));
    const mask = slots_count - 1;
    const home = cursor & mask;
    const slots = map.metadata.?;
    for (0..slots_count) |distance| {
        const slot: usize = @intCast((home + distance) & mask);
        if (slots[slot].isFree()) break;
        if (!slots[slot].isUsed()) continue;
        // The iterator stops at the first used slot, which is this one
        var it = map.iterator();
        it.index = @intCast(slot);
        const entry = it.next().?;
        if (context.hash(entry.key_ptr.*) & mask != home) continue;
        try visitor.visit(entry.key_ptr.*, entry.value_ptr);
    }
    // Add one to the bits in reverse order, where those above the mask are all set
    return @bitReverse(@bitReverse(cursor | ~mask) +% 1);
}

const testing = std.testing;

const Seen = struct {
    keys: std.AutoHashMapUnmanaged(u32, void) = .empty,

    pub fn visit(self: *Seen, key: u32, value_ptr: *u32) !void {
        assert(value_ptr.* == key);
        try self.keys.put(testing.allocator, key, {});
    }
};

test "what stays in the map is visited while it grows and loses others" {
    const Map = std.AutoHashMapUnmanaged(u32, u32);
    const gpa = testing.allocator;
    var random_state = std.Random.DefaultPrng.init(testing.random_seed);
    const random = random_state.random();
    for (0..200) |_| {
        var map: Map = .empty;
        defer map.deinit(gpa);
        const staying = random.uintAtMost(u32, 300);
        for (0..staying) |key| try map.put(gpa, @intCast(key), @intCast(key));
        var next_key: u32 = 1000;
        for (0..random.uintAtMost(u32, 300)) |_| {
            try map.put(gpa, next_key, next_key);
            next_key += 1;
        }
        var seen: Seen = .{};
        defer seen.keys.deinit(gpa);
        var cursor: u64 = 0;
        while (true) {
            cursor = try step(map, std.hash_map.AutoContext(u32){}, cursor, &seen);
            if (cursor == 0) break;
            for (0..random.uintAtMost(u32, 8)) |_| {
                if (random.boolean()) {
                    try map.put(gpa, next_key, next_key);
                    next_key += 1;
                } else _ = map.remove(random.intRangeAtMost(u32, 1000, next_key));
            }
        }
        for (0..staying) |key| try testing.expect(seen.keys.contains(@intCast(key)));
    }
}
