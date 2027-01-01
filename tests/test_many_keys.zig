//! What a database does when it has many keys.

const std = @import("std");
const session = @import("session.zig");
const zoltraak = @import("zoltraak");

const Allocator = std.mem.Allocator;
const Map = zoltraak.key_map.Map;
const Pair = zoltraak.key_map.Pair;
const Storage = zoltraak.storage.Storage;
const Value = zoltraak.storage.Value;
const testing = std.testing;

/// Remembers the largest block that somebody asked for.
const Largest = struct {
    child: Allocator,
    len: usize = 0,

    fn allocator(self: *Largest) Allocator {
        return .{ .ptr = self, .vtable = &.{
            .alloc = alloc,
            .resize = resize,
            .remap = Allocator.noRemap,
            .free = free,
        } };
    }

    fn alloc(ptr: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
        const self: *Largest = @ptrCast(@alignCast(ptr));
        self.len = @max(self.len, len);
        return self.child.rawAlloc(len, alignment, ra);
    }

    fn resize(ptr: *anyopaque, old: []u8, a: std.mem.Alignment, len: usize, ra: usize) bool {
        const self: *Largest = @ptrCast(@alignCast(ptr));
        self.len = @max(self.len, len);
        return self.child.rawResize(old, a, len, ra);
    }

    fn free(ptr: *anyopaque, old: []u8, alignment: std.mem.Alignment, ra: usize) void {
        const self: *Largest = @ptrCast(@alignCast(ptr));
        self.child.rawFree(old, alignment, ra);
    }
};

test "a database with many keys moves only a few of them when it grows" {
    var largest: Largest = .{ .child = std.heap.smp_allocator };
    const storage = try Storage.init(largest.allocator(), testing.io, 6379, "127.0.0.1");
    defer storage.deinit();
    largest.len = 0;
    var name_buf: [16]u8 = undefined;
    const count = 100_000;
    for (0..count) |index| {
        try storage.putText(try std.fmt.bufPrint(&name_buf, "{d}", .{index}), "value", null);
    }
    // Everybody waits while keys move, and all that move together go into one new block
    try testing.expect(largest.len < 4096 * zoltraak.key_map.Map.Places.place_size);
    try testing.expectEqual(count, storage.data.count());
    for (0..count) |index| {
        const name = try std.fmt.bufPrint(&name_buf, "{d}", .{index});
        try testing.expectEqualStrings("value", (try session.textOf(storage, name)).?);
    }
}

test "many keys: a map takes all those of another, or none" {
    const Trial = struct {
        fn fill(map: *Map, first: usize, count: usize) !void {
            for (first..first + count) |number| {
                var key_buf: [16]u8 = undefined;
                const key = try std.fmt.bufPrint(&key_buf, "key:{d}", .{number});
                const expires_at: ?i64 = if (number % 3 == 0) 1000 else null;
                const text = "a value that is not short";
                var value: Value = .init(.{ .string = try .init(map.gpa, text) }, expires_at);
                errdefer value.deinit(map.gpa);
                _ = try map.put(key, value, .{});
            }
        }

        fn run(gpa: Allocator) !void {
            var map: Map = .init(gpa);
            defer map.destroyAll();
            var other: Map = .init(gpa);
            defer other.destroyAll();
            try fill(&map, 0, 30);
            try fill(&other, 30, 300);
            errdefer {
                std.debug.assert(map.count() == 30 and map.expiring_count == 10);
                std.debug.assert(other.count() == 300 and other.expiring_count == 100);
            }
            try map.takeFrom(&other);
            try testing.expect(map.count() == 330 and map.expiring_count == 110);
            try testing.expect(other.count() == 0 and other.expiring_count == 0);
            try testing.expect(map.contains("key:29") and map.contains("key:329"));
        }
    };
    try testing.checkAllAllocationFailures(testing.allocator, Trial.run, .{});
}

test "a key and a text of up to 128 bytes need one block, and the next text none" {
    var counting: testing.FailingAllocator = .init(testing.allocator, .{});
    const gpa = counting.allocator();
    for ([_]struct { usize, usize }{ .{ 15, 1 }, .{ 16, 1 }, .{ 128, 1 }, .{ 129, 2 } }) |case| {
        const len, const blocks_count = case;
        const text: [129]u8 = @splat('x');
        const before = counting.allocations;
        const pair: *Pair = try .create(gpa, "key", .init(.{
            .string = .borrow(text[0..len]),
        }, null), .{});
        defer pair.destroy(gpa);
        defer pair.value.deinit(gpa);
        try testing.expectEqual(before + blocks_count, counting.allocations);
        var old_value = pair.value;
        try pair.setValue(gpa, .init(.{ .string = .borrow(text[0 .. len - 1]) }, null));
        old_value.deinit(gpa);
        // Where the first one has found no room there is none for the next
        const more_count: usize = if (blocks_count == 1) 0 else 1;
        try testing.expectEqual(before + blocks_count + more_count, counting.allocations);
        try testing.expectEqualStrings(text[0 .. len - 1], pair.value.data.string.bytes());
        try testing.expectEqualStrings("key", pair.key());
    }
}

/// Sets, changes, moves and removes texts by chance, and compares them with copies.
fn changeTexts(gpa: Allocator, random: std.Random) !void {
    const storage = try Storage.init(gpa, testing.io, 6379, "127.0.0.1");
    defer storage.deinit();
    const names = [_][]const u8{ "a", "key", "key:with:a:name", "another:that:is:much:longer" };
    var buffers: [names.len][200]u8 = undefined;
    var expected: [names.len]?[]u8 = @splat(null);
    for (0..300) |_| {
        const index = random.uintLessThan(usize, names.len);
        const name = names[index];
        const len = random.uintAtMost(usize, ([_]usize{ 16, 40, 130, 199 })[random.int(u2)]);
        switch (random.uintLessThan(u32, 6)) {
            0, 1 => {
                const text = buffers[index][0..len];
                random.bytes(text);
                try storage.putText(name, text, null);
                expected[index] = text;
            },
            2 => {
                const text = buffers[index][0..len];
                random.bytes(text);
                try storage.put(name, .init(.{ .string = try .init(gpa, text) }, null));
                expected[index] = text;
            },
            3 => {
                const old_len = if (expected[index]) |text| text.len else 0;
                const text = try storage.findOrMake(name, .string);
                if (expected[index] == null) expected[index] = buffers[index][0..0];
                try text.resize(gpa, len);
                expected[index] = buffers[index][0..len];
                if (len > old_len) @memset(expected[index].?[old_len..], 0);
            },
            4 => {
                const target = random.uintLessThan(usize, names.len);
                if (target == index or expected[index] == null) continue;
                storage.destroyKey(names[target]);
                expected[target] = null;
                try storage.moveKey(name, storage, names[target]);
                @memcpy(buffers[target][0..expected[index].?.len], expected[index].?);
                expected[target] = buffers[target][0..expected[index].?.len];
                expected[index] = null;
            },
            else => {
                storage.destroyKey(name);
                expected[index] = null;
            },
        }
        for (names, expected) |other, text| {
            const found = try session.textOf(storage, other);
            try testing.expectEqual(text == null, found == null);
            if (text) |bytes| try testing.expectEqualSlices(u8, bytes, found.?);
        }
    }
}

test "texts stay what they are, whatever happens to their keys" {
    var random_state: std.Random.DefaultPrng = .init(testing.random_seed);
    const random = random_state.random();
    for (0..50) |_| try changeTexts(testing.allocator, random);
    // Without memory for something in between, all that it has is freed
    for (0..200) |_| {
        const fail_index = random.uintAtMost(usize, 300);
        var failing: testing.FailingAllocator = .init(testing.allocator, .{
            .fail_index = fail_index,
        });
        changeTexts(failing.allocator(), random) catch |err| if (err != error.OutOfMemory) return err;
    }
}
