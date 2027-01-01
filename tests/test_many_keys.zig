//! What a database does when it has many keys.

const std = @import("std");
const session = @import("session.zig");
const zoltraak = @import("zoltraak");

const Allocator = std.mem.Allocator;
const Map = zoltraak.key_map.Map;
const Storage = zoltraak.storage.Storage;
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
    const key_size = @sizeOf(zoltraak.key_map.Map.Places.KV);
    try testing.expect(largest.len < 4096 * key_size);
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
                const key = try std.fmt.allocPrint(map.gpa, "key:{d}", .{number});
                errdefer map.gpa.free(key);
                const text = try map.gpa.dupe(u8, "a value");
                errdefer map.gpa.free(text);
                const expires_at: ?i64 = if (number % 3 == 0) 1000 else null;
                try map.put(key, .{ .string = .{ .data = text, .expires_at = expires_at } }, .{});
            }
        }

        fn deinit(map: *Map) void {
            var entries = map.iterator();
            while (entries.next()) |entry| {
                map.gpa.free(entry.key_ptr.*);
                map.gpa.free(entry.value_ptr.string.data);
            }
            map.deinit();
        }

        fn run(gpa: Allocator) !void {
            var map: Map = .init(gpa);
            defer deinit(&map);
            var other: Map = .init(gpa);
            defer deinit(&other);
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
