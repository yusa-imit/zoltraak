//! What a database does when it has many keys.

const std = @import("std");
const zoltraak = @import("zoltraak");

const Allocator = std.mem.Allocator;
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
        try storage.set(try std.fmt.bufPrint(&name_buf, "{d}", .{index}), "value", null);
    }
    // Everybody waits while keys move, and all that move together go into one new block
    const key_size = @sizeOf(zoltraak.key_map.Map.Places.KV);
    try testing.expect(largest.len < 4096 * key_size);
    try testing.expectEqual(count, storage.data.count());
    for (0..count) |index| {
        const name = try std.fmt.bufPrint(&name_buf, "{d}", .{index});
        try testing.expectEqualStrings("value", storage.get(name).?);
    }
}
