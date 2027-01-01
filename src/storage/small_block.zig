//! One block of memory for all that a small collection has. It costs the collection one pointer.
//!
//! The block begins with its own size. The rest is up to the collection. Sizes here count the head.
//!
//! Allocation: the allocator is the same in all calls.

const std = @import("std");
const assert = std.debug.assert;

const Allocator = std.mem.Allocator;

pub const SmallBlock = struct {
    /// Null if there is no block yet.
    bytes: ?[*]u8 = null,

    pub const empty: SmallBlock = .{};

    /// Here the size stands, in units of 8 bytes.
    pub const head_len = 2;
    pub const size_max = std.math.maxInt(u16) * 8;

    pub fn deinit(self: *SmallBlock, gpa: Allocator) void {
        if (self.bytes) |bytes| gpa.free(bytes[0..self.capacity()]);
        self.* = undefined;
    }

    /// A block that holds `size` bytes, and no more than `most` if it need not.
    pub fn init(gpa: Allocator, size: usize, most: usize) Allocator.Error!SmallBlock {
        const bytes = try gpa.alloc(u8, capacityFor(size, most));
        setCapacity(bytes);
        return .{ .bytes = bytes.ptr };
    }

    fn setCapacity(bytes: []u8) void {
        std.mem.writeInt(u16, bytes[0..head_len], @intCast(bytes.len / 8), .native);
    }

    /// The bytes of a block that is there, without its head.
    pub fn rest(self: *const SmallBlock) []u8 {
        return self.bytes.?[head_len..self.capacity()];
    }

    pub fn capacity(self: *const SmallBlock) usize {
        const bytes = self.bytes orelse return 0;
        return 8 * @as(usize, std.mem.readInt(u16, bytes[0..head_len], .native));
    }

    /// Whether another block would be less than half as large. Only `size` bytes of this one count.
    pub fn isTooLarge(self: *const SmallBlock, size: usize) bool {
        return self.capacity() > 2 * capacityFor(size, size_max);
    }

    /// An allocator has steps of 16 bytes, and needs 8 for itself. A larger block has room for an
    /// eighth more, as it takes a while to go to another one.
    fn capacityFor(size: usize, most: usize) usize {
        const wanted = if (size < 256) size else @max(size, @min(most, size + size / 8));
        assert(wanted <= size_max);
        return @min(size_max, @max(24, std.mem.alignForward(usize, wanted + 8, 16) - 8));
    }
};

const testing = std.testing;

test "a block is as large as it says, and has some room for more" {
    const gpa = testing.allocator;
    try testing.expectEqual(0, (SmallBlock{}).capacity());
    for ([_][3]usize{
        .{ 1, 4096, 24 },
        .{ 24, 4096, 24 },
        .{ 25, 4096, 40 },
        .{ 255, 4096, 264 },
        .{ 256, 4096, 296 },
        .{ 4000, 4096, 4104 },
        .{ 4096, 4096, 4104 },
        .{ 5000, 4096, 5000 },
        .{ SmallBlock.size_max, SmallBlock.size_max, SmallBlock.size_max },
    }) |case| {
        const size, const most, const expected = case;
        var block: SmallBlock = try .init(gpa, size, most);
        defer block.deinit(gpa);
        try testing.expectEqual(expected, block.capacity());
        try testing.expectEqual(expected - SmallBlock.head_len, block.rest().len);
        @memset(block.rest(), 0xFF);
        try testing.expectEqual(expected, block.capacity());
        try testing.expect(!block.isTooLarge(size));
        try testing.expectEqual(expected > 48, block.isTooLarge(8));
    }
}
