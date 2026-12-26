//! Counts the memory that a server has taken, which INFO shows and `maxmemory` limits.
//!
//! It counts what pieces take from the heap, not what was asked for: small ones go by steps of 16
//! bytes, and large ones by whole pages. The process has more than that, for its code and stacks
//! and for pieces that are free but cannot be given back.
//!
//! Any task may use the allocator. Threads count apart, because they would hold each other up at
//! one counter, and whoever asks for the number adds them up.
//!
//! Allocation: hands out the memory of `parent`.

const std = @import("std");
const builtin = @import("builtin");
const assert = std.debug.assert;
const numbers = @import("../utils/numbers.zig");

const Alignment = std.mem.Alignment;
const Allocator = std.mem.Allocator;
const Atomic = std.atomic.Value;

/// Longer pieces are pages of their own.
const small_max = 128 * 1024;
const small_min = 32;
const small_step = 16;

const page_size = std.heap.page_size_min;

/// A piece so large counts for the peak at once. Others wait until somebody notes it.
const large_min = 1024 * 1024;

const counters_count = 16;

/// Which counter is for this thread. More threads than counters share them.
threadlocal var own_counter: ?u8 = null;
var threads_count: Atomic(u8) = .init(0);

fn ownCounter() u8 {
    return own_counter orelse {
        const number = threads_count.fetchAdd(1, .monotonic) % counters_count;
        own_counter = number;
        return number;
    };
}

pub const CountedMemory = struct {
    parent: Allocator,
    /// One may be below zero, when its thread frees what another one took.
    counters: [counters_count]Counter = @splat(.{}),
    peak_bytes: Atomic(u64) = .init(0),

    /// Has a cache line of its own.
    const Counter = struct {
        bytes: Atomic(i64) align(std.atomic.cache_line) = .init(0),
    };

    pub fn allocator(self: *CountedMemory) Allocator {
        return .{ .ptr = self, .vtable = &.{
            .alloc = alloc,
            .resize = resize,
            .remap = remap,
            .free = free,
        } };
    }

    pub fn used(self: *const CountedMemory) u64 {
        var sum: i64 = 0;
        for (&self.counters) |*counter| sum += counter.bytes.load(.monotonic);
        return @intCast(@max(0, sum));
    }

    /// The most that it has been when somebody called `notePeak`.
    pub fn peak(self: *const CountedMemory) u64 {
        return self.peak_bytes.load(.monotonic);
    }

    pub fn notePeak(self: *CountedMemory) void {
        _ = self.peak_bytes.fetchMax(self.used(), .monotonic);
    }

    fn change(self: *CountedMemory, bytes_before: u64, bytes_after: u64) void {
        if (bytes_before == bytes_after) return;
        const difference = @as(i64, @intCast(bytes_after)) - @as(i64, @intCast(bytes_before));
        _ = self.counters[ownCounter()].bytes.fetchAdd(difference, .monotonic);
        if (difference >= large_min) self.notePeak();
    }

    fn alloc(context: *anyopaque, len: usize, alignment: Alignment, address: usize) ?[*]u8 {
        const self: *CountedMemory = @ptrCast(@alignCast(context));
        const bytes = self.parent.rawAlloc(len, alignment, address) orelse return null;
        self.change(0, sizeOf(len, alignment));
        return bytes;
    }

    fn resize(
        context: *anyopaque,
        bytes: []u8,
        alignment: Alignment,
        len: usize,
        address: usize,
    ) bool {
        const self: *CountedMemory = @ptrCast(@alignCast(context));
        if (!self.parent.rawResize(bytes, alignment, len, address)) return false;
        self.change(sizeOf(bytes.len, alignment), sizeOf(len, alignment));
        return true;
    }

    fn remap(
        context: *anyopaque,
        bytes: []u8,
        alignment: Alignment,
        len: usize,
        address: usize,
    ) ?[*]u8 {
        const self: *CountedMemory = @ptrCast(@alignCast(context));
        const len_before = bytes.len;
        const moved = self.parent.rawRemap(bytes, alignment, len, address) orelse return null;
        self.change(sizeOf(len_before, alignment), sizeOf(len, alignment));
        return moved;
    }

    fn free(context: *anyopaque, bytes: []u8, alignment: Alignment, address: usize) void {
        const self: *CountedMemory = @ptrCast(@alignCast(context));
        const len = bytes.len;
        self.parent.rawFree(bytes, alignment, address);
        self.change(sizeOf(len, alignment), 0);
    }
};

/// How much memory a piece of `len` bytes takes from the heap of a C library, which notes its
/// length beside it.
pub fn sizeOf(len: usize, alignment: Alignment) u64 {
    assert(len > 0);
    const least = @max(len, alignment.toByteUnits()) + @sizeOf(usize);
    const step: u64 = if (least <= small_max) small_step else page_size;
    return @max(small_min, std.mem.alignForward(u64, least, step));
}

/// How much memory of the machine the process has, or null if the system does not say.
pub fn residentBytes(io: std.Io) ?u64 {
    if (builtin.os.tag != .linux) return null;
    var buf: [256]u8 = undefined;
    const file = std.Io.Dir.openFileAbsolute(io, "/proc/self/statm", .{}) catch return null;
    defer file.close(io);
    const len = file.readStreaming(io, &.{&buf}) catch return null;
    // The size of the whole process, and the part of it that is in memory, both in pages
    var words = std.mem.tokenizeScalar(u8, buf[0..len], ' ');
    _ = words.next() orelse return null;
    const pages = numbers.parseCount(words.next() orelse return null) catch return null;
    return pages * std.heap.pageSize();
}

test "what is taken counts until it is given back, in the sizes that there are" {
    var counted: CountedMemory = .{ .parent = std.testing.allocator };
    const gpa = counted.allocator();
    const small = try gpa.alloc(u8, 100);
    try std.testing.expectEqual(112, counted.used());
    const large = try gpa.alloc(u8, small_max);
    const large_size = std.mem.alignForward(u64, small_max + 1, page_size);
    try std.testing.expectEqual(112 + large_size, counted.used());
    gpa.free(large);
    try std.testing.expectEqual(112, counted.used());

    var list: std.ArrayList(u8) = .empty;
    for (0..100_000) |_| try list.append(gpa, 0);
    try std.testing.expect(counted.used() >= 100_112);
    counted.notePeak();
    list.deinit(gpa);
    try std.testing.expectEqual(112, counted.used());
    try std.testing.expect(counted.peak() >= 100_112);
    gpa.free(small);
    try std.testing.expectEqual(0, counted.used());
}
