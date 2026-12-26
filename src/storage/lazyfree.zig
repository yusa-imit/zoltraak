//! Frees what a command has taken out of a database, so that the command need not wait for it.
//!
//! Allocation: the queue, and all that is in it, was made with `gpa`.

const std = @import("std");
const memory = @import("memory.zig");
const KeyMap = @import("key_map.zig").KeyMap;

const Allocator = std.mem.Allocator;
const Value = memory.Value;

/// What nobody else has any more.
pub const Garbage = union(enum) {
    value: Value,
    /// All keys of a database, with their values.
    keys: KeyMap.Map,

    /// Returns the number of values.
    fn free(self: *Garbage, gpa: Allocator) u64 {
        switch (self.*) {
            .value => |*value| {
                value.deinit(gpa);
                return 1;
            },
            .keys => |*keys| {
                defer keys.deinit();
                var it = keys.iterator();
                while (it.next()) |entry| {
                    gpa.free(entry.key_ptr.*);
                    entry.value_ptr.deinit(gpa);
                }
                return keys.count();
            },
        }
    }

    fn count(self: *const Garbage) usize {
        return if (self.* == .keys) self.keys.count() else 1;
    }
};

pub const LazyFreeTask = struct {
    gpa: Allocator,
    io: std.Io,
    mutex: std.Io.Mutex = .init,
    cond: std.Io.Condition = .init,
    queue: std.ArrayList(Garbage) = .empty,
    thread: ?std.Thread = null,
    running: std.atomic.Value(bool) = .init(false),
    /// The number of values that it still has to free, and of those that it has freed.
    pending_count: std.atomic.Value(usize) = .init(0),
    freed_count: std.atomic.Value(u64) = .init(0),

    pub fn init(gpa: Allocator, io: std.Io) !LazyFreeTask {
        return .{ .gpa = gpa, .io = io };
    }

    /// The task must not move from here on.
    pub fn start(self: *LazyFreeTask) !void {
        self.running.store(true, .release);
        self.thread = try std.Thread.spawn(.{}, run, .{self});
    }

    pub fn deinit(self: *LazyFreeTask) void {
        {
            // Under the mutex, so that the thread cannot miss the signal between its look at
            // `running` and its wait
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            self.running.store(false, .release);
        }
        self.cond.signal(self.io);
        if (self.thread) |thread| thread.join();
        for (self.queue.items) |*garbage| _ = garbage.free(self.gpa);
        self.queue.deinit(self.gpa);
    }

    /// Free it soon. If there is no memory to note it, free it now.
    pub fn submit(self: *LazyFreeTask, garbage: Garbage) void {
        var owned = garbage;
        _ = self.pending_count.fetchAdd(owned.count(), .monotonic);
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.queue.append(self.gpa, owned) catch return self.free(&owned);
        self.cond.signal(self.io);
    }

    fn run(self: *LazyFreeTask) void {
        while (self.running.load(.acquire)) {
            var batch = self.waitForBatch();
            defer batch.deinit(self.gpa);
            for (batch.items) |*garbage| self.free(garbage);
        }
    }

    fn waitForBatch(self: *LazyFreeTask) std.ArrayList(Garbage) {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        while (self.queue.items.len == 0 and self.running.load(.acquire)) {
            self.cond.waitUncancelable(self.io, &self.mutex);
        }
        defer self.queue = .empty;
        return self.queue;
    }

    fn free(self: *LazyFreeTask, garbage: *Garbage) void {
        const count = garbage.free(self.gpa);
        _ = self.freed_count.fetchAdd(count, .monotonic);
        _ = self.pending_count.fetchSub(count, .monotonic);
    }

    pub fn getPendingCount(self: *LazyFreeTask) usize {
        return self.pending_count.load(.monotonic);
    }

    pub fn getFreedCount(self: *LazyFreeTask) u64 {
        return self.freed_count.load(.monotonic);
    }
};

test "what waits in the queue is freed, by the thread or at the end" {
    const gpa = std.testing.allocator;
    for ([_]bool{ true, false }) |has_thread| {
        var task = try LazyFreeTask.init(gpa, std.testing.io);
        defer task.deinit();
        if (has_thread) try task.start();
        const text = try gpa.dupe(u8, "text");
        task.submit(.{ .value = .{ .string = .{ .data = text, .expires_at = null } } });
        var keys: KeyMap.Map = .init(gpa);
        for ([_][]const u8{ "a", "b" }) |name| {
            const data = try gpa.dupe(u8, "text");
            const key = try gpa.dupe(u8, name);
            try keys.putNoClobber(key, .{ .string = .{ .data = data, .expires_at = null } });
        }
        task.submit(.{ .keys = keys });
        if (!has_thread) try std.testing.expectEqual(3, task.getPendingCount());
        while (has_thread and task.getFreedCount() < 3) try std.Thread.yield();
    }
}
