//! Who has lately added what to a stream, so that a message that comes twice is added once.
//!
//! A producer that got no answer sends the message again, with the same name for it. The stream
//! remembers such names for a while, and for each producer only the latest.
//!
//! Allocation: the allocator is the same in all calls. Names are copied into it.

const std = @import("std");
const Marks = @import("../utils/map_marks.zig").Marks;
const StreamId = @import("stream_id.zig").StreamId;

const Allocator = std.mem.Allocator;
const assert = std.debug.assert;

pub const duration_max_s = 86_400;
pub const count_limit = 10_000;

pub const Producers = struct {
    /// For how long a message is remembered.
    duration_s: u32 = 100,
    /// How many messages of one producer are remembered.
    count_max: u32 = 100,
    all: std.StringHashMapUnmanaged(Producer) = .empty,
    added_count: u64 = 0,
    duplicates_count: u64 = 0,

    pub const Record = struct { message: []const u8, entry_id: StreamId, added_at_ms: i64 };

    const Producer = struct {
        entries: std.StringHashMapUnmanaged(StreamId) = .empty,
        marks: Marks = .{},
        /// The oldest first. The messages are the keys of `entries`.
        records: std.Deque(Record) = .empty,

        fn deinit(self: *Producer, gpa: Allocator) void {
            var it = self.records.iterator();
            while (it.next()) |record| gpa.free(record.message);
            self.records.deinit(gpa);
            self.entries.deinit(gpa);
        }

        fn forgetOldest(self: *Producer, gpa: Allocator) void {
            const oldest = self.records.popFront().?;
            const is_removed = self.entries.remove(oldest.message);
            assert(is_removed);
            self.marks.noteRemoval(&self.entries, oldest.message);
            gpa.free(oldest.message);
        }

        fn forgetBefore(self: *Producer, gpa: Allocator, time_ms: i64) void {
            while (self.records.front()) |oldest| {
                if (oldest.added_at_ms > time_ms) return;
                self.forgetOldest(gpa);
            }
        }
    };

    pub fn deinit(self: *Producers, gpa: Allocator) void {
        self.clear(gpa);
        self.all.deinit(gpa);
    }

    /// Whether any message was ever added with a name, or the limits are not those of a new stream.
    pub fn isUsed(self: *const Producers) bool {
        const new: Producers = .{};
        return self.added_count > 0 or self.duration_s != new.duration_s or
            self.count_max != new.count_max;
    }

    fn clear(self: *Producers, gpa: Allocator) void {
        var it = self.all.iterator();
        while (it.next()) |entry| {
            entry.value_ptr.deinit(gpa);
            gpa.free(entry.key_ptr.*);
        }
        self.all.clearRetainingCapacity();
    }

    /// What was added at this time or before is forgotten now.
    fn forgottenAt(self: *const Producers, now_ms: i64) i64 {
        return now_ms - @as(i64, self.duration_s) * 1000;
    }

    /// Other limits than before make the stream forget everything.
    pub fn configure(self: *Producers, gpa: Allocator, duration_s: u32, count_max: u32) void {
        if (duration_s == self.duration_s and count_max == self.count_max) return;
        self.duration_s = duration_s;
        self.count_max = count_max;
        self.clear(gpa);
    }

    /// The entry that the stream got for a message, or null if it does not know the message.
    pub fn find(
        self: *Producers,
        gpa: Allocator,
        name: []const u8,
        message: []const u8,
        now_ms: i64,
    ) ?StreamId {
        const producer = self.all.getPtr(name) orelse return null;
        producer.forgetBefore(gpa, self.forgottenAt(now_ms));
        return producer.entries.get(message);
    }

    /// `message` is one that `find` does not know.
    pub fn remember(self: *Producers, gpa: Allocator, name: []const u8, record: Record) !void {
        if (!self.all.contains(name)) {
            self.removeIdle(gpa, record.added_at_ms);
            const owned = try gpa.dupe(u8, name);
            errdefer gpa.free(owned);
            try self.all.putNoClobber(gpa, owned, .{});
        }
        const producer = self.all.getPtr(name).?;
        while (producer.records.len >= self.count_max) producer.forgetOldest(gpa);
        try producer.records.ensureUnusedCapacity(gpa, 1);
        try producer.marks.prepareToAdd(gpa, &producer.entries);
        var owned = record;
        owned.message = try gpa.dupe(u8, record.message);
        producer.records.pushBackAssumeCapacity(owned);
        producer.entries.putAssumeCapacityNoClobber(owned.message, record.entry_id);
        self.added_count +|= 1;
    }

    /// Forget those of whom no message is left, because producers come and go with their processes.
    fn removeIdle(self: *Producers, gpa: Allocator, now_ms: i64) void {
        const time_ms = self.forgottenAt(now_ms);
        // To remove a key moves no other one, so the search goes on where it is
        var it = self.all.iterator();
        while (it.next()) |entry| {
            const latest = entry.value_ptr.records.back();
            if (latest != null and latest.?.added_at_ms > time_ms) continue;
            entry.value_ptr.deinit(gpa);
            const name = entry.key_ptr.*;
            self.all.removeByPtr(entry.key_ptr);
            gpa.free(name);
        }
    }

    /// How many producers and messages the stream knows now.
    pub fn counts(self: *const Producers, now_ms: i64) struct { producers: u64, messages: u64 } {
        const time_ms = self.forgottenAt(now_ms);
        var producers_count: u64 = 0;
        var messages_count: u64 = 0;
        var it = self.all.valueIterator();
        while (it.next()) |producer| {
            var known_count: u64 = 0;
            var records = producer.records.iterator();
            while (records.next()) |record| {
                if (record.added_at_ms > time_ms) known_count += 1;
            }
            producers_count += @intFromBool(known_count > 0);
            messages_count += known_count;
        }
        return .{ .producers = producers_count, .messages = messages_count };
    }
};

const testing = std.testing;

test "a producer is remembered for a while, and only for its latest messages" {
    const gpa = testing.allocator;
    var producers: Producers = .{ .duration_s = 10, .count_max = 2 };
    defer producers.deinit(gpa);
    for ([_][]const u8{ "m1", "m2", "m3" }, 1..) |message, ms| {
        try testing.expectEqual(null, producers.find(gpa, "a", message, 0));
        const id: StreamId = .{ .ms = ms, .seq = 0 };
        const record: Producers.Record = .{ .message = message, .entry_id = id, .added_at_ms = 0 };
        try producers.remember(gpa, "a", record);
    }
    try testing.expectEqual(null, producers.find(gpa, "a", "m1", 9_999));
    try testing.expectEqual(2, producers.find(gpa, "a", "m2", 9_999).?.ms);
    try testing.expectEqual(null, producers.find(gpa, "b", "m2", 9_999));
    try testing.expectEqual(2, producers.counts(9_999).messages);
    try testing.expectEqual(0, producers.counts(10_000).producers);

    // Who is new takes the place of who has gone
    const id: StreamId = .{ .ms = 9, .seq = 0 };
    const record: Producers.Record = .{ .message = "m", .entry_id = id, .added_at_ms = 10_000 };
    try producers.remember(gpa, "b", record);
    try testing.expectEqual(1, producers.all.count());
    producers.configure(gpa, 10, 2);
    try testing.expectEqual(9, producers.find(gpa, "b", "m", 10_001).?.ms);
    producers.configure(gpa, 20, 2);
    try testing.expectEqual(null, producers.find(gpa, "b", "m", 10_001));
}
