//! What users were not allowed to do, for ACL LOG.
//!
//! The same thing again within a minute only counts on. The newest entry comes first.
//!
//! Allocation: an entry is one allocation, which holds its texts.

const std = @import("std");

const Allocator = std.mem.Allocator;

/// How long the same thing goes to the same entry.
const grouping_time_max_ms = 60_000;

pub const Reason = enum { command, key, channel, auth };

/// Where a command came from.
pub const Context = enum { toplevel, multi, lua };

/// The texts are only borrowed.
pub const Event = struct {
    reason: Reason,
    context: Context,
    username: []const u8,
    /// The command, the key or the channel.
    object: []const u8,
    /// The client as CLIENT INFO shows it.
    client: []const u8,
    time_ms: i64,
};

pub const Entry = struct {
    event: Event,
    count: u64,
    texts: []u8,

    fn isSame(self: *const Entry, event: *const Event) bool {
        return self.event.reason == event.reason and self.event.context == event.context and
            event.time_ms - self.event.time_ms <= grouping_time_max_ms and
            std.mem.eql(u8, self.event.username, event.username) and
            std.mem.eql(u8, self.event.object, event.object);
    }
};

pub const Log = struct {
    gpa: Allocator,
    /// The newest is the last one.
    entries: std.ArrayList(Entry) = .empty,
    /// How often each thing has happened since the start.
    denied_counts: std.EnumArray(Reason, u64) = .initFill(0),

    pub fn deinit(self: *Log) void {
        self.clear();
        self.entries.deinit(self.gpa);
        self.* = undefined;
    }

    pub fn clear(self: *Log) void {
        for (self.entries.items) |entry| self.gpa.free(entry.texts);
        self.entries.clearRetainingCapacity();
    }

    /// Of more than `entries_max`, the oldest go.
    pub fn add(self: *Log, event: Event, entries_max: usize) !void {
        self.denied_counts.getPtr(event.reason).* += 1;
        const parts = [_][]const u8{ event.username, event.object, event.client };
        const texts = try std.mem.concat(self.gpa, u8, &parts);
        errdefer self.gpa.free(texts);
        try self.entries.ensureUnusedCapacity(self.gpa, 1);

        var entry: Entry = .{ .event = event, .count = 1, .texts = texts };
        const object_end = event.username.len + event.object.len;
        entry.event.username = texts[0..event.username.len];
        entry.event.object = texts[event.username.len..object_end];
        entry.event.client = texts[object_end..];
        for (self.entries.items, 0..) |known, index| {
            if (!known.isSame(&event)) continue;
            entry.count += known.count;
            self.gpa.free(known.texts);
            _ = self.entries.orderedRemove(index);
            break;
        }
        self.entries.appendAssumeCapacity(entry);
        while (self.entries.items.len > entries_max) {
            self.gpa.free(self.entries.orderedRemove(0).texts);
        }
    }
};

test "the same thing within a minute is one entry, and the oldest go" {
    const testing = std.testing;
    var log: Log = .{ .gpa = testing.allocator };
    defer log.deinit();
    var event: Event = .{
        .reason = .key,
        .context = .toplevel,
        .username = "u",
        .object = "k",
        .client = "id=1",
        .time_ms = 0,
    };
    try log.add(event, 2);
    event.time_ms = grouping_time_max_ms;
    event.client = "id=2";
    try log.add(event, 2);
    try testing.expectEqual(1, log.entries.items.len);
    try testing.expectEqual(2, log.entries.items[0].count);
    try testing.expectEqualStrings("id=2", log.entries.items[0].event.client);

    event.time_ms = 2 * grouping_time_max_ms + 1;
    try log.add(event, 2);
    event.object = "other";
    try log.add(event, 2);
    try testing.expectEqual(2, log.entries.items.len);
    try testing.expectEqual(1, log.entries.items[0].count);
    try testing.expectEqualStrings("k", log.entries.items[0].event.object);
    try testing.expectEqualStrings("other", log.entries.items[1].event.object);
    try testing.expectEqual(4, log.denied_counts.get(.key));
}
