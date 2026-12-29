//! A stream: entries in the order of their IDs, and the groups of consumers that share them.
//!
//! A group hands out each entry once. Until a consumer has acknowledged it, the group remembers
//! who has it, even if the entry itself is gone meanwhile.
//!
//! Allocation: the allocator is the same in all calls. Names and entries are copied into it.

const std = @import("std");
const assert = std.debug.assert;
const IdMap = @import("id_map.zig").IdMap;
const Producers = @import("producers.zig").Producers;
const StreamId = @import("stream_id.zig").StreamId;

const Allocator = std.mem.Allocator;

/// The names and values of an entry in turn, in one piece: how many, and before each its length.
pub const Fields = struct {
    bytes: []const u8,

    const count_size = 4;
    const length_size = 4;

    pub fn init(gpa: Allocator, words: []const []const u8) Allocator.Error!Fields {
        var size: usize = count_size;
        for (words) |word| size += length_size + word.len;
        const bytes = try gpa.alloc(u8, size);
        std.mem.writeInt(u32, bytes[0..count_size], @intCast(words.len), .little);
        var end: usize = count_size;
        for (words) |word| {
            std.mem.writeInt(u32, bytes[end..][0..length_size], @intCast(word.len), .little);
            end += length_size;
            @memcpy(bytes[end..][0..word.len], word);
            end += word.len;
        }
        assert(end == size);
        return .{ .bytes = bytes };
    }

    pub fn deinit(self: Fields, gpa: Allocator) void {
        gpa.free(self.bytes);
    }

    pub fn count(self: Fields) u32 {
        return std.mem.readInt(u32, self.bytes[0..count_size], .little);
    }

    pub fn iterator(self: Fields) Iterator {
        return .{ .rest = self.bytes[count_size..] };
    }

    pub const Iterator = struct {
        rest: []const u8,

        pub fn next(self: *Iterator) ?[]const u8 {
            if (self.rest.len == 0) return null;
            const length = std.mem.readInt(u32, self.rest[0..length_size], .little);
            const word = self.rest[length_size..][0..length];
            self.rest = self.rest[length_size + word.len ..];
            return word;
        }
    };
};

pub const Consumer = struct {
    name: []const u8,
    /// When it has last asked for entries, in Unix milliseconds.
    seen_at_ms: i64,
    /// When it has last got one. Null if never.
    active_at_ms: ?i64 = null,
    /// How many entries it has and has not acknowledged.
    pending_count: u64 = 0,

    fn destroy(self: *Consumer, gpa: Allocator) void {
        gpa.free(self.name);
        gpa.destroy(self);
    }
};

/// An entry that a consumer has and has not acknowledged.
pub const Pending = struct {
    consumer: *Consumer,
    delivered_at_ms: i64,
    delivery_count: u64,
};

pub const Group = struct {
    name: []const u8,
    /// Every entry up to this one has gone to a consumer, or never will.
    last_id: StreamId,
    /// Which one that is, counted from the first that was ever added. Null if nobody knows.
    read_count: ?u64,
    consumers: Named(Consumer) = .empty,
    pending: IdMap(Pending) = .empty,

    fn destroy(self: *Group, gpa: Allocator) void {
        for (self.consumers.items()) |consumer| consumer.destroy(gpa);
        self.consumers.deinit(gpa);
        self.pending.deinit(gpa);
        gpa.free(self.name);
        gpa.destroy(self);
    }

    pub fn addConsumer(self: *Group, gpa: Allocator, name: []const u8, now_ms: i64) !*Consumer {
        try self.consumers.ensureUnusedCapacity(gpa);
        const consumer = try gpa.create(Consumer);
        errdefer gpa.destroy(consumer);
        consumer.* = .{ .name = try gpa.dupe(u8, name), .seen_at_ms = now_ms };
        self.consumers.addAssumeCapacity(consumer);
        return consumer;
    }

    /// Nobody has the entries of the consumer after that.
    pub fn removeConsumer(self: *Group, gpa: Allocator, name: []const u8) void {
        const consumer = self.consumers.remove(name).?;
        var it = self.pending.all();
        while (consumer.pending_count > 0) {
            const pending = it.next().?;
            if (pending.item.consumer != consumer) continue;
            _ = self.acknowledge(gpa, pending.id);
            it = self.pending.range(pending.id, .max, .ascending);
        }
        consumer.destroy(gpa);
    }

    /// Give an entry to a consumer, which another one may have had.
    pub fn assign(self: *Group, gpa: Allocator, id: StreamId, delivery: Pending) !void {
        if (self.pending.get(id)) |pending| {
            pending.consumer.pending_count -= 1;
            pending.* = delivery;
        } else {
            try self.pending.put(gpa, id, delivery);
        }
        delivery.consumer.pending_count += 1;
    }

    /// Returns false if nobody has the entry.
    pub fn acknowledge(self: *Group, gpa: Allocator, id: StreamId) bool {
        const pending = self.pending.remove(gpa, id) orelse return false;
        pending.consumer.pending_count -= 1;
        return true;
    }

    /// The next `delivered_count` entries, up to the one with `id`, have gone to a consumer.
    pub fn advance(self: *Group, stream: *const Stream, id: StreamId, delivered_count: u64) void {
        assert(self.last_id.isBefore(id));
        // The count goes on if none that was to come has been deleted
        const is_complete = !self.last_id.isBefore(stream.deleted_id_max);
        if (self.read_count != null and is_complete) {
            self.read_count.? +|= delivered_count;
        } else {
            self.read_count = stream.countUpTo(id);
        }
        self.last_id = id;
    }

    /// How many entries wait for a consumer.
    pub fn lag(self: *const Group, stream: *const Stream) usize {
        return stream.after(self.last_id).count(std.math.maxInt(usize));
    }
};

/// What becomes of groups that have an entry when it is deleted.
pub const References = enum {
    /// They go on having it.
    keepref,
    /// They forget it.
    delref,
    /// It stays, unless every group has read it and has it no more.
    acked,
};

pub const Trim = struct {
    rule: union(enum) {
        /// So many of the latest entries stay.
        count_max: u64,
        /// Every entry from this one on stays.
        first_id: StreamId,
    },
    /// No more than that are removed.
    limit: u64 = std.math.maxInt(u64),
    references: References = .keepref,
};

pub const Stream = struct {
    entries: IdMap(Fields) = .empty,
    /// The highest ID that an entry has ever had. Every new one is higher.
    last_id: StreamId = .min,
    /// The highest ID of an entry that a client has deleted. Those that were trimmed do not count.
    deleted_id_max: StreamId = .min,
    /// How many entries were ever added.
    added_count: u64 = 0,
    groups: Named(Group) = .empty,
    producers: Producers = .{},

    pub const empty: Stream = .{};

    pub fn deinit(self: *Stream, gpa: Allocator) void {
        var it = self.entries.all();
        while (it.next()) |entry| entry.item.deinit(gpa);
        self.entries.deinit(gpa);
        for (self.groups.items()) |group| group.destroy(gpa);
        self.groups.deinit(gpa);
        self.producers.deinit(gpa);
        self.* = undefined;
    }

    /// The ID that an entry gets now. Null if there is none left.
    pub fn nextId(self: *const Stream, now_ms: u64) ?StreamId {
        if (now_ms > self.last_id.ms) return .{ .ms = now_ms, .seq = 0 };
        return self.last_id.next();
    }

    /// `id` has to be higher than `last_id`.
    pub fn add(self: *Stream, gpa: Allocator, id: StreamId, words: []const []const u8) !void {
        assert(self.last_id.isBefore(id));
        try self.insert(gpa, id, words);
    }

    /// Add an entry with any ID that is not there yet, which only a snapshot may do.
    pub fn insert(self: *Stream, gpa: Allocator, id: StreamId, words: []const []const u8) !void {
        const fields: Fields = try .init(gpa, words);
        errdefer fields.deinit(gpa);
        try self.entries.put(gpa, id, fields);
        if (self.last_id.isBefore(id)) self.last_id = id;
        self.added_count +|= 1;
    }

    /// Delete an entry for a client. Returns false if there is no such entry.
    pub fn delete(self: *Stream, gpa: Allocator, id: StreamId) bool {
        const fields = self.entries.remove(gpa, id) orelse return false;
        fields.deinit(gpa);
        if (self.deleted_id_max.isBefore(id)) self.deleted_id_max = id;
        return true;
    }

    /// Whether a group has yet to read an entry, or somebody has it.
    pub fn isReferenced(self: *const Stream, id: StreamId) bool {
        for (self.groups.items()) |group| {
            if (group.last_id.isBefore(id) or group.pending.get(id) != null) return true;
        }
        return false;
    }

    /// Let all groups forget an entry.
    pub fn removeReferences(self: *Stream, gpa: Allocator, id: StreamId) void {
        for (self.groups.items()) |group| _ = group.acknowledge(gpa, id);
    }

    /// Remove the oldest entries. Returns how many.
    pub fn trim(self: *Stream, gpa: Allocator, options: Trim) u64 {
        var trimmed_count: u64 = 0;
        var start: StreamId = .min;
        while (trimmed_count < options.limit) {
            var it = self.entries.range(start, .max, .ascending);
            const entry = it.next() orelse break;
            const is_done = switch (options.rule) {
                .count_max => |count_max| self.entries.count() <= count_max,
                .first_id => |first_id| !entry.id.isBefore(first_id),
            };
            if (is_done) break;
            start = entry.id;
            if (options.references == .acked and self.isReferenced(entry.id)) {
                start = entry.id.next() orelse break;
                continue;
            }
            self.entries.remove(gpa, entry.id).?.deinit(gpa);
            if (options.references == .delref) self.removeReferences(gpa, entry.id);
            trimmed_count += 1;
        }
        return trimmed_count;
    }

    /// The entries that came after `id`.
    pub fn after(self: *const Stream, id: StreamId) IdMap(Fields).Range {
        // Nothing comes after the last ID that there can be: from it to the first one is nothing
        const start = id.next() orelse return self.entries.range(.max, .min, .ascending);
        return self.entries.range(start, .max, .ascending);
    }

    /// Which entry `id` is, counted from the first that was ever added. Null if that is not known,
    /// because of what has gone since.
    pub fn countUpTo(self: *const Stream, id: StreamId) ?u64 {
        if (id.isBefore(self.deleted_id_max)) return null;
        const first = self.entries.first() orelse return self.added_count;
        if (id.isBefore(first.id)) return null;
        return self.added_count -| self.after(id).count(std.math.maxInt(usize));
    }

    pub fn addGroup(self: *Stream, gpa: Allocator, name: []const u8, last_id: StreamId) !*Group {
        try self.groups.ensureUnusedCapacity(gpa);
        const group = try gpa.create(Group);
        errdefer gpa.destroy(group);
        group.* = .{ .name = try gpa.dupe(u8, name), .last_id = last_id, .read_count = null };
        self.groups.addAssumeCapacity(group);
        return group;
    }

    /// Returns false if there is no such group.
    pub fn removeGroup(self: *Stream, gpa: Allocator, name: []const u8) bool {
        const group = self.groups.remove(name) orelse return false;
        group.destroy(gpa);
        return true;
    }
};

/// Things in the order of their names, no two with the same. Each stays where it is in memory.
pub fn Named(comptime T: type) type {
    return struct {
        const Self = @This();

        list: std.ArrayList(*T) = .empty,

        pub const empty: Self = .{};

        fn deinit(self: *Self, gpa: Allocator) void {
            self.list.deinit(gpa);
        }

        pub fn items(self: *const Self) []const *T {
            return self.list.items;
        }

        pub fn get(self: *const Self, name: []const u8) ?*T {
            const index = self.findFrom(name);
            if (index == self.list.items.len) return null;
            const item = self.list.items[index];
            return if (std.mem.eql(u8, item.name, name)) item else null;
        }

        /// The place of the first name that is not before `name`.
        fn findFrom(self: *const Self, name: []const u8) usize {
            return std.sort.lowerBound(*T, self.list.items, name, compareName);
        }

        fn compareName(name: []const u8, item: *T) std.math.Order {
            return std.mem.order(u8, name, item.name);
        }

        fn ensureUnusedCapacity(self: *Self, gpa: Allocator) Allocator.Error!void {
            try self.list.ensureUnusedCapacity(gpa, 1);
        }

        fn addAssumeCapacity(self: *Self, item: *T) void {
            assert(self.get(item.name) == null);
            self.list.insertAssumeCapacity(self.findFrom(item.name), item);
        }

        fn remove(self: *Self, name: []const u8) ?*T {
            _ = self.get(name) orelse return null;
            return self.list.orderedRemove(self.findFrom(name));
        }
    };
}
