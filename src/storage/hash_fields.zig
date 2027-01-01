//! The fields of a hash, each of which may expire by itself (HEXPIRE).
//!
//! A field that has expired is not there. Every way to a field asks for the time, so that no
//! command can forget it. `KeyMap` drops such fields when it finds their hash, except on a replica
//! that reads for its own client: there they stay until the primary has dealt with them.
//!
//! The fields are in the order in which they came. If there are many, one that goes leaves its
//! place to the last one, because to move all others would take long.
//!
//! Allocation: names and values are copies, made with the allocator of the map.

const std = @import("std");
const assert = std.debug.assert;

const Allocator = std.mem.Allocator;

pub const HashFields = struct {
    gpa: Allocator,
    map: Map = .empty,
    /// No field expires before this. Null if none expires at all.
    expires_from_ms: ?i64 = null,

    const Map = std.StringArrayHashMapUnmanaged(Field);

    /// So many can move without anybody noticing.
    const moved_max = 512;

    pub const Field = struct {
        data: []const u8,
        expires_at: ?i64,

        fn hasExpired(self: Field, now_ms: i64) bool {
            const expires_at = self.expires_at orelse return false;
            return expires_at <= now_ms;
        }
    };

    /// What becomes of the expiry of a field that gets a value.
    pub const Expiry = union(enum) {
        /// A field that is new has none.
        keep,
        at_ms: ?i64,
    };

    pub fn init(gpa: Allocator) HashFields {
        return .{ .gpa = gpa };
    }

    /// It frees with its own allocator, like all that it does.
    pub fn deinit(self: *HashFields, _: Allocator) void {
        for (self.map.keys(), self.map.values()) |name, field| self.freeEntry(name, field.data);
        self.map.deinit(self.gpa);
        self.* = undefined;
    }

    fn freeEntry(self: *HashFields, name: []const u8, data: []const u8) void {
        self.gpa.free(name);
        self.gpa.free(data);
    }

    pub fn clone(self: *const HashFields, gpa: Allocator, now_ms: i64) !HashFields {
        var copy = HashFields.init(gpa);
        errdefer copy.deinit(gpa);
        var it = self.iterator(now_ms);
        while (it.next()) |entry| {
            const expiry: Expiry = .{ .at_ms = entry.field.expires_at };
            _ = try copy.put(entry.name, entry.field.data, expiry, now_ms);
        }
        return copy;
    }

    pub fn get(self: *const HashFields, name: []const u8, now_ms: i64) ?Field {
        const field = self.map.get(name) orelse return null;
        return if (field.hasExpired(now_ms)) null else field;
    }

    pub fn contains(self: *const HashFields, name: []const u8, now_ms: i64) bool {
        return self.get(name, now_ms) != null;
    }

    pub fn count(self: *const HashFields, now_ms: i64) usize {
        if (!self.mayHaveExpired(now_ms)) return self.map.count();
        var it = self.iterator(now_ms);
        var result: usize = 0;
        while (it.next()) |_| result += 1;
        return result;
    }

    /// How many fields take up memory, whether they have expired or not.
    pub fn storedCount(self: *const HashFields) usize {
        return self.map.count();
    }

    pub fn iterator(self: *const HashFields, now_ms: i64) Iterator {
        return .{ .fields = self, .now_ms = now_ms };
    }

    /// A change of the fields ends its life.
    pub const Iterator = struct {
        fields: *const HashFields,
        index: usize = 0,
        now_ms: i64,

        pub fn next(self: *Iterator) ?Entry {
            while (self.index < self.fields.storedCount()) {
                const entry = self.fields.at(self.index);
                self.index += 1;
                if (!entry.field.hasExpired(self.now_ms)) return entry;
            }
            return null;
        }
    };

    pub const Entry = struct { name: []const u8, field: Field };

    /// All fields that are there. The names and values are not copies.
    pub fn list(self: *const HashFields, arena: Allocator, now_ms: i64) ![]const Entry {
        var entries: std.ArrayList(Entry) = .empty;
        var it = self.iterator(now_ms);
        while (it.next()) |entry| try entries.append(arena, entry);
        return entries.items;
    }

    /// One of the stored fields, which may have expired.
    pub fn at(self: *const HashFields, index: usize) Entry {
        return .{ .name = self.map.keys()[index], .field = self.map.values()[index] };
    }

    /// Copy a field into the hash. Returns whether it is new.
    pub fn put(
        self: *HashFields,
        name: []const u8,
        data: []const u8,
        expiry: Expiry,
        now_ms: i64,
    ) !bool {
        const gpa = self.gpa;
        const data_owned = try gpa.dupe(u8, data);
        errdefer gpa.free(data_owned);
        const old = self.get(name, now_ms);
        const field: Field = .{ .data = data_owned, .expires_at = switch (expiry) {
            .keep => if (old) |field| field.expires_at else null,
            .at_ms => |at_ms| at_ms,
        } };
        if (self.map.getPtr(name)) |place| {
            gpa.free(place.data);
            place.* = field;
        } else {
            const name_owned = try gpa.dupe(u8, name);
            errdefer gpa.free(name_owned);
            try self.map.putNoClobber(gpa, name_owned, field);
        }
        self.noteExpiry(field.expires_at);
        return old == null;
    }

    /// Set when a field expires, or that it does not. Returns whether it is there.
    pub fn expire(self: *HashFields, name: []const u8, at_ms: ?i64, now_ms: i64) bool {
        if (!self.contains(name, now_ms)) return false;
        self.map.getPtr(name).?.expires_at = at_ms;
        self.noteExpiry(at_ms);
        return true;
    }

    fn noteExpiry(self: *HashFields, at_ms: ?i64) void {
        const expires_at = at_ms orelse return;
        self.expires_from_ms = @min(expires_at, self.expires_from_ms orelse expires_at);
    }

    /// Returns whether the field was there.
    pub fn remove(self: *HashFields, name: []const u8, now_ms: i64) bool {
        const index = self.map.getIndex(name) orelse return false;
        const is_there = !self.at(index).field.hasExpired(now_ms);
        self.removeAt(index);
        return is_there;
    }

    fn removeAt(self: *HashFields, index: usize) void {
        const removed = self.at(index);
        if (self.map.count() - index <= moved_max) {
            self.map.orderedRemoveAt(index);
        } else {
            self.map.swapRemoveAt(index);
        }
        self.freeEntry(removed.name, removed.field.data);
    }

    /// False means that no field has expired.
    pub fn mayHaveExpired(self: *const HashFields, now_ms: i64) bool {
        const expires_from_ms = self.expires_from_ms orelse return false;
        return expires_from_ms <= now_ms;
    }

    /// Free the fields that have expired and return how many there were.
    pub fn dropExpired(self: *HashFields, now_ms: i64) usize {
        if (!self.mayHaveExpired(now_ms)) return 0;
        var dropped_count: usize = 0;
        self.expires_from_ms = null;
        // From the last one on, because one that goes only changes the places behind it
        var index = self.map.count();
        while (index > 0) {
            index -= 1;
            const field = self.at(index).field;
            if (field.hasExpired(now_ms)) {
                self.removeAt(index);
                dropped_count += 1;
            } else self.noteExpiry(field.expires_at);
        }
        assert(!self.mayHaveExpired(now_ms));
        return dropped_count;
    }
};

test "a field that has expired is not there, and makes place for a new one" {
    const testing = std.testing;
    var fields = HashFields.init(testing.allocator);
    defer fields.deinit(testing.allocator);
    try testing.expect(try fields.put("a", "1", .{ .at_ms = 100 }, 0));
    try testing.expect(try fields.put("b", "2", .{ .at_ms = 200 }, 0));
    try testing.expect(try fields.put("c", "3", .keep, 0));
    try testing.expect(!try fields.put("a", "4", .keep, 99));
    try testing.expectEqual(@as(?i64, 100), fields.get("a", 99).?.expires_at);

    try testing.expectEqual(null, fields.get("a", 100));
    try testing.expectEqual(@as(usize, 3), fields.count(99));
    try testing.expectEqual(@as(usize, 2), fields.count(100));
    try testing.expectEqual(@as(usize, 3), fields.storedCount());
    try testing.expect(!fields.expire("a", null, 100));
    try testing.expect(try fields.put("a", "5", .keep, 100));
    try testing.expectEqual(null, fields.get("a", 100).?.expires_at);

    var copy = try fields.clone(testing.allocator, 200);
    defer copy.deinit(testing.allocator);
    try testing.expectEqual(@as(usize, 2), copy.storedCount());
    try testing.expect(!fields.remove("b", 200));
    try testing.expect(fields.remove("c", 200));
}

test "dropping the fields that have expired leaves the others" {
    const testing = std.testing;
    var fields = HashFields.init(testing.allocator);
    defer fields.deinit(testing.allocator);
    var name_buf: [8]u8 = undefined;
    for (0..1000) |i| {
        const name = try std.fmt.bufPrint(&name_buf, "{d}", .{i});
        const at_ms: ?i64 = if (i % 3 == 0) null else @intCast(i);
        try testing.expect(try fields.put(name, name, .{ .at_ms = at_ms }, 0));
    }
    try testing.expectEqual(@as(usize, 334), fields.dropExpired(501));
    try testing.expectEqual(@as(usize, 666), fields.storedCount());
    try testing.expectEqual(@as(usize, 0), fields.dropExpired(501));
    try testing.expectEqual(@as(?i64, 502), fields.expires_from_ms);
    for (0..1000) |i| {
        const name = try std.fmt.bufPrint(&name_buf, "{d}", .{i});
        try testing.expectEqual(i % 3 == 0 or i > 501, fields.contains(name, 501));
    }
}

test "the fields stay in the order in which they came" {
    const testing = std.testing;
    var fields = HashFields.init(testing.allocator);
    defer fields.deinit(testing.allocator);
    for ([_][]const u8{ "d", "b", "a", "c", "e" }, 0..) |name, index| {
        const expires_at: ?i64 = if (index % 2 == 1) 100 else null;
        _ = try fields.put(name, "1", .{ .at_ms = expires_at }, 0);
    }
    _ = try fields.put("d", "2", .keep, 0);
    try testing.expect(fields.remove("a", 0));
    try testing.expectEqual(2, fields.dropExpired(100));
    var it = fields.iterator(100);
    try testing.expectEqualStrings("d", it.next().?.name);
    try testing.expectEqualStrings("e", it.next().?.name);
    try testing.expectEqual(null, it.next());
}
