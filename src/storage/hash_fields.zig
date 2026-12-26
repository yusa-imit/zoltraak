//! The fields of a hash, each of which may expire by itself (HEXPIRE).
//!
//! A field that has expired is not there. Every way to a field asks for the time, so that no
//! command can forget it. `KeyMap` drops such fields when it finds their hash, except on a replica
//! that reads for its own client: there they stay until the primary has dealt with them.
//!
//! Allocation: names and values are copies, made with the allocator of the map.

const std = @import("std");
const assert = std.debug.assert;

const Allocator = std.mem.Allocator;

pub const HashFields = struct {
    map: Map,
    /// No field expires before this. Null if none expires at all.
    expires_from_ms: ?i64 = null,

    const Map = std.StringHashMap(Field);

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
        return .{ .map = .init(gpa) };
    }

    pub fn deinit(self: *HashFields) void {
        var it = self.map.iterator();
        while (it.next()) |entry| self.freeEntry(entry.key_ptr.*, entry.value_ptr.data);
        self.map.deinit();
        self.* = undefined;
    }

    fn freeEntry(self: *HashFields, name: []const u8, data: []const u8) void {
        self.map.allocator.free(name);
        self.map.allocator.free(data);
    }

    pub fn clone(self: *const HashFields, gpa: Allocator, now_ms: i64) !HashFields {
        var copy = HashFields.init(gpa);
        errdefer copy.deinit();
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
        return .{ .entries = self.map.iterator(), .now_ms = now_ms };
    }

    /// A change of the fields ends its life.
    pub const Iterator = struct {
        entries: Map.Iterator,
        now_ms: i64,

        pub const Entry = struct { name: []const u8, field: Field };

        pub fn next(self: *Iterator) ?Entry {
            while (self.entries.next()) |entry| {
                if (entry.value_ptr.hasExpired(self.now_ms)) continue;
                return .{ .name = entry.key_ptr.*, .field = entry.value_ptr.* };
            }
            return null;
        }
    };

    /// Copy a field into the hash. Returns whether it is new.
    pub fn put(
        self: *HashFields,
        name: []const u8,
        data: []const u8,
        expiry: Expiry,
        now_ms: i64,
    ) !bool {
        const gpa = self.map.allocator;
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
            try self.map.putNoClobber(name_owned, field);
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
        const removed = self.map.fetchRemove(name) orelse return false;
        defer self.freeEntry(removed.key, removed.value.data);
        return !removed.value.hasExpired(now_ms);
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
        var it = self.map.iterator();
        while (it.next()) |entry| {
            const field = entry.value_ptr.*;
            if (!field.hasExpired(now_ms)) {
                self.noteExpiry(field.expires_at);
                continue;
            }
            const name = entry.key_ptr.*;
            // Only marks the place as free, so the iterator goes on
            self.map.removeByPtr(entry.key_ptr);
            self.freeEntry(name, field.data);
            dropped_count += 1;
        }
        assert(!self.mayHaveExpired(now_ms));
        return dropped_count;
    }
};

test "a field that has expired is not there, and makes place for a new one" {
    const testing = std.testing;
    var fields = HashFields.init(testing.allocator);
    defer fields.deinit();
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
    defer copy.deinit();
    try testing.expectEqual(@as(usize, 2), copy.storedCount());
    try testing.expect(!fields.remove("b", 200));
    try testing.expect(fields.remove("c", 200));
}

test "dropping the fields that have expired leaves the others" {
    const testing = std.testing;
    var fields = HashFields.init(testing.allocator);
    defer fields.deinit();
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
