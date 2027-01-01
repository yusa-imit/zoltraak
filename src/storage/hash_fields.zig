//! The fields of a hash, each of which may expire by itself (HEXPIRE).
//!
//! A field that has expired is not there. Every way to a field asks for the time, so that no
//! command can forget it. `KeyMap` drops such fields when it finds their hash, except on a replica
//! that reads for its own client: there they stay until the primary has dealt with them.
//!
//! The fields are in the order in which they came. If there are many, one that goes leaves its
//! place to the last one, because to move all others would take long.
//!
//! A few fields are in one block of memory, which takes a fifth of what a map does. They are in a
//! map from then on when one of them may expire, or when they are too many or too long.
//!
//! Allocation: the allocator is the same in all calls. Names and values are copied into it.

const std = @import("std");
const FieldMap = @import("field_map.zig").FieldMap;
const PackedEntries = @import("packed_entries.zig").PackedEntries;
const StoredField = @import("field_map.zig").Field;

const Allocator = std.mem.Allocator;

pub const HashFields = union(enum) {
    /// Each has its name and its value.
    few: Few,
    many: *Many,

    pub const empty: HashFields = .{ .few = .empty };

    const Few = PackedEntries(2, .named);

    pub const Field = struct {
        data: []const u8,
        expires_at: ?i64,

        pub fn hasExpired(self: Field, now_ms: i64) bool {
            const expires_at = self.expires_at orelse return false;
            return expires_at <= now_ms;
        }
    };

    pub const Entry = struct { name: []const u8, field: Field };

    /// What becomes of the expiry of a field that gets a value.
    pub const Expiry = union(enum) {
        /// A field that is new has none.
        keep,
        at_ms: ?i64,
    };

    pub fn deinit(self: *HashFields, gpa: Allocator) void {
        switch (self.*) {
            .few => |*few| few.deinit(gpa),
            .many => |many| many.destroy(gpa),
        }
        self.* = undefined;
    }

    /// Without the fields that have expired.
    pub fn clone(self: *const HashFields, gpa: Allocator, now_ms: i64) Allocator.Error!HashFields {
        if (self.* == .few) return .{ .few = try self.few.clone(gpa) };
        var copy: HashFields = .empty;
        errdefer copy.deinit(gpa);
        var it = self.iterator(now_ms);
        while (it.next()) |entry| {
            const expiry: Expiry = .{ .at_ms = entry.field.expires_at };
            _ = try copy.put(gpa, entry.name, entry.field.data, expiry, now_ms);
        }
        return copy;
    }

    /// What this returns is good until the fields change.
    pub fn get(self: *const HashFields, name: []const u8, now_ms: i64) ?Field {
        switch (self.*) {
            .few => |*few| {
                const index = few.find(name) orelse return null;
                return .{ .data = few.at(index, 1), .expires_at = null };
            },
            .many => |many| {
                const field = Many.entryOf(many.map.get(name) orelse return null).field;
                return if (field.hasExpired(now_ms)) null else field;
            },
        }
    }

    pub fn contains(self: *const HashFields, name: []const u8, now_ms: i64) bool {
        return self.get(name, now_ms) != null;
    }

    pub fn count(self: *const HashFields, now_ms: i64) usize {
        if (!self.mayHaveExpired(now_ms)) return self.storedCount();
        var it = self.iterator(now_ms);
        var result: usize = 0;
        while (it.next()) |_| result += 1;
        return result;
    }

    /// How many fields take up memory, whether they have expired or not.
    pub fn storedCount(self: *const HashFields) usize {
        return switch (self.*) {
            .few => |*few| few.count(),
            .many => |many| many.map.count(),
        };
    }

    /// One of the stored fields, which may have expired. It is good until the fields change.
    pub fn at(self: *const HashFields, index: usize) Entry {
        return switch (self.*) {
            .few => |*few| .{
                .name = few.at(index, 0),
                .field = .{ .data = few.at(index, 1), .expires_at = null },
            },
            .many => |many| Many.entryOf(many.map.at(index)),
        };
    }

    pub fn iterator(self: *const HashFields, now_ms: i64) Iterator {
        return .{ .fields = self, .count = self.storedCount(), .now_ms = now_ms };
    }

    /// A change of the fields ends its life, and that of what it has returned.
    pub const Iterator = struct {
        fields: *const HashFields,
        index: usize = 0,
        count: usize,
        now_ms: i64,

        pub fn next(self: *Iterator) ?Entry {
            while (self.index < self.count) {
                const entry = self.fields.at(self.index);
                self.index += 1;
                if (!entry.field.hasExpired(self.now_ms)) return entry;
            }
            return null;
        }
    };

    /// All fields that are there. The names and values are not copies.
    pub fn list(self: *const HashFields, arena: Allocator, now_ms: i64) ![]const Entry {
        var entries: std.ArrayList(Entry) = .empty;
        var it = self.iterator(now_ms);
        while (it.next()) |entry| try entries.append(arena, entry);
        return entries.items;
    }

    /// Copy a field into the hash. Returns whether it is new. Neither text may be from this hash.
    pub fn put(
        self: *HashFields,
        gpa: Allocator,
        name: []const u8,
        data: []const u8,
        expiry: Expiry,
        now_ms: i64,
    ) Allocator.Error!bool {
        if (self.* == .few) {
            const few = &self.few;
            const stays = expiry == .keep or expiry.at_ms == null;
            if (few.find(name)) |index| {
                if (stays and few.canReplace(index, 1, data)) {
                    try few.replace(gpa, index, 1, data);
                    return false;
                }
            } else if (stays and few.hasRoomFor(.{ name, data })) {
                try few.insert(gpa, few.count(), .{ name, data });
                return true;
            }
            try self.becomeMany(gpa);
        }
        return self.many.put(gpa, name, data, expiry, now_ms);
    }

    fn becomeMany(self: *HashFields, gpa: Allocator) Allocator.Error!void {
        const many = try gpa.create(Many);
        many.* = .{};
        errdefer many.destroy(gpa);
        var it = self.iterator(0);
        while (it.next()) |entry| {
            _ = try many.put(gpa, entry.name, entry.field.data, .keep, 0);
        }
        self.few.deinit(gpa);
        self.* = .{ .many = many };
    }

    /// Set when a field expires, or that it does not. Returns whether it is there.
    pub fn expire(
        self: *HashFields,
        gpa: Allocator,
        name: []const u8,
        at_ms: ?i64,
        now_ms: i64,
    ) Allocator.Error!bool {
        if (!self.contains(name, now_ms)) return false;
        if (self.* == .few) {
            if (at_ms == null) return true;
            try self.becomeMany(gpa);
        }
        try self.many.expire(gpa, name, at_ms);
        return true;
    }

    /// Returns whether the field was there.
    pub fn remove(self: *HashFields, gpa: Allocator, name: []const u8, now_ms: i64) bool {
        switch (self.*) {
            .few => |*few| {
                const index = few.find(name) orelse return false;
                few.remove(gpa, index, 1);
                return true;
            },
            .many => |many| {
                const field = many.map.get(name) orelse return false;
                const is_there = !Many.entryOf(field).field.hasExpired(now_ms);
                many.map.remove(gpa, field, Many.moved_max);
                return is_there;
            },
        }
    }

    /// No field expires before this. Null if none expires at all.
    pub fn expiresFrom(self: *const HashFields) ?i64 {
        return if (self.* == .many) self.many.expires_from_ms else null;
    }

    /// False means that no field has expired.
    pub fn mayHaveExpired(self: *const HashFields, now_ms: i64) bool {
        const expires_from_ms = self.expiresFrom() orelse return false;
        return expires_from_ms <= now_ms;
    }

    /// Free the fields that have expired and return how many there were.
    pub fn dropExpired(self: *HashFields, gpa: Allocator, now_ms: i64) usize {
        if (!self.mayHaveExpired(now_ms)) return 0;
        return self.many.dropExpired(gpa, now_ms);
    }
};

const Many = struct {
    map: FieldMap = .{},
    /// See `HashFields.expiresFrom`.
    expires_from_ms: ?i64 = null,

    /// So many can move without anybody noticing.
    const moved_max = 128;

    fn destroy(self: *Many, gpa: Allocator) void {
        self.map.deinit(gpa);
        gpa.destroy(self);
    }

    fn entryOf(field: *const StoredField) HashFields.Entry {
        return .{
            .name = field.name(),
            .field = .{ .data = field.data(), .expires_at = field.expiresAt() },
        };
    }

    fn put(
        self: *Many,
        gpa: Allocator,
        name: []const u8,
        data: []const u8,
        expiry: HashFields.Expiry,
        now_ms: i64,
    ) Allocator.Error!bool {
        const old = self.map.get(name);
        const is_there = if (old) |field| !entryOf(field).field.hasExpired(now_ms) else false;
        const expires_at = switch (expiry) {
            .keep => if (is_there) old.?.expiresAt() else null,
            .at_ms => |at_ms| at_ms,
        };
        if (old) |field| {
            try self.map.change(gpa, field, data, expires_at);
        } else try self.map.add(gpa, name, data, expires_at);
        self.noteExpiry(expires_at);
        return !is_there;
    }

    /// The field has to be there.
    fn expire(self: *Many, gpa: Allocator, name: []const u8, at_ms: ?i64) Allocator.Error!void {
        const field = self.map.get(name).?;
        try self.map.change(gpa, field, field.data(), at_ms);
        self.noteExpiry(at_ms);
    }

    fn noteExpiry(self: *Many, at_ms: ?i64) void {
        const expires_at = at_ms orelse return;
        self.expires_from_ms = @min(expires_at, self.expires_from_ms orelse expires_at);
    }

    fn dropExpired(self: *Many, gpa: Allocator, now_ms: i64) usize {
        var dropped_count: usize = 0;
        self.expires_from_ms = null;
        // From the last one on, because one that goes only changes the places behind it
        var index = self.map.count();
        while (index > 0) {
            index -= 1;
            const field = self.map.at(index);
            if (entryOf(field).field.hasExpired(now_ms)) {
                self.map.remove(gpa, field, moved_max);
                dropped_count += 1;
            } else self.noteExpiry(field.expiresAt());
        }
        return dropped_count;
    }
};

test "a field that has expired is not there, and makes place for a new one" {
    const testing = std.testing;
    const gpa = testing.allocator;
    var fields: HashFields = .empty;
    defer fields.deinit(gpa);
    try testing.expect(try fields.put(gpa, "a", "1", .{ .at_ms = 100 }, 0));
    try testing.expect(try fields.put(gpa, "b", "2", .{ .at_ms = 200 }, 0));
    try testing.expect(try fields.put(gpa, "c", "3", .keep, 0));
    try testing.expect(!try fields.put(gpa, "a", "4", .keep, 99));
    try testing.expectEqual(@as(?i64, 100), fields.get("a", 99).?.expires_at);

    try testing.expectEqual(null, fields.get("a", 100));
    try testing.expectEqual(@as(usize, 3), fields.count(99));
    try testing.expectEqual(@as(usize, 2), fields.count(100));
    try testing.expectEqual(@as(usize, 3), fields.storedCount());
    try testing.expect(!try fields.expire(gpa, "a", null, 100));
    try testing.expect(try fields.put(gpa, "a", "5", .keep, 100));
    try testing.expectEqual(null, fields.get("a", 100).?.expires_at);

    var copy = try fields.clone(gpa, 200);
    defer copy.deinit(gpa);
    try testing.expectEqual(@as(usize, 2), copy.storedCount());
    try testing.expect(!fields.remove(gpa, "b", 200));
    try testing.expect(fields.remove(gpa, "c", 200));
}

test "dropping the fields that have expired leaves the others" {
    const testing = std.testing;
    const gpa = testing.allocator;
    var fields: HashFields = .empty;
    defer fields.deinit(gpa);
    var name_buf: [8]u8 = undefined;
    for (0..1000) |i| {
        const name = try std.fmt.bufPrint(&name_buf, "{d}", .{i});
        const at_ms: ?i64 = if (i % 3 == 0) null else @intCast(i);
        try testing.expect(try fields.put(gpa, name, name, .{ .at_ms = at_ms }, 0));
    }
    try testing.expectEqual(@as(usize, 334), fields.dropExpired(gpa, 501));
    try testing.expectEqual(@as(usize, 666), fields.storedCount());
    try testing.expectEqual(@as(usize, 0), fields.dropExpired(gpa, 501));
    try testing.expectEqual(@as(?i64, 502), fields.expiresFrom());
    for (0..1000) |i| {
        const name = try std.fmt.bufPrint(&name_buf, "{d}", .{i});
        try testing.expectEqual(i % 3 == 0 or i > 501, fields.contains(name, 501));
    }
}

test "the fields stay in the order in which they came" {
    const testing = std.testing;
    const gpa = testing.allocator;
    var fields: HashFields = .empty;
    defer fields.deinit(gpa);
    for ([_][]const u8{ "d", "b", "a", "c", "e" }, 0..) |name, index| {
        const expires_at: ?i64 = if (index % 2 == 1) 100 else null;
        _ = try fields.put(gpa, name, "1", .{ .at_ms = expires_at }, 0);
    }
    _ = try fields.put(gpa, "d", "2", .keep, 0);
    try testing.expect(fields.remove(gpa, "a", 0));
    try testing.expectEqual(2, fields.dropExpired(gpa, 100));
    var it = fields.iterator(100);
    try testing.expectEqualStrings("d", it.next().?.name);
    try testing.expectEqualStrings("e", it.next().?.name);
    try testing.expectEqual(null, it.next());
}

/// Fields that are found by going through all of them.
const SlowFields = struct {
    entries: std.ArrayList(HashFields.Entry) = .empty,

    fn indexOf(self: *const SlowFields, name: []const u8) ?usize {
        for (self.entries.items, 0..) |entry, index| {
            if (std.mem.eql(u8, entry.name, name)) return index;
        }
        return null;
    }

    /// Nothing may have expired.
    fn expectSame(self: *const SlowFields, fields: *const HashFields) !void {
        const count = self.entries.items.len;
        try std.testing.expectEqual(count, fields.storedCount());
        try std.testing.expectEqual(count, fields.count(0));
        var it = fields.iterator(0);
        for (self.entries.items) |expected| try expectEntry(expected, it.next().?);
        try std.testing.expectEqual(null, it.next());
    }

    fn expectEntry(expected: HashFields.Entry, entry: HashFields.Entry) !void {
        try std.testing.expectEqualStrings(expected.name, entry.name);
        try std.testing.expectEqualStrings(expected.field.data, entry.field.data);
        try std.testing.expectEqual(expected.field.expires_at, entry.field.expires_at);
    }
};

test "many changes leave the same fields as in a simple list" {
    const gpa = std.testing.allocator;
    var arena_state: std.heap.ArenaAllocator = .init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var prng: std.Random.DefaultPrng = .init(20);
    const random = prng.random();
    const text: [600]u8 = @splat('x');
    for ([_]struct { usize, usize, u8 }{
        // How many names, how long the values, and how many of 200 changes set an expiry
        .{ 20, 100, 0 },
        .{ 120, 20, 0 },
        .{ 300, 20, 0 },
        .{ 30, 600, 0 },
        .{ 20, 20, 1 },
    }) |case| {
        const names_count, const len_max, const expiries = case;
        var fields: HashFields = .empty;
        defer fields.deinit(gpa);
        var expected: SlowFields = .{};
        for (0..3000) |step| {
            const number = random.uintLessThan(usize, names_count);
            const name = try std.fmt.allocPrint(arena, "name {d}", .{number});
            const index = expected.indexOf(name);
            const is_there = index != null;
            if (random.uintLessThan(u8, 200) < expiries) {
                const at_ms: ?i64 = if (random.boolean()) null else random.int(u32);
                try std.testing.expectEqual(is_there, try fields.expire(gpa, name, at_ms, 0));
                if (index) |i| expected.entries.items[i].field.expires_at = at_ms;
            } else if (random.uintLessThan(u8, 10) < 3) {
                const moved_max = if (fields == .few) names_count else Many.moved_max;
                try std.testing.expectEqual(is_there, fields.remove(gpa, name, 0));
                if (index) |i| if (expected.entries.items.len - 1 - i <= moved_max) {
                    _ = expected.entries.orderedRemove(i);
                } else {
                    _ = expected.entries.swapRemove(i);
                };
            } else {
                const data = text[0..random.uintAtMost(usize, len_max)];
                try std.testing.expectEqual(!is_there, try fields.put(gpa, name, data, .keep, 0));
                const i = index orelse expected.entries.items.len;
                if (!is_there) try expected.entries.append(arena, .{ .name = name, .field = .{
                    .data = "",
                    .expires_at = null,
                } });
                expected.entries.items[i].field.data = data;
            }
            if (step % 16 == 0) try expected.expectSame(&fields);
        }
        try expected.expectSame(&fields);
        var copy = try fields.clone(gpa, 0);
        defer copy.deinit(gpa);
        try expected.expectSame(&copy);
    }
}

test "fields are in one block until they are too many or too long, or one may expire" {
    const gpa = std.testing.allocator;
    const text: [4096]u8 = @splat('x');
    var name_buf: [8]u8 = undefined;
    for ([_]struct { usize, usize }{ .{ 210, 10 }, .{ 40, 90 } }) |case| {
        var fields: HashFields = .empty;
        defer fields.deinit(gpa);
        for (0..case[0]) |i| {
            const name = try std.fmt.bufPrint(&name_buf, "{d}", .{i});
            try std.testing.expect(try fields.put(gpa, name, text[0..case[1]], .keep, 0));
        }
        try std.testing.expect(!try fields.put(gpa, "0", "", .{ .at_ms = null }, 0));
        try std.testing.expect(try fields.expire(gpa, "1", null, 0));
        try std.testing.expect(!try fields.expire(gpa, "other", 5, 0));
        try std.testing.expect(fields == .few);
        try std.testing.expect(try fields.put(gpa, "other", text[0..600], .keep, 0));
        try std.testing.expect(fields == .many);
    }
    var fields: HashFields = .empty;
    defer fields.deinit(gpa);
    try std.testing.expect(try fields.put(gpa, "a", "1", .keep, 0));
    for (0..2) |_| _ = try fields.put(gpa, "a", text[0..3000], .keep, 0);
    try std.testing.expect(fields == .few);
    try std.testing.expect(!try fields.put(gpa, "a", &text, .keep, 0));
    try std.testing.expect(fields == .many);
    try std.testing.expectEqualStrings(&text, fields.get("a", 0).?.data);
}

test "a field that is in the map is one block of memory" {
    var counted: std.testing.FailingAllocator = .init(std.testing.allocator, .{});
    const gpa = counted.allocator();
    var fields: HashFields = .empty;
    defer fields.deinit(gpa);
    var name_buf: [8]u8 = undefined;
    for (0..1000) |i| {
        const name = try std.fmt.bufPrint(&name_buf, "{d}", .{i});
        _ = try fields.put(gpa, name, name, .{ .at_ms = if (i % 2 == 0) 5 else null }, 0);
    }
    const blocks_count = counted.allocations - counted.deallocations;
    // And those of the map itself
    try std.testing.expect(blocks_count >= 1000 and blocks_count <= 1010);
    // A value as long as the old one takes its place
    const allocations = counted.allocations;
    try std.testing.expect(!try fields.put(gpa, "123", "456", .keep, 0));
    try std.testing.expect(try fields.expire(gpa, "124", 9, 0));
    try std.testing.expectEqual(allocations, counted.allocations);
    try std.testing.expectEqualStrings("456", fields.get("123", 0).?.data);
    try std.testing.expectEqual(9, fields.get("124", 0).?.expires_at);
}

test "without memory for a change, the fields stay as they were" {
    const gpa = std.testing.allocator;
    var fields: HashFields = .empty;
    defer fields.deinit(gpa);
    for ([_][]const u8{ "a", "b", "c" }) |name| _ = try fields.put(gpa, name, name, .keep, 0);
    var fail_index: usize = 0;
    while (true) : (fail_index += 1) {
        var changed = try fields.clone(gpa, 0);
        defer changed.deinit(gpa);
        var failing: std.testing.FailingAllocator = .init(gpa, .{ .fail_index = fail_index });
        const is_there = changed.expire(failing.allocator(), "b", 9, 0) catch |err| switch (err) {
            error.OutOfMemory => false,
        };
        try std.testing.expectEqual(3, changed.count(0));
        try std.testing.expectEqualStrings("c", changed.get("c", 0).?.data);
        const expires_at: ?i64 = if (is_there) 9 else null;
        try std.testing.expectEqual(expires_at, changed.get("b", 0).?.expires_at);
        if (is_there) break;
    }
    try std.testing.expect(fail_index > 3);
}
