//! The keys of a database and their values.
//!
//! A key that has expired is not there. Whoever looks for it gets rid of it, whatever the command
//! and the type of the value are, so that no command has to think of it. Only an iterator still
//! comes across keys that have expired. A hash whose fields have all expired is not there either.
//!
//! On a replica, a client that looks for such a key does not find it either, but it stays: what
//! the primary did to it before it expired may be still on the way, and needs it. Only what takes
//! its place removes it there.
//!
//! A value stays where it is as long as it has its key, whatever happens to other keys. What moves
//! when the map grows are only small places that point to the values.
//!
//! Allocation: keys and values belong to the map and were made with the allocator of its storage.

const std = @import("std");
const assert = std.debug.assert;
const memory = @import("memory.zig");
const Allocator = std.mem.Allocator;
const Storage = memory.Storage;
const Use = @import("eviction.zig").Use;
const Value = memory.Value;

/// Below so many places it is not worth to give memory back.
const capacity_kept = 1024;

/// Keys and values that are in no storage. Nothing in it expires by itself.
pub const Map = struct {
    gpa: Allocator,
    places: Places = .empty,
    /// How many keys expire some day, or have something in them that does.
    expiring_count: u32 = 0,
    /// How many places have a mark, or more if new keys took some of them. A key that goes leaves
    /// one where it was, as others may stand behind, and whoever looks for a key has to pass it.
    marks_count: u32 = 0,
    /// Where the next search for a key that may go starts.
    search_place: u32 = 0,

    pub const Places = std.StringHashMapUnmanaged(Place);

    pub const Place = struct {
        slot: *Slot,
        /// When the first thing in the value expires, or `never`, as it was when the key changed
        /// last. Whoever looks for what has expired need not look at each value then.
        expires_at_ms: i64,
    };

    pub const never = std.math.maxInt(i64);

    pub const Slot = struct {
        value: Value,
        use: Use = .{},
        /// How often the key has changed since it is there. The change that made it may not have
        /// been counted yet, or not at all if it was loaded from a file.
        version: u64 = 0,
    };

    pub const Entry = struct { key_ptr: *const []const u8, value_ptr: *Value };
    pub const KV = struct { key: []const u8, value: Value };

    pub fn init(gpa: Allocator) Map {
        return .{ .gpa = gpa };
    }

    /// The keys and values are for the caller to free.
    pub fn deinit(self: *Map) void {
        self.clearRetainingCapacity();
        self.places.deinit(self.gpa);
        self.* = undefined;
    }

    /// The same, but the map can be used further.
    pub fn clearRetainingCapacity(self: *Map) void {
        var it = self.places.valueIterator();
        while (it.next()) |place| self.gpa.destroy(place.slot);
        self.places.clearRetainingCapacity();
        self.expiring_count = 0;
        self.marks_count = 0;
    }

    pub fn count(self: *const Map) usize {
        return self.places.count();
    }

    pub fn contains(self: *const Map, key: []const u8) bool {
        return self.places.contains(key);
    }

    pub fn getEntry(self: *const Map, key: []const u8) ?Entry {
        const place = self.places.getEntry(key) orelse return null;
        return .{ .key_ptr = place.key_ptr, .value_ptr = &place.value_ptr.slot.value };
    }

    pub fn getPtr(self: *const Map, key: []const u8) ?*Value {
        const place = self.places.get(key) orelse return null;
        return &place.slot.value;
    }

    pub fn useOf(self: *const Map, key: []const u8) ?*Use {
        const place = self.places.get(key) orelse return null;
        return &place.slot.use;
    }

    /// The key must not be there.
    pub fn put(self: *Map, key: []const u8, value: Value, use: Use) !void {
        const slot = try self.gpa.create(Slot);
        errdefer self.gpa.destroy(slot);
        slot.* = .{ .value = value, .use = use };
        try self.prepareToAdd();
        self.addSlot(key, slot);
    }

    fn prepareToAdd(self: *Map) !void {
        const capacity = self.places.capacity();
        try self.places.ensureUnusedCapacity(self.gpa, 1);
        if (self.places.capacity() == capacity) {
            // At least a fifth of the places have no key
            const marks_max = (capacity - self.places.count()) / 2;
            if (self.marks_count <= marks_max) return;
            self.marks_count = self.countMarks();
            if (self.marks_count <= marks_max / 2) return;
            self.places.rehash(std.hash_map.StringContext{});
        }
        self.marks_count = 0;
    }

    fn countMarks(self: *const Map) u32 {
        const places = self.places.metadata.?[0..self.places.capacity()];
        var marks_count: u32 = 0;
        for (places) |place| marks_count += @intFromBool(place.isTombstone());
        return marks_count;
    }

    /// Whoever looks for a key goes on until it comes to a free place. So a mark right before one
    /// is of no use. Take such marks away where a key has just gone.
    fn clearMarks(self: *Map, key: []const u8) void {
        const capacity = self.places.capacity();
        const places = self.places.metadata.?[0..capacity];
        const first = std.hash_map.StringContext.hash(.{}, key) & (capacity - 1);
        for (0..capacity) |distance| {
            const index = (first + distance) & (capacity - 1);
            if (!places[index].isFree()) continue;
            for (1..capacity) |distance_back| {
                const place = &places[(index -% distance_back) & (capacity - 1)];
                if (!place.isTombstone()) return;
                place.* = .{};
                self.marks_count -|= 1;
            }
        }
    }

    fn addSlot(self: *Map, key: []const u8, slot: *Slot) void {
        const expires_at_ms = slot.value.firstExpiration() orelse never;
        self.places.putAssumeCapacityNoClobber(key, .{
            .slot = slot,
            .expires_at_ms = expires_at_ms,
        });
        self.expiring_count += @intFromBool(expires_at_ms != never);
    }

    pub fn fetchRemove(self: *Map, key: []const u8) ?KV {
        const place = self.places.fetchRemove(key) orelse return null;
        defer self.gpa.destroy(place.value.slot);
        self.noteRemoval(place.key, place.value);
        return .{ .key = place.key, .value = place.value.slot.value };
    }

    fn noteRemoval(self: *Map, key: []const u8, place: Place) void {
        self.expiring_count -= @intFromBool(place.expires_at_ms != never);
        self.marks_count += 1;
        self.clearMarks(key);
    }

    /// Give the value of a key to `target_key` of `target`, where that is not. After an error
    /// nothing has changed. Returns the old key, which is for the caller to free.
    pub fn moveTo(self: *Map, key: []const u8, target: *Map, target_key: []const u8) ![]const u8 {
        assert(!target.contains(target_key));
        try target.prepareToAdd();
        const place = self.places.fetchRemove(key).?;
        self.noteRemoval(place.key, place.value);
        place.value.slot.version = 0;
        target.addSlot(target_key, place.value.slot);
        return place.key;
    }

    /// A key has changed.
    pub fn noteChange(self: *Map, key: []const u8) void {
        const place = self.places.getPtr(key) orelse return;
        place.slot.version +%= 1;
        self.noteExpiration(place);
    }

    /// The value may expire now, or at another time, or not any more.
    pub fn noteExpiration(self: *Map, place: *Place) void {
        self.expiring_count -= @intFromBool(place.expires_at_ms != never);
        place.expires_at_ms = place.slot.value.firstExpiration() orelse never;
        self.expiring_count += @intFromBool(place.expires_at_ms != never);
    }

    pub fn versionOf(self: *const Map, key: []const u8) ?u64 {
        const place = self.places.get(key) orelse return null;
        return @max(1, place.slot.version);
    }

    /// If most of the places are empty, go on with fewer.
    pub fn giveBack(self: *Map) !void {
        const capacity = self.places.capacity();
        if (capacity <= capacity_kept or self.places.count() >= capacity / 8) return;
        var places: Places = .empty;
        // Keys may come as quickly as they have gone
        try places.ensureTotalCapacity(self.gpa, @max(self.places.count() * 2, capacity_kept / 2));
        var it = self.places.iterator();
        while (it.next()) |place| {
            places.putAssumeCapacityNoClobber(place.key_ptr.*, place.value_ptr.*);
        }
        self.places.deinit(self.gpa);
        self.places = places;
        self.marks_count = 0;
    }

    /// Keys may be removed on the way, but not added.
    pub fn iterator(self: *const Map) Iterator {
        return .{ .places = self.places.iterator() };
    }

    pub const Iterator = struct {
        places: Places.Iterator,

        pub fn next(self: *Iterator) ?Entry {
            const place = self.places.next() orelse return null;
            return .{ .key_ptr = place.key_ptr, .value_ptr = &place.value_ptr.slot.value };
        }
    };

    pub fn keyIterator(self: *const Map) Places.KeyIterator {
        return self.places.keyIterator();
    }
};

/// The field `data` of a `Storage`, which it finds from its own address. So it can be nothing else:
/// keys that belong to no storage are in a `Map`.
pub const KeyMap = struct {
    map: Map,

    pub const Entry = Map.Entry;
    pub const KV = Map.KV;

    pub fn init(gpa: Allocator) KeyMap {
        return .{ .map = .init(gpa) };
    }

    /// The keys and values are for the caller to free.
    pub fn deinit(self: *KeyMap) void {
        self.map.deinit();
    }

    pub fn getEntry(self: *KeyMap, key: []const u8) ?Entry {
        const entry = self.map.getEntry(key) orelse return null;
        const storage = self.owner();
        const is_kept = if (storage.turn) |turn| turn.keeps_expired else false;
        if (!hasExpired(storage, entry)) {
            if (entry.value_ptr.* == .hash and !is_kept) storage.expireFields(entry);
            storage.noteUse(slotOf(entry));
            return entry;
        }
        if (!is_kept) storage.expireEntry(entry);
        return null;
    }

    fn slotOf(entry: Entry) *Map.Slot {
        return @alignCast(@fieldParentPtr("value", entry.value_ptr));
    }

    /// Of a key that is new.
    fn firstUse(self: *KeyMap) Use {
        var use: Use = .{};
        const storage = self.owner();
        use.setIdleTime(0, storage.nowMs());
        return use;
    }

    fn owner(self: *KeyMap) *Storage {
        return @alignCast(@fieldParentPtr("data", self));
    }

    fn hasExpired(storage: *const Storage, entry: Entry) bool {
        const value = entry.value_ptr;
        // Most keys never expire, and need no look at the clock
        if (value.getExpiration() == null and value.* != .hash) return false;
        return value.isExpired(storage.nowMs());
    }

    /// Make place for a key, also where one that has expired would stay.
    pub fn removeExpired(self: *KeyMap, key: []const u8) void {
        const entry = self.map.getEntry(key) orelse return;
        const storage = self.owner();
        if (hasExpired(storage, entry)) storage.expireEntry(entry);
    }

    pub fn get(self: *KeyMap, key: []const u8) ?Value {
        return if (self.getEntry(key)) |entry| entry.value_ptr.* else null;
    }

    pub fn getPtr(self: *KeyMap, key: []const u8) ?*Value {
        return if (self.getEntry(key)) |entry| entry.value_ptr else null;
    }

    pub fn getKey(self: *KeyMap, key: []const u8) ?[]const u8 {
        return if (self.getEntry(key)) |entry| entry.key_ptr.* else null;
    }

    pub fn contains(self: *KeyMap, key: []const u8) bool {
        return self.getEntry(key) != null;
    }

    /// Add a key that is not there, with its whole value. The key is copied. After an error the
    /// value still belongs to the caller.
    pub fn add(self: *KeyMap, key: []const u8, value: Value) !*Value {
        self.removeExpired(key);
        const gpa = self.owner().allocator;
        const owned_key = try gpa.dupe(u8, key);
        errdefer gpa.free(owned_key);
        try self.map.put(owned_key, value, self.firstUse());
        self.owner().notify(.new, "new", owned_key);
        return self.map.getPtr(key).?;
    }

    /// Add a key that is not there. It belongs to the map from now on.
    pub fn put(self: *KeyMap, key: []const u8, value: Value) !void {
        self.removeExpired(key);
        try self.map.put(key, value, self.firstUse());
        self.owner().notify(.new, "new", key);
    }

    /// The key must not be there, not even as one that has expired.
    pub fn putNoClobber(self: *KeyMap, key: []const u8, value: Value) !void {
        return self.map.put(key, value, self.firstUse());
    }

    pub fn fetchRemove(self: *KeyMap, key: []const u8) ?KV {
        _ = self.getEntry(key) orelse return null;
        return self.map.fetchRemove(key);
    }

    /// Take all keys and leave none.
    pub fn takeAll(self: *KeyMap) Map {
        const all = self.map;
        self.map = .init(all.gpa);
        return all;
    }

    pub fn iterator(self: *const KeyMap) Map.Iterator {
        return self.map.iterator();
    }

    pub fn keyIterator(self: *const KeyMap) Map.Places.KeyIterator {
        return self.map.keyIterator();
    }

    /// Counts the keys that have expired and that nobody has looked for since.
    pub fn count(self: *const KeyMap) usize {
        return self.map.count();
    }
};
