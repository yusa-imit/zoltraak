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
//! Allocation: keys and values belong to the map and were made with the allocator of its storage.

const std = @import("std");
const memory = @import("memory.zig");
const Storage = memory.Storage;
const Value = memory.Value;

/// The field `data` of a `Storage`, which it finds from its own address. So it can be nothing else:
/// keys that belong to no storage are in a `Map`.
pub const KeyMap = struct {
    map: Map,

    pub const Map = std.StringHashMap(Value);
    pub const Entry = Map.Entry;
    pub const KV = Map.KV;
    pub const Iterator = Map.Iterator;
    pub const KeyIterator = Map.KeyIterator;

    pub fn init(gpa: std.mem.Allocator) KeyMap {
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
            return entry;
        }
        if (!is_kept) storage.expireEntry(entry);
        return null;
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
    /// value still belongs to the caller. The pointer is good until the next key is added.
    pub fn add(self: *KeyMap, key: []const u8, value: Value) !*Value {
        self.removeExpired(key);
        const gpa = self.owner().allocator;
        const owned_key = try gpa.dupe(u8, key);
        errdefer gpa.free(owned_key);
        try self.map.putNoClobber(owned_key, value);
        self.owner().notify(.new, "new", owned_key);
        return self.map.getPtr(key).?;
    }

    /// Add a key that is not there. It belongs to the map from now on.
    pub fn put(self: *KeyMap, key: []const u8, value: Value) !void {
        self.removeExpired(key);
        try self.map.putNoClobber(key, value);
        self.owner().notify(.new, "new", key);
    }

    /// The key must not be there, not even as one that has expired.
    pub fn putNoClobber(self: *KeyMap, key: []const u8, value: Value) !void {
        return self.map.putNoClobber(key, value);
    }

    pub fn fetchRemove(self: *KeyMap, key: []const u8) ?KV {
        _ = self.getEntry(key) orelse return null;
        self.owner().forgetKey(key);
        return self.map.fetchRemove(key);
    }

    /// Remove an entry that the caller has found, or has just made: then it may have no value yet,
    /// so this does not look at it.
    pub fn remove(self: *KeyMap, key: []const u8) bool {
        self.owner().forgetKey(key);
        return self.map.remove(key);
    }

    /// As `remove`.
    pub fn removeByPtr(self: *KeyMap, key_ptr: *[]const u8) void {
        self.owner().forgetKey(key_ptr.*);
        self.map.removeByPtr(key_ptr);
    }

    /// Take all keys and leave none.
    pub fn takeAll(self: *KeyMap) Map {
        const all = self.map;
        self.map = .init(all.allocator);
        return all;
    }

    pub fn iterator(self: *const KeyMap) Iterator {
        return self.map.iterator();
    }

    pub fn keyIterator(self: *const KeyMap) KeyIterator {
        return self.map.keyIterator();
    }

    /// Counts the keys that have expired and that nobody has looked for since.
    pub fn count(self: *const KeyMap) usize {
        return self.map.count();
    }

    pub fn clearRetainingCapacity(self: *KeyMap) void {
        self.map.clearRetainingCapacity();
    }
};
