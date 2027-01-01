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
//! when the map grows are only small places that point to the values, and only some of them.
//!
//! Allocation: with the allocator of its storage. The map has the keys, each in one block with its
//! value. What a value points to is the map's too, but whoever takes a key out frees it.

const std = @import("std");
const assert = std.debug.assert;
const memory = @import("memory.zig");
const Allocator = std.mem.Allocator;
const PartedMap = @import("../utils/parted_map.zig").PartedMap;
const Storage = memory.Storage;
const Use = @import("eviction.zig").Use;
const Value = memory.Value;

/// A key with its value. The bytes of the key follow it, so that whoever finds the one has the
/// other.
pub const Pair = struct {
    value: Value,
    use: Use,
    /// How often the key has changed since it is there. The change that made it may not have been
    /// counted yet, or not at all if it was loaded from a file.
    version: u32 = 0,
    key_len: u32,

    comptime {
        assert(@sizeOf(Pair) <= 48); // With a key of 8 bytes it takes 64 with the allocator's own
    }

    pub fn create(gpa: Allocator, name: []const u8, value: Value, use: Use) !*Pair {
        const len = std.math.cast(u32, name.len) orelse return error.OutOfMemory;
        const block = try gpa.alignedAlloc(u8, .of(Pair), @sizeOf(Pair) + name.len);
        const pair: *Pair = @ptrCast(block);
        pair.* = .{ .value = value, .use = use, .key_len = len };
        @memcpy(block[@sizeOf(Pair)..], name);
        return pair;
    }

    /// The value is for the caller to free.
    pub fn destroy(self: *Pair, gpa: Allocator) void {
        const block: [*]align(@alignOf(Pair)) u8 = @ptrCast(self);
        gpa.free(block[0..self.size()]);
    }

    pub fn size(self: *const Pair) usize {
        return @sizeOf(Pair) + self.key_len;
    }

    pub fn key(self: *const Pair) []const u8 {
        const block: [*]const u8 = @ptrCast(self);
        return block[@sizeOf(Pair)..][0..self.key_len];
    }
};

/// Keys and values that are in no storage. Nothing in it expires by itself.
pub const Map = struct {
    gpa: Allocator,
    places: Places = .{},
    /// How many keys expire some day, or have something in them that does.
    expiring_count: u32 = 0,
    /// Where the next search for a key that may go starts.
    search_place: Places.Place = .{},

    /// Each pair has the time here at which the first thing in its value expires, or `never`, as it
    /// was when the key changed last. Whoever looks for what has expired need not look at each
    /// value then.
    pub const Places = PartedMap(*Pair, i64, textOf);

    fn textOf(pair: *Pair) []const u8 {
        return pair.key();
    }

    pub const never = std.math.maxInt(i64);

    pub fn init(gpa: Allocator) Map {
        return .{ .gpa = gpa };
    }

    /// The values are for the caller to free.
    pub fn deinit(self: *Map) void {
        var it = self.iterator();
        while (it.next()) |pair| pair.destroy(self.gpa);
        self.places.deinit(self.gpa);
        self.* = undefined;
    }

    /// Free all, the values too.
    pub fn destroyAll(self: *Map) void {
        var it = self.iterator();
        while (it.next()) |pair| pair.value.deinit(self.gpa);
        self.deinit();
    }

    pub fn count(self: *const Map) usize {
        return self.places.count();
    }

    pub fn contains(self: *Map, key: []const u8) bool {
        return self.places.contains(key);
    }

    pub fn get(self: *Map, key: []const u8) ?*Pair {
        const place = self.places.getEntry(key) orelse return null;
        return place.key_ptr.*;
    }

    pub fn getPtr(self: *Map, key: []const u8) ?*Value {
        return &(self.get(key) orelse return null).value;
    }

    /// The key must not be there, and is copied. After an error the value is still the caller's.
    pub fn put(self: *Map, key: []const u8, value: Value, use: Use) !*Pair {
        const pair: *Pair = try .create(self.gpa, key, value, use);
        errdefer pair.destroy(self.gpa);
        self.addPair(try self.places.makeRoom(self.gpa, key), pair);
        return pair;
    }

    fn addPair(self: *Map, room: Places.Room, pair: *Pair) void {
        const expires_at_ms = pair.value.firstExpiration() orelse never;
        room.fill(pair, expires_at_ms);
        self.expiring_count += @intFromBool(expires_at_ms != never);
    }

    /// Take a key out of the map. Its pair is for the caller to destroy.
    pub fn fetchRemove(self: *Map, key: []const u8) ?*Pair {
        const place = self.places.fetchRemove(key) orelse return null;
        self.expiring_count -= @intFromBool(place.value != never);
        return place.key;
    }

    /// Give the value of a key to `target_key` of `target`, where that is not. After an error
    /// nothing has changed.
    pub fn moveTo(self: *Map, key: []const u8, target: *Map, target_key: []const u8) !void {
        assert(!target.contains(target_key));
        const old = self.get(key).?;
        _ = try target.put(target_key, old.value, old.use);
        assert(self.fetchRemove(key) == old);
        old.destroy(self.gpa);
    }

    /// Take all keys of `other`, none of which is here. After an error both have what they had.
    pub fn takeFrom(self: *Map, other: *Map) !void {
        var count_taken: usize = 0;
        errdefer {
            var taken = other.iterator();
            for (0..count_taken) |_| _ = self.fetchRemove(taken.next().?.key());
        }
        var it = other.iterator();
        while (it.next()) |pair| : (count_taken += 1) {
            self.addPair(try self.places.makeRoom(self.gpa, pair.key()), pair);
        }
        other.places.deinit(other.gpa);
        other.* = .init(other.gpa);
    }

    /// A key has changed.
    pub fn noteChange(self: *Map, key: []const u8) void {
        const place = self.places.getEntry(key) orelse return;
        place.key_ptr.*.version +%= 1;
        self.noteExpiration(place);
    }

    /// The value may expire now, or at another time, or not any more.
    pub fn noteExpiration(self: *Map, place: Places.Entry) void {
        const expires_at_ms = place.key_ptr.*.value.firstExpiration() orelse never;
        self.expiring_count -= @intFromBool(place.value_ptr.* != never);
        self.expiring_count += @intFromBool(expires_at_ms != never);
        place.value_ptr.* = expires_at_ms;
    }

    pub fn versionOf(self: *Map, key: []const u8) ?u32 {
        const pair = self.get(key) orelse return null;
        return @max(1, pair.version);
    }

    /// Keys may be removed on the way, but not added.
    pub fn iterator(self: *const Map) Iterator {
        return .{ .places = self.places.iterator() };
    }

    pub const Iterator = struct {
        places: Places.Iterator,

        pub fn next(self: *Iterator) ?*Pair {
            const place = self.places.next() orelse return null;
            return place.key_ptr.*;
        }
    };
};

/// The field `data` of a `Storage`, which it finds from its own address. So it can be nothing else:
/// keys that belong to no storage are in a `Map`.
pub const KeyMap = struct {
    map: Map,

    pub fn init(gpa: Allocator) KeyMap {
        return .{ .map = .init(gpa) };
    }

    pub fn getPair(self: *KeyMap, key: []const u8) ?*Pair {
        const pair = self.map.get(key) orelse return null;
        const storage = self.owner();
        const is_kept = keepsExpired(storage);
        if (!hasExpired(storage, pair)) {
            if (pair.value.data == .hash and !is_kept) storage.expireFields(pair);
            storage.noteUse(pair);
            return pair;
        }
        if (!is_kept) storage.expireKey(pair);
        return null;
    }

    fn owner(self: *KeyMap) *Storage {
        return @alignCast(@fieldParentPtr("data", self));
    }

    fn hasExpired(storage: *const Storage, pair: *const Pair) bool {
        // Most keys never expire, and need no look at the clock
        if (pair.value.getExpiration() == null and pair.value.data != .hash) return false;
        return pair.value.isExpired(storage.expiryMs());
    }

    fn keepsExpired(storage: *const Storage) bool {
        return if (storage.turn) |turn| turn.keeps_expired else false;
    }

    /// Make place for a key, also where one that has expired would stay.
    pub fn removeExpired(self: *KeyMap, key: []const u8) void {
        const pair = self.map.get(key) orelse return;
        const storage = self.owner();
        if (hasExpired(storage, pair)) storage.expireKey(pair);
    }

    pub fn get(self: *KeyMap, key: []const u8) ?Value {
        return if (self.getPair(key)) |pair| pair.value else null;
    }

    pub fn getPtr(self: *KeyMap, key: []const u8) ?*Value {
        return if (self.getPair(key)) |pair| &pair.value else null;
    }

    pub fn contains(self: *KeyMap, key: []const u8) bool {
        return self.getPair(key) != null;
    }

    /// Add a key that is not there, with its whole value. The key is copied. After an error the
    /// value still belongs to the caller.
    pub fn add(self: *KeyMap, key: []const u8, value: Value) !*Value {
        self.removeExpired(key);
        return self.addMissing(key, value);
    }

    /// The same for a key that `getPair` has just not found.
    pub fn addMissing(self: *KeyMap, key: []const u8, value: Value) !*Value {
        const storage = self.owner();
        if (keepsExpired(storage)) self.removeExpired(key);
        const pair = try self.map.put(key, value, .init(storage.nowMs()));
        storage.notify(.new, "new", key);
        return &pair.value;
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

    /// Counts the keys that have expired and that nobody has looked for since.
    pub fn count(self: *const KeyMap) usize {
        return self.map.count();
    }
};
