//! The databases of a server, and the values that their keys have.
//!
//! Whoever uses a database has the turn, see `command_turn.zig`.
//!
//! Allocation: a `Value` has its content with the allocator of its database, which frees it.

const std = @import("std");
const clock = @import("../utils/clock.zig");
const json_value = @import("json_value.zig");
const notifications = @import("notifications.zig");
const redis_registers = @import("redis_registers.zig");
const tracking = @import("tracking.zig");
const value_dump = @import("value_dump.zig");

const assert = std.debug.assert;
const CommandTurn = @import("command_turn.zig").CommandTurn;
const Config = @import("config.zig").Config;
const HashFields = @import("hash_fields.zig").HashFields;
const KeyMap = @import("key_map.zig").KeyMap;
const ListElements = @import("list_elements.zig").ListElements;
const Map = @import("key_map.zig").Map;
const PubSub = @import("pubsub.zig").PubSub;
const ServerState = @import("server_state.zig").ServerState;
const SetMembers = @import("set_members.zig").SetMembers;
const SortedMembers = @import("sorted_members.zig").SortedMembers;
const Stream = @import("stream.zig").Stream;
pub const HyperLogLog = @import("hyper_log_log.zig").HyperLogLog;

pub const ValueType = enum {
    string,
    list,
    set,
    hash,
    sorted_set,
    stream,
    hyperloglog,
    json,
};

/// What a key has. The database keeps one for each key, so what is large in it has to be allocated
/// on its own.
pub const Value = union(ValueType) {
    string: StringValue,
    list: ListValue,
    set: SetValue,
    hash: HashValue,
    sorted_set: SortedSetValue,
    stream: StreamValue,
    hyperloglog: HyperLogLogValue,
    json: JsonValue,

    pub const StringValue = struct {
        data: []u8,
        expires_at: ?i64,

        pub fn deinit(self: *StringValue, allocator: std.mem.Allocator) void {
            allocator.free(self.data);
        }

        /// Make it longer, with zeros at the end, or shorter.
        pub fn resize(self: *StringValue, allocator: std.mem.Allocator, len: usize) !void {
            const len_before = self.data.len;
            self.data = try allocator.realloc(self.data, len);
            if (len > len_before) @memset(self.data[len_before..], 0);
        }
    };

    /// Data that is hardly more than a pointer.
    fn Small(comptime Data: type) type {
        return struct {
            data: Data,
            /// That of the key. The fields of a hash have their own.
            expires_at: ?i64,

            pub fn deinit(self: *Small(Data), allocator: std.mem.Allocator) void {
                self.data.deinit(allocator);
            }
        };
    }

    /// Data that has a block of its own, because the database keeps a `Value` for each key, and
    /// most keys have texts.
    fn Boxed(comptime Data: type) type {
        return struct {
            data: *Data,
            expires_at: ?i64,

            /// Takes `data`, also if there is no memory for that: then it is freed.
            pub fn init(
                allocator: std.mem.Allocator,
                data: Data,
                expires_at: ?i64,
            ) std.mem.Allocator.Error!Boxed(Data) {
                const place = allocator.create(Data) catch |err| {
                    var refused = data;
                    refused.deinit(allocator);
                    return err;
                };
                place.* = data;
                return .{ .data = place, .expires_at = expires_at };
            }

            pub fn deinit(self: *Boxed(Data), allocator: std.mem.Allocator) void {
                self.data.deinit(allocator);
                allocator.destroy(self.data);
            }
        };
    }

    // One of these that is a value of a database has at least one element, but for a stream.
    pub const ListValue = Boxed(ListElements);
    pub const SetValue = Boxed(SetMembers);
    pub const HashValue = Small(HashFields);
    pub const SortedSetValue = Boxed(SortedMembers);
    pub const StreamValue = Boxed(Stream);
    pub const JsonValue = Boxed(json_value.Value);

    pub const HyperLogLogValue = Small(HyperLogLog);

    /// Deinitialize value and free all associated memory
    pub fn deinit(self: *Value, allocator: std.mem.Allocator) void {
        switch (self.*) {
            inline else => |*value| value.deinit(allocator),
        }
    }

    /// When the key expires, in Unix milliseconds, or null if it does not.
    pub fn getExpiration(self: *const Value) ?i64 {
        return switch (self.*) {
            inline else => |*value| value.expires_at,
        };
    }

    pub fn setExpiration(self: *Value, expires_at: ?i64) void {
        switch (self.*) {
            inline else => |*value| value.expires_at = expires_at,
        }
    }

    /// When the value or the first of its fields expires, or a time before that. Null if nothing
    /// of it does.
    pub fn firstExpiration(self: *const Value) ?i64 {
        const fields_ms = if (self.* == .hash) self.hash.data.expiresFrom() else null;
        const value_ms = self.getExpiration() orelse return fields_ms;
        return @min(value_ms, fields_ms orelse return value_ms);
    }

    /// Whether the value has expired as a whole, or as a hash that has no field left.
    pub fn isExpired(self: *const Value, now: i64) bool {
        if (self.getExpiration()) |expires_at| if (expires_at <= now) return true;
        return self.* == .hash and self.hash.data.count(now) == 0;
    }
};

comptime {
    assert(@sizeOf(Value) <= 40);
}

/// One of the databases of a server.
pub const Storage = struct {
    allocator: std.mem.Allocator,
    io: std.Io,
    data: KeyMap,
    /// Which of the databases of the server this is.
    index: u16,
    /// What all databases of a server share. `config` points into it.
    server: *ServerState,
    config: *Config,
    pubsub_state: ?*PubSub,
    /// How the commands of a server take turns. Null outside a server.
    turn: ?*CommandTurn = null,

    /// A database without a server, with a `ServerState` of its own. `port` and `bind` are what
    /// CONFIG GET says about where the server listens.
    pub fn init(allocator: std.mem.Allocator, io: std.Io, port: u16, bind: []const u8) !*Storage {
        const server = try ServerState.create(allocator, io, port, bind);
        errdefer server.destroy();
        const storage = try allocator.create(Storage);
        errdefer allocator.destroy(storage);
        try storage.initInPlace(server, 0);
        return storage;
    }

    /// A database of `server`, in memory that the caller owns. Pair it with `deinitInPlace`. It
    /// must not move, because `KeyMap` finds it by its address.
    pub fn initInPlace(storage: *Storage, server: *ServerState, index: u16) !void {
        const allocator = server.gpa;
        const io = server.io;
        storage.* = .{
            .allocator = allocator,
            .io = io,
            .data = .init(allocator),
            .index = index,
            .server = server,
            .config = server.config,
            .pubsub_state = null,
        };
        assert(storage.data.count() == 0);
    }

    /// Exchange the keys of two databases (SWAPDB).
    pub fn swapContents(self: *Storage, other: *Storage) void {
        assert(self != other);
        assert(self.server == other.server);
        std.mem.swap(KeyMap, &self.data, &other.data);
    }

    /// Tell the subscribers of keyspace events what has happened to a key.
    pub fn notify(
        self: *Storage,
        class: notifications.NotificationFlag,
        event: []const u8,
        key: []const u8,
    ) void {
        const pubsub = self.pubsub_state orelse return;
        const gpa = self.allocator;
        notifications.notify(gpa, self.config, pubsub, self.index, class, key, event);
    }

    /// Counterpart of `init`.
    pub fn deinit(self: *Storage) void {
        const allocator = self.allocator;
        const server = self.server;
        // A value that waits to be freed in the background does not need its database
        self.deinitInPlace();
        allocator.destroy(self);
        server.destroy();
    }

    /// Counterpart of `initInPlace`. Frees neither `self` nor what the databases share.
    pub fn deinitInPlace(self: *Storage) void {
        freeKeys(self.allocator, &self.data.map);
        self.* = undefined;
    }

    /// Remove a key and free it with its value.
    pub fn destroyKey(self: *Storage, key: []const u8) void {
        var kv = self.data.map.fetchRemove(key) orelse return;
        self.allocator.free(kv.key);
        kv.value.deinit(self.allocator);
    }

    /// The same for a command that removes it, so that others hear of it.
    pub fn removeKey(self: *Storage, key: []const u8) void {
        self.destroyKey(key);
        self.noteChange(key);
        self.notify(.generic, "del", key);
    }

    /// Remove a key, and let another thread free its value.
    pub fn destroyKeyLater(self: *Storage, key: []const u8) void {
        const kv = self.data.map.fetchRemove(key) orelse return;
        self.allocator.free(kv.key);
        self.server.lazyfree_task.submit(.{ .value = kv.value });
    }

    /// Remove all keys, and free them at once or let another thread do it.
    pub fn destroyAll(self: *Storage, when: enum { now, later }) void {
        var keys = self.data.takeAll();
        if (when == .later) return self.server.lazyfree_task.submit(.{ .keys = keys });
        freeKeys(self.allocator, &keys);
    }

    fn freeKeys(gpa: std.mem.Allocator, keys: *Map) void {
        var it = keys.iterator();
        while (it.next()) |entry| {
            gpa.free(entry.key_ptr.*);
            entry.value_ptr.deinit(gpa);
        }
        keys.deinit();
    }

    /// Give the value of a key to another one, in this database or in another one of its server.
    /// What `target_key` had before is gone.
    pub fn moveKey(self: *Storage, key: []const u8, target: *Storage, target_key: []const u8) !void {
        assert(self != target or !std.mem.eql(u8, key, target_key));
        assert(self.server == target.server);
        const gpa = self.allocator;
        const owned_key = try gpa.dupe(u8, target_key);
        errdefer gpa.free(owned_key);
        target.destroyKey(target_key);
        gpa.free(try self.data.map.moveTo(key, &target.data.map, owned_key));
        target.notify(.new, "new", target_key);
    }

    /// Free the fields of a hash that have expired.
    pub fn expireFields(self: *Storage, entry: KeyMap.Entry) void {
        const fields = &entry.value_ptr.hash.data;
        if (fields.expiresFrom() == null) return;
        if (fields.dropExpired(self.allocator, self.expiryMs()) == 0) return;
        assert(fields.storedCount() > 0); // Else the key has expired.
    }

    /// Remove a key that has expired and free its value.
    pub fn expireEntry(self: *Storage, entry: KeyMap.Entry) void {
        const key = entry.key_ptr.*;
        self.notify(.expired, "expired", key);
        self.server.tracking.keyChanged(key, tracking.nobody);
        if (self.turn) |turn| turn.keyChanged(self, key);
        self.server.statistics.expired_count += 1;
        const is_lazy = self.config.frees_later.expired;
        if (is_lazy) self.destroyKeyLater(key) else self.destroyKey(key);
    }

    /// Remove a key to make room for others, and free its value.
    pub fn evictKey(self: *Storage, key: []const u8) void {
        self.notify(.evicted, "evicted", key);
        self.server.tracking.keyChanged(key, tracking.nobody);
        if (self.turn) |turn| turn.keyChanged(self, key);
        self.server.statistics.evicted_count += 1;
        const is_lazy = self.config.frees_later.evicted;
        if (is_lazy) self.destroyKeyLater(key) else self.destroyKey(key);
    }

    /// A command has come across a key.
    pub fn noteUse(self: *Storage, slot: *Map.Slot) void {
        if (self.turn) |turn| {
            // To look for a key more than once in a command is one use
            if (turn.leaves_no_touch or slot.use.command == turn.command_number) return;
            slot.use.command = turn.command_number;
        }
        slot.use.note(&self.config.limits, self.nowMs(), self.server.random());
    }

    // Values of any type

    fn Payload(comptime tag: ValueType) type {
        return @FieldType(Value, @tagName(tag));
    }

    fn FindError(comptime tag: ValueType) type {
        const changes_form = tag == .string or tag == .hyperloglog;
        return if (changes_form) error{ WrongType, OutOfMemory } else error{WrongType};
    }

    /// The value of a key that has to be of one type, or null if there is no such key.
    pub fn find(
        self: *Storage,
        key: []const u8,
        comptime tag: ValueType,
    ) FindError(tag)!?*Payload(tag) {
        const entry = self.data.getEntry(key) orelse return null;
        switch (tag) {
            .string => try redis_registers.toString(self.allocator, entry.value_ptr),
            .hyperloglog => try redis_registers.fromString(self.allocator, entry.value_ptr),
            else => {},
        }
        return switch (entry.value_ptr.*) {
            tag => |*value| value,
            else => error.WrongType,
        };
    }

    /// The same for a command that a client reads with, which counts how often it finds something.
    pub fn read(
        self: *Storage,
        key: []const u8,
        comptime tag: ValueType,
    ) FindError(tag)!?*Payload(tag) {
        return if (self.readAny(key) != null) self.find(key, tag) else null;
    }

    /// The same for a command that takes a value of any type.
    pub fn readAny(self: *Storage, key: []const u8) ?*Value {
        const value = self.data.getPtr(key);
        self.server.statistics.countRead(value != null);
        if (value == null) self.notify(.missed, "keymiss", key);
        return value;
    }

    /// Give a key a value in place of the one that it has. The value belongs to the database then,
    /// or is freed if there is no memory for the key.
    pub fn put(self: *Storage, key: []const u8, value: Value) !void {
        errdefer {
            var refused = value;
            refused.deinit(self.allocator);
        }
        if (self.data.getEntry(key)) |entry| {
            var old_value = entry.value_ptr.*;
            entry.value_ptr.* = value;
            self.data.map.noteExpiration(self.data.map.places.getPtr(key).?);
            if (self.config.frees_later.replaced) {
                self.server.lazyfree_task.submit(.{ .value = old_value });
            } else {
                old_value.deinit(self.allocator);
            }
            return;
        }
        const owned = try self.allocator.dupe(u8, key);
        errdefer self.allocator.free(owned);
        try self.data.put(owned, value);
    }

    /// Give a key a copy of a text.
    pub fn putText(self: *Storage, key: []const u8, text: []const u8, expires_at: ?i64) !void {
        const data = try self.allocator.dupe(u8, text);
        try self.put(key, .{ .string = .{ .data = data, .expires_at = expires_at } });
    }

    /// The value of a key that has to be a list, which is a new one if there is no such key. Then
    /// the caller has to put an element into it, or to remove the key again.
    pub fn findOrMakeList(self: *Storage, key: []const u8) !*Value.ListValue {
        if (try self.find(key, .list)) |list| return list;
        try self.put(key, .{ .list = try .init(self.allocator, .empty, null) });
        return (try self.find(key, .list)).?;
    }

    /// The same for a set.
    pub fn findOrMakeSet(self: *Storage, key: []const u8) !*Value.SetValue {
        if (try self.find(key, .set)) |set_value| return set_value;
        try self.put(key, .{ .set = try .init(self.allocator, .init(self.allocator), null) });
        return (try self.find(key, .set)).?;
    }

    /// The same for a sorted set.
    pub fn findOrMakeSortedSet(self: *Storage, key: []const u8) !*Value.SortedSetValue {
        if (try self.find(key, .sorted_set)) |sorted_set| return sorted_set;
        try self.put(key, .{ .sorted_set = try .init(self.allocator, .empty, null) });
        return (try self.find(key, .sorted_set)).?;
    }

    /// A new stream under a key that is not there. It may stay empty.
    pub fn makeStream(self: *Storage, key: []const u8) !*Value.StreamValue {
        try self.put(key, .{ .stream = try .init(self.allocator, .empty, null) });
        return (try self.find(key, .stream)).?;
    }

    /// More members than that are never kept as numbers.
    pub fn setIntegersMax(self: *Storage) usize {
        return self.config.count("set-max-intset-entries");
    }

    /// The same for a string. An empty one may stay.
    pub fn findOrMakeString(self: *Storage, key: []const u8) !*Value.StringValue {
        if (try self.find(key, .string)) |string| return string;
        try self.put(key, .{ .string = .{ .data = &.{}, .expires_at = null } });
        return (try self.find(key, .string)).?;
    }

    /// The same for a hash. Until it has a field, nobody else finds it.
    pub fn findOrMakeHash(self: *Storage, key: []const u8) !*Value.HashValue {
        if (try self.find(key, .hash)) |hash| return hash;
        try self.put(key, .{ .hash = .{ .data = .empty, .expires_at = null } });
        return &self.data.map.getPtr(key).?.hash;
    }

    /// No command makes a string longer than that.
    pub fn stringLengthMax(self: *Storage) usize {
        return self.config.count("proto-max-bulk-len");
    }

    /// A key has another value, or is gone. Count that, and tell whoever waits for the key,
    /// watches it or has a copy of its value.
    pub fn noteChange(self: *Storage, key: []const u8) void {
        self.data.map.noteChange(key);
        self.countChange();
        const turn = self.turn orelse return;
        turn.keyChanged(self, key);
        // A client cannot know what its script changes. Redis tells it only with BCAST
        const is_known = self.server.scripts.running == null and turn.client != null;
        const source = if (is_known) turn.client.?.id else tracking.nobody;
        self.server.tracking.keyChanged(key, source);
    }

    /// Something of a key has changed that is not its value, like a group of a stream. A command
    /// that waits for the key may need that.
    pub fn noteInnerChange(self: *Storage, key: []const u8) void {
        self.countChange();
        if (self.turn) |turn| turn.wakeWaits(self, key);
    }

    /// The database has got the keys of another one, or none.
    pub fn noteOtherKeys(self: *Storage) void {
        if (self.turn) |turn| turn.everythingChanged(self);
    }

    /// What the options of EXPIRE and HEXPIRE say about what expires at `current`, or never.
    pub fn mayExpireAt(current: ?i64, wanted: i64, options: u8) bool {
        const nx_flag = (options & 1) != 0; // NX: set expiry only if field has no expiry
        const xx_flag = (options & 2) != 0; // XX: set expiry only if field has expiry
        const gt_flag = (options & 4) != 0; // GT: set expiry only if new expiry > current
        const lt_flag = (options & 8) != 0; // LT: set expiry only if new expiry < current
        const expires_at = current orelse return !xx_flag and !gt_flag;
        if (nx_flag) return false;
        if (gt_flag and wanted <= expires_at) return false;
        if (lt_flag and wanted >= expires_at) return false;
        return true;
    }

    /// The number of keys, with those that have expired and are not gone yet, as in Redis.
    pub fn dbSize(self: *const Storage) usize {
        return self.data.count();
    }

    /// The value of a key as DUMP gives it, or null if there is no such key.
    pub fn dumpValue(self: *Storage, gpa: std.mem.Allocator, key: []const u8) !?[]u8 {
        const value = self.data.getPtr(key) orelse return null;
        return try value_dump.write(gpa, value, self.nowMs());
    }

    /// What time it is for the command that is running, in Unix milliseconds.
    pub fn nowMs(self: *const Storage) i64 {
        if (self.turn) |turn| return turn.clock.nowMs(self.io);
        return clock.unix_ms(self.io);
    }

    /// The time by which something has expired, for the command that is running.
    pub fn expiryMs(self: *const Storage) i64 {
        if (self.turn) |turn| return turn.clock.expiryMs(self.io);
        return clock.unix_ms(self.io);
    }

    /// Something has changed that the next file will have and the last one has not.
    pub fn countChange(self: *Storage) void {
        _ = self.server.dirty_count.fetchAdd(1, .monotonic);
    }
};
