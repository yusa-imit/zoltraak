//! The keys of slots that are on their way to this group (`cluster.zig` says which these are, and
//! `migration.zig` sends them). They are in a database of their own, as commands without keys, such
//! as FLUSHALL, must not reach them: the group that sends them still has the slots.
//!
//! What a key gets is in the log of the group as RESTORE and DEL, like any other change.
//!
//! Allocation: the values.

const std = @import("std");
const Cluster = @import("cluster.zig").Cluster;
const Storage = @import("../storage/memory.zig").Storage;
const Value = @import("../storage/memory.zig").Value;
const value_dump = @import("../storage/value_dump.zig");
const Map = @import("../storage/key_map.zig").Map;

/// No client can select it in a cluster.
pub const database = 1;

/// The group has the slots now: put all keys to the others. There they are in nobody's way, as a
/// group has no keys of slots that it does not have (`strays.zig`).
pub fn take(from: *Storage, to: *Storage) error{OutOfMemory}!void {
    if (to.data.count() == 0) return std.mem.swap(Map, &from.data.map, &to.data.map);
    var keys = from.data.iterator();
    while (keys.next()) |entry| try from.moveKey(entry.key_ptr.*, to, entry.key_ptr.*);
}

pub const Error = error{ InvalidFacts, OutOfMemory };

/// Read a value as DUMP writes it.
pub fn read(storage: *Storage, bytes: []const u8, expires_at: i64) Error!Value {
    return value_dump.read(storage.allocator, bytes, .{
        .expires_at = if (expires_at == 0) null else expires_at,
        .integers_max = storage.setIntegersMax(),
    }) catch |err| if (err == error.OutOfMemory) error.OutOfMemory else error.InvalidFacts;
}

/// The value of a key has come in parts, which are a string up to now.
pub fn join(storage: *Storage, whole: *const Cluster.Whole) Error!void {
    const parts = storage.data.map.getPtr(whole.key) orelse return error.InvalidFacts;
    if (parts.* != .string) return error.InvalidFacts;
    var value = try read(storage, parts.string.data, whole.expires_at);
    errdefer value.deinit(storage.allocator);
    storage.destroyKey(whole.key);
    try storage.put(whole.key, value);
}
