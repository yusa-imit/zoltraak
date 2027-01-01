//! The commands that change data. Each one that succeeds goes into the append-only file and to
//! the replicas, as it is or as it says with `Call.passOn`. A replica refuses them from its own
//! clients.
//!
//! Whoever runs these records again, at the same times and on the same data, gets the same data.

const std = @import("std");
const aof_file = @import("../storage/aof_file.zig");
const command_table = @import("command_table.zig");
const redis_words = @import("redis_words.zig");
const Aof = @import("../storage/aof.zig").Aof;
const Info = command_table.Command;
const ReplicationState = @import("../storage/replication.zig").ReplicationState;
const Storage = @import("../storage/memory.zig").Storage;

const Allocator = std.mem.Allocator;

/// The commands that write nothing themselves, but may cause something that replicas get.
const may_replicate = command_table.listed(void, .{
    .{ "eval", {} },    .{ "evalsha", {} }, .{ "fcall", {} },
    .{ "pfcount", {} }, .{ "publish", {} }, .{ "spublish", {} },
});

/// Hand a command that has changed the data to the log and the replicas, for them to run it too.
/// The log need not know of messages, which change nothing.
pub fn passOn(
    storage: *Storage,
    aof: ?*Aof,
    repl: ?*ReplicationState,
    words: []const []const u8,
) !void {
    const time_ms = storage.expiryMs();
    if (aof) |log| log.append(storage.index, time_ms, words);
    const replicas = repl orelse return;
    if (!replicas.passesOn()) return;
    var arena: std.heap.ArenaAllocator = .init(storage.allocator);
    defer arena.deinit();
    var bytes: std.ArrayList(u8) = .empty;
    const commands: []const []const []const u8 = if (replicas.has_redis)
        try redis_words.of(arena.allocator(), storage, words)
    else
        &.{words};
    for (commands) |command| {
        try aof_file.writeCommand(.init(&bytes, arena.allocator()), command);
    }
    replicas.propagate(storage.index, time_ms, bytes.items);
}

/// Whether CLIENT PAUSE WRITE holds a command back.
pub fn mayReplicate(words: []const []const u8) bool {
    const info = command_table.findCalled(words) orelse return false;
    return info.hasFlag("write") or may_replicate[info.number] != null;
}

/// Whether a command can change data. `info` is what the table has of it.
pub fn isWrite(info: *const Info, words: []const []const u8) bool {
    if (!info.hasFlag("write")) return false;
    // These only read unless they store what they find
    if (std.mem.eql(u8, info.name, "sort")) return sortDestination(words) != null;
    for ([_][]const u8{ "georadius", "georadiusbymember" }) |name| {
        if (!std.mem.eql(u8, info.name, name)) continue;
        // The key and the area come first
        return findOption(words, 5, "STORE") != null or findOption(words, 5, "STOREDIST") != null;
    }
    return true;
}

/// The index of `option`, looking from the word `start` on.
fn findOption(words: []const []const u8, start: usize, option: []const u8) ?usize {
    for (words[@min(start, words.len)..], start..) |word, index| {
        if (std.ascii.eqlIgnoreCase(word, option)) return index;
    }
    return null;
}

/// Where SORT stores its result, or null if it only returns it.
fn sortDestination(words: []const []const u8) ?[]const u8 {
    const eql = std.ascii.eqlIgnoreCase;
    var destination: ?[]const u8 = null;
    var index: usize = 2;
    while (index + 1 < words.len) : (index += 1) {
        const option = words[index];
        if (eql(option, "LIMIT")) index += 2;
        if (eql(option, "BY") or eql(option, "GET")) index += 1;
        if (eql(option, "STORE")) {
            index += 1;
            destination = words[index];
        }
    }
    return destination;
}
