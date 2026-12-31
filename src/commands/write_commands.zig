//! The commands that change data. Each one that succeeds goes into the append-only file and to
//! the replicas, and a replica refuses them from its own clients.
//!
//! Whoever runs these records again, at the same times and on the same data, gets the same data.
//! That is why a command that depends on chance, on the order inside a set, or on another server
//! is recorded as what it did.

const std = @import("std");
const aof_file = @import("../storage/aof_file.zig");
const command_table = @import("command_table.zig");
const Aof = @import("../storage/aof.zig").Aof;
const Info = command_table.Command;
const ReplicationState = @import("../storage/replication.zig").ReplicationState;
const Storage = @import("../storage/memory.zig").Storage;

const Allocator = std.mem.Allocator;

/// The commands that write nothing themselves, but may cause something that replicas get.
const may_replicate = std.StaticStringMap(void).initComptime(.{
    .{"eval"}, .{"evalsha"}, .{"fcall"}, .{"pfcount"}, .{"publish"}, .{"spublish"},
});

/// Hand a command that has changed the data to the log and the replicas, for them to run it too.
/// The log need not know of messages, which change nothing.
pub fn passOn(
    storage: *const Storage,
    aof: ?*Aof,
    repl: ?*ReplicationState,
    words: []const []const u8,
) !void {
    const time_ms = storage.expiryMs();
    if (aof) |log| log.append(storage.index, time_ms, words);
    const replicas = repl orelse return;
    if (!replicas.passesOn()) return;
    var bytes: std.ArrayList(u8) = .empty;
    defer bytes.deinit(storage.allocator);
    try aof_file.writeCommand(.init(&bytes, storage.allocator), words);
    replicas.propagate(storage.index, time_ms, bytes.items);
}

/// Whether CLIENT PAUSE WRITE holds a command back.
pub fn mayReplicate(words: []const []const u8) bool {
    const info = command_table.findCalled(words) orelse return false;
    return info.hasFlag("write") or may_replicate.has(info.name);
}

/// The commands that pop from the first of their keys that has something, and reply with its name.
const pops_from_one = nameSet("BLMPOP BLPOP BRPOP BZMPOP BZPOPMAX BZPOPMIN LMPOP ZMPOP");

fn nameSet(comptime text: []const u8) std.StaticStringMap(void) {
    return .initComptime(keys: {
        @setEvalBranchQuota(10_000);
        var keys: []const struct { []const u8 } = &.{};
        var it = std.mem.tokenizeAny(u8, text, " \n");
        while (it.next()) |name| keys = keys ++ .{.{name}};
        break :keys keys;
    });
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

/// The command to record for a write command that has just run on `storage` and changed something,
/// or null if that is over. `name` is its first word in upper case. What is not in `words` is
/// allocated with `arena`.
pub fn record(
    arena: Allocator,
    storage: *Storage,
    name: []const u8,
    words: []const []const u8,
    reply: []const u8,
) !?[]const []const u8 {
    if (std.mem.eql(u8, name, "MIGRATE")) return recordMigrate(arena, storage, words);
    if (std.mem.eql(u8, name, "SPOP")) return recordSpop(arena, words[1], reply);
    if (std.mem.eql(u8, name, "SORT")) {
        return try recordResult(arena, storage, sortDestination(words).?);
    }
    if (std.mem.eql(u8, name, "XREADGROUP")) {
        // It has waited already. XREADGROUP GROUP group consumer [BLOCK time] ... STREAMS ...
        const end = findOption(words, 4, "STREAMS").?;
        const index = findOption(words[0..end], 4, "BLOCK") orelse return words;
        return try std.mem.concat(arena, []const u8, &.{ words[0..index], words[index + 2 ..] });
    }
    return words;
}

/// The key that a command of `pops_from_one` has popped from, or null for every other command.
/// `reply` is an array that starts with the key.
pub fn poppedKey(name: []const u8, reply: []const u8) ?[]const u8 {
    if (!pops_from_one.has(name)) return null;
    const header_end = std.mem.indexOf(u8, reply, "\r\n$") orelse return null;
    const length = reply[header_end + 3 ..];
    const length_end = std.mem.indexOf(u8, length, "\r\n") orelse return null;
    const count = std.fmt.parseInt(usize, length[0..length_end], 10) catch return null;
    return length[length_end + 2 ..][0..count];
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

/// SORT may find the elements in any order if they are those of a set, so record the result.
fn recordResult(arena: Allocator, storage: *Storage, key: []const u8) ![]const []const u8 {
    const dump = try storage.dumpValue(arena, key) orelse
        return arena.dupe([]const u8, &.{ "DEL", key });
    return arena.dupe([]const u8, &.{ "RESTORE", key, "0", dump, "REPLACE" });
}

/// MIGRATE moves keys to another server, which has nothing to do with this one after that:
/// MIGRATE host port key|"" database timeout [COPY] [REPLACE] ... [KEYS key ...]
fn recordMigrate(
    arena: Allocator,
    storage: *Storage,
    words: []const []const u8,
) !?[]const []const u8 {
    if (words.len < 6) return null;
    const keys = for (words[6..], 7..) |word, index| {
        if (std.ascii.eqlIgnoreCase(word, "KEYS")) break words[index..];
    } else words[3..4];
    var gone = std.ArrayList([]const u8).empty;
    try gone.append(arena, "DEL");
    for (keys) |key| {
        if (!storage.data.contains(key)) try gone.append(arena, key);
    }
    return if (gone.items.len > 1) gone.items else null;
}

/// SPOP removes any members, so record which ones they were: the reply is one or an array of them.
fn recordSpop(arena: Allocator, key: []const u8, reply: []const u8) !?[]const []const u8 {
    var words: std.ArrayList([]const u8) = .empty;
    try words.appendSlice(arena, &.{ "SREM", key });
    var rest = reply;
    while (std.mem.findScalar(u8, rest, '$')) |start| {
        const line_end = std.mem.findPos(u8, rest, start, "\r\n").?;
        const len = try std.fmt.parseInt(usize, rest[start + 1 .. line_end], 10);
        const member = rest[line_end + 2 ..][0..len];
        try words.append(arena, member);
        rest = rest[line_end + 2 + len + 2 ..];
    }
    return if (words.items.len > 2) words.items else null;
}
