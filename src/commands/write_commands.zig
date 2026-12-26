//! The commands that change data. Each one that succeeds goes into the append-only file and to
//! the replicas, and a replica refuses them from its own clients.
//!
//! Whoever runs these records again, at the same times and on the same data, gets the same data.
//! That is why a command that depends on chance, on the order inside a set, or on another server
//! is recorded as what it did.

const std = @import("std");
const command_table = @import("command_table.zig");
const Aof = @import("../storage/aof.zig").Aof;
const Parser = @import("../protocol/parser.zig").Parser;
const ReplicationState = @import("../storage/replication.zig").ReplicationState;
const RespValue = @import("../protocol/parser.zig").RespValue;
const Storage = @import("../storage/memory.zig").Storage;
const Writer = @import("../protocol/writer.zig").Writer;

const Allocator = std.mem.Allocator;

const names =
    \\COPY DEL EXPIRE EXPIREAT FLUSHALL FLUSHDB MIGRATE MOVE PERSIST PEXPIRE PEXPIREAT RENAME
    \\RENAMENX RESTORE SORT SWAPDB UNLINK
    \\
    \\APPEND BITFIELD BITOP DECR DECRBY DELEX GETDEL GETEX GETSET INCR INCRBY INCRBYFLOAT MSET
    \\MSETEX MSETNX PSETEX SET SETBIT SETEX SETNX SETRANGE
    \\
    \\BLMOVE BLMPOP BLPOP BRPOP BRPOPLPUSH LINSERT LMOVE LMPOP LPOP LPUSH LPUSHX LREM LSET LTRIM
    \\RPOP RPOPLPUSH RPUSH RPUSHX
    \\
    \\SADD SDIFFSTORE SINTERSTORE SMOVE SPOP SREM SUNIONSTORE
    \\
    \\HDEL HEXPIRE HEXPIREAT HGETDEL HGETEX HINCRBY HINCRBYFLOAT HMSET HPERSIST HPEXPIRE
    \\HPEXPIREAT HSET HSETEX HSETNX
    \\
    \\BZMPOP BZPOPMAX BZPOPMIN GEOADD GEORADIUS GEORADIUSBYMEMBER GEOSEARCHSTORE ZADD ZDIFFSTORE
    \\ZINCRBY ZINTERSTORE ZMPOP ZPOPMAX ZPOPMIN ZRANGESTORE ZREM ZREMRANGEBYLEX ZREMRANGEBYRANK
    \\ZREMRANGEBYSCORE ZUNIONSTORE
    \\
    \\XACK XACKDEL XADD XAUTOCLAIM XCFGSET XCLAIM XDEL XDELEX XGROUP XREADGROUP XSETID XTRIM
    \\
    \\PFADD PFMERGE BF.ADD BF.INSERT BF.LOADCHUNK BF.MADD BF.RESERVE CF.ADD CF.ADDNX CF.DEL
    \\CF.INSERT CF.INSERTNX CF.LOADCHUNK CF.RESERVE CMS.INCRBY CMS.INITBYDIM CMS.INITBYPROB
    \\CMS.MERGE TDIGEST.ADD TDIGEST.CREATE TDIGEST.MERGE TDIGEST.RESET TOPK.ADD TOPK.INCRBY
    \\TOPK.RESERVE
    \\
    \\JSON.ARRAPPEND JSON.ARRINSERT JSON.ARRPOP JSON.ARRTRIM JSON.CLEAR JSON.DEL JSON.FORGET
    \\JSON.MERGE JSON.MSET JSON.NUMINCRBY JSON.NUMMULTBY JSON.SET JSON.STRAPPEND JSON.TOGGLE
    \\
    \\TS.ADD TS.ALTER TS.CREATE TS.CREATERULE TS.DECRBY TS.DEL TS.DELETERULE TS.INCRBY TS.MADD
    \\
    \\VADD VREM VSETATTR
    \\
    \\FUNCTION
;

const write_commands = nameSet(names);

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
    const time_ms = storage.nowMs();
    if (aof) |log| log.append(storage.index, time_ms, words);
    const replicas = repl orelse return;
    if (replicas.role != .primary or replicas.replicas.items.len == 0) return;
    var w = Writer.init(storage.allocator);
    defer w.deinit();
    const bytes = try w.writeArrayOfBulkStrings(words);
    defer storage.allocator.free(bytes);
    replicas.propagate(storage.index, time_ms, bytes);
}

/// Whether CLIENT PAUSE WRITE holds a command back.
pub fn mayReplicate(words: []const []const u8) bool {
    const info = command_table.findCalled(words) orelse return false;
    return info.hasFlag("write") or may_replicate.has(info.name);
}

/// The commands that count what they have changed, so that zero says that they have done nothing.
const zero_says_unchanged = nameSet("XACK XDEL XTRIM");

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

/// Whether `command` can change data. `name` is its first word in upper case.
pub fn isWrite(name: []const u8, command: []const RespValue) bool {
    if (!write_commands.has(name)) return false;
    // These only read unless they store what they find
    if (std.mem.eql(u8, name, "SORT")) return sortDestination(command) != null;
    if (std.mem.eql(u8, name, "GEORADIUS") or std.mem.eql(u8, name, "GEORADIUSBYMEMBER")) {
        // The key and the area come first
        return findOption(command, 5, "STORE") != null or
            findOption(command, 5, "STOREDIST") != null;
    }
    if (std.mem.eql(u8, name, "FUNCTION")) {
        if (command.len < 2 or command[1] != .bulk_string) return false;
        for ([_][]const u8{ "DELETE", "FLUSH", "LOAD", "RESTORE" }) |subcommand| {
            if (std.ascii.eqlIgnoreCase(command[1].bulk_string, subcommand)) return true;
        }
        return false;
    }
    return true;
}

/// Whether the reply to a write command says that it has changed something.
pub fn repliesWithChange(name: []const u8, reply: []const u8) bool {
    // Even if it failed, it may have moved some of the keys
    if (std.mem.eql(u8, name, "MIGRATE")) return true;
    if (std.mem.startsWith(u8, reply, "-") or isNull(reply)) return false;
    return !std.mem.eql(u8, reply, ":0\r\n") or !zero_says_unchanged.has(name);
}

/// The command to record for a write command that has just run on `storage` and changed something,
/// or null if that is over. The words point into `command` or are allocated with `arena`.
pub fn record(
    arena: Allocator,
    storage: *Storage,
    name: []const u8,
    command: []const RespValue,
    reply: []const u8,
) !?[]const []const u8 {
    const words = try arena.alloc([]const u8, command.len);
    for (words, command) |*word, value| word.* = switch (value) {
        .bulk_string, .simple_string => |text| text,
        .integer => |number| try std.fmt.allocPrint(arena, "{d}", .{number}),
        else => return error.InvalidCommand,
    };
    if (std.mem.eql(u8, name, "MIGRATE")) return recordMigrate(arena, storage, words);
    if (std.mem.eql(u8, name, "SPOP")) return recordSpop(arena, words[1], reply);
    if (std.mem.eql(u8, name, "SORT")) {
        return try recordResult(arena, storage, sortDestination(command).?);
    }
    if (std.mem.eql(u8, name, "XREADGROUP")) {
        // It has waited already. XREADGROUP GROUP group consumer [BLOCK time] ... STREAMS ...
        const end = findOption(command, 4, "STREAMS").?;
        const index = findOption(command[0..end], 4, "BLOCK") orelse return words;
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

fn isNull(reply: []const u8) bool {
    for ([_][]const u8{ "$-1\r\n", "*-1\r\n", "_\r\n" }) |null_reply| {
        if (std.mem.eql(u8, reply, null_reply)) return true;
    }
    return false;
}

/// The index of `option` in `command`, looking from the word `start` on.
fn findOption(command: []const RespValue, start: usize, option: []const u8) ?usize {
    if (command.len <= start) return null;
    for (command[start..], start..) |value, index| {
        if (value != .bulk_string) continue;
        if (std.ascii.eqlIgnoreCase(value.bulk_string, option)) return index;
    }
    return null;
}

/// Where SORT stores its result, or null if it only returns it.
fn sortDestination(command: []const RespValue) ?[]const u8 {
    var destination: ?[]const u8 = null;
    var index: usize = 2;
    while (index + 1 < command.len) : (index += 1) {
        if (command[index] != .bulk_string or command[index + 1] != .bulk_string) return null;
        const option = command[index].bulk_string;
        if (std.ascii.eqlIgnoreCase(option, "LIMIT")) index += 2;
        if (std.ascii.eqlIgnoreCase(option, "BY") or std.ascii.eqlIgnoreCase(option, "GET")) {
            index += 1;
        }
        if (std.ascii.eqlIgnoreCase(option, "STORE")) {
            index += 1;
            destination = command[index].bulk_string;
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

/// SPOP removes any members, so record which ones they were.
fn recordSpop(arena: Allocator, key: []const u8, reply: []const u8) !?[]const []const u8 {
    var parser = Parser.init(arena);
    const single = [_]RespValue{try parser.parse(reply)};
    const members: []const RespValue = switch (single[0]) {
        .array => |members| members,
        .set => |members| members,
        else => &single,
    };
    if (members.len == 0) return null;
    const words = try arena.alloc([]const u8, 2 + members.len);
    words[0] = "SREM";
    words[1] = key;
    for (words[2..], members) |*word, member| word.* = member.bulk_string;
    return words;
}
