//! The commands that change data. Each one that succeeds goes into the append-only file and to
//! the replicas, and a replica refuses them from its own clients.
//!
//! Whoever runs these records again, at the same times and on the same data, gets the same data.
//! That is why a command whose result depends on chance is recorded as what it did.

const std = @import("std");
const Parser = @import("../protocol/parser.zig").Parser;
const RespValue = @import("../protocol/parser.zig").RespValue;

const Allocator = std.mem.Allocator;

const names =
    \\COPY DEL EXPIRE EXPIREAT FLUSHALL FLUSHDB MOVE PERSIST PEXPIRE PEXPIREAT RENAME RENAMENX
    \\RESTORE UNLINK
    \\
    \\APPEND BITFIELD BITOP DECR DECRBY GETDEL GETEX GETSET INCR INCRBY INCRBYFLOAT MSET
    \\MSETEX MSETNX PSETEX SET SETBIT SETEX SETNX SETRANGE
    \\
    \\BLMOVE BLMPOP BLPOP BRPOP LINSERT LMOVE LMPOP LPOP LPUSH LPUSHX LREM LSET LTRIM RPOP
    \\RPOPLPUSH RPUSH RPUSHX
    \\
    \\SADD SDIFFSTORE SINTERSTORE SMOVE SPOP SREM SUNIONSTORE
    \\
    \\HDEL HGETDEL HGETEX HINCRBY HINCRBYFLOAT HMSET HSET HSETEX HSETNX
    \\
    \\BZMPOP BZPOPMAX BZPOPMIN GEOADD ZADD ZDIFFSTORE ZINCRBY ZINTERSTORE ZMPOP ZPOPMAX
    \\ZPOPMIN ZRANGESTORE ZREM ZUNIONSTORE
    \\
    \\XACK XADD XAUTOCLAIM XCFGSET XCLAIM XDEL XGROUP XSETID XTRIM
    \\
    \\PFADD PFMERGE BF.ADD BF.INSERT BF.LOADCHUNK BF.MADD BF.RESERVE CF.ADD CF.ADDNX CF.DEL
    \\CF.INSERT CF.INSERTNX CF.RESERVE CMS.INCRBY CMS.INITBYDIM CMS.INITBYPROB CMS.MERGE
    \\TDIGEST.ADD TDIGEST.CREATE TDIGEST.MERGE TDIGEST.RESET TOPK.ADD TOPK.RESERVE
;

const write_commands = std.StaticStringMap(void).initComptime(keys: {
    @setEvalBranchQuota(10_000);
    var keys: []const struct { []const u8 } = &.{};
    var it = std.mem.tokenizeAny(u8, names, " \n");
    while (it.next()) |name| keys = keys ++ .{.{name}};
    break :keys keys;
});

/// Whether the command can change data. `name` is in upper case.
pub fn isWrite(name: []const u8) bool {
    return write_commands.has(name);
}

/// The command to record for a write command that has just run, or null if it changed nothing.
/// The words point into `command` or are allocated with `arena`.
pub fn record(
    arena: Allocator,
    name: []const u8,
    command: []const RespValue,
    reply: []const u8,
) !?[]const []const u8 {
    if (std.mem.startsWith(u8, reply, "-")) return null;
    if (isNull(reply) and !repliesWithOldValue(name, command)) return null;

    const words = try arena.alloc([]const u8, command.len);
    for (words, command) |*word, value| word.* = switch (value) {
        .bulk_string, .simple_string => |text| text,
        .integer => |number| try std.fmt.allocPrint(arena, "{d}", .{number}),
        else => return error.InvalidCommand,
    };
    if (std.mem.eql(u8, name, "SPOP")) return recordSpop(arena, words[1], reply);
    return words;
}

/// Null says that there was nothing to do, such as for LPOP with an empty list and for SET NX with
/// a key that exists. From these commands it only says that there was no value before.
fn repliesWithOldValue(name: []const u8, command: []const RespValue) bool {
    if (std.mem.eql(u8, name, "GETSET")) return true;
    return std.mem.eql(u8, name, "SET") and hasOption(command, "GET");
}

fn isNull(reply: []const u8) bool {
    for ([_][]const u8{ "$-1\r\n", "*-1\r\n", "_\r\n" }) |null_reply| {
        if (std.mem.eql(u8, reply, null_reply)) return true;
    }
    return false;
}

/// Whether one of the words after the key and the value of SET is `option`.
fn hasOption(command: []const RespValue, option: []const u8) bool {
    for (command[3..]) |value| {
        if (value == .bulk_string and std.ascii.eqlIgnoreCase(value.bulk_string, option)) {
            return true;
        }
    }
    return false;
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
