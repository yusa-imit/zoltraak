//! Which words of a command are keys, and what the command does with them.
//!
//! COMMAND GETKEYS answers with this, and whoever else needs the keys of a command asks here too.
//!
//! Allocation: with the arena of the caller.

const std = @import("std");
const numbers = @import("../utils/numbers.zig");
const command_table = @import("command_table.zig");

const Allocator = std.mem.Allocator;

pub const Key = struct {
    /// Its place among the words of the command. The name of the command is at 0.
    index: usize,
    /// What the command does with it, in the words of COMMAND GETKEYSANDFLAGS. `access` is to use
    /// its value, and `insert`, `update` and `delete` are to change it.
    flags: []const u8,

    pub fn isRead(self: Key) bool {
        return std.mem.find(u8, self.flags, "access") != null;
    }

    pub fn isChanged(self: Key) bool {
        for ([_][]const u8{ "insert", "update", "delete" }) |change| {
            if (std.mem.find(u8, self.flags, change) != null) return true;
        }
        return false;
    }
};

const KeySpec = struct {
    flags: []const u8 = "RO access",
    /// They are the words from here on.
    first: usize = 1,
    end: End = .one,
    step: usize = 1,

    const End = union(enum) {
        one,
        /// This many words at the end of the command are not keys any more.
        before: usize,
        /// The first one is not a key, but says how many come after it, `step` words apart.
        counted,
        /// Somewhere from the first one on is STREAMS. Half of the words after it are keys.
        streams,
        /// The key is the word after this option, somewhere from the first one on.
        option: []const u8,
    };
};

const Rule = struct { names: []const u8, keys: []const KeySpec };

/// What Redis 7.0 says in COMMAND INFO. The other commands are in the table of all commands.
const rules = [_]Rule{
    .{ .keys = &.{.{ .flags = "RO" }}, .names = "HEXISTS HLEN HSTRLEN LLEN SCARD SISMEMBER " ++
        "STRLEN TYPE XLEN ZCARD" },
    .{ .keys = &.{.{ .flags = "RO", .end = .{ .before = 0 } }}, .names = "EXISTS TOUCH WATCH" },
    .{ .keys = &.{.{ .flags = "RO", .first = 2 }}, .names = "MEMORY_USAGE OBJECT_ENCODING " ++
        "OBJECT_FREQ OBJECT_IDLETIME OBJECT_REFCOUNT" },
    .{ .keys = &.{.{ .first = 2 }}, .names = "XINFO_CONSUMERS XINFO_GROUPS XINFO_STREAM" },
    .{ .keys = &.{.{}}, .names = "BITCOUNT BITFIELD_RO BITPOS DUMP EXPIRETIME GEODIST GEOHASH " ++
        "GEOPOS GEORADIUS_RO GEORADIUSBYMEMBER_RO GEOSEARCH GET GETBIT GETRANGE HGET HGETALL " ++
        "HKEYS HMGET HRANDFIELD HSCAN HVALS LINDEX LPOS LRANGE PEXPIRETIME PTTL SMEMBERS " ++
        "SMISMEMBER SORT_RO SRANDMEMBER SSCAN SUBSTR TTL XPENDING XRANGE XREVRANGE ZCOUNT " ++
        "ZLEXCOUNT ZMSCORE ZRANDMEMBER ZRANGE ZRANGEBYLEX ZRANGEBYSCORE ZRANK ZREVRANGE " ++
        "ZREVRANGEBYLEX ZREVRANGEBYSCORE ZREVRANK ZSCAN ZSCORE" },
    .{ .keys = &.{.{ .end = .{ .before = 0 } }}, .names = "MGET SDIFF SINTER SUNION" },
    .{ .keys = &.{ .{}, .{ .first = 2 } }, .names = "LCS" },
    .{ .keys = &.{.{ .end = .counted }}, .names = "SINTERCARD ZDIFF ZINTER ZINTERCARD ZUNION" },
    .{ .keys = &.{.{ .first = 2, .end = .counted }}, .names = "EVAL_RO EVALSHA_RO FCALL_RO" },
    .{ .keys = &.{.{ .end = .streams }}, .names = "XREAD" },
    .{ .keys = &.{.{ .first = 4, .end = .streams }}, .names = "XREADGROUP" },

    .{ .keys = &.{.{ .flags = "OW insert" }}, .names = "SETNX" },
    .{
        .keys = &.{.{ .flags = "OW insert", .end = .{ .before = 0 }, .step = 2 }},
        .names = "MSETNX",
    },
    .{ .keys = &.{.{ .flags = "OW update" }}, .names = "PSETEX RESTORE SETEX" },
    .{
        .keys = &.{.{ .flags = "OW update", .end = .{ .before = 0 }, .step = 2 }},
        .names = "MSET",
    },
    .{ .keys = &.{.{ .flags = "RM delete", .end = .{ .before = 0 } }}, .names = "DEL UNLINK" },
    .{ .keys = &.{.{ .flags = "RW insert" }}, .names = "APPEND HSETNX LINSERT LPUSH LPUSHX " ++
        "PFADD RPUSH RPUSHX SADD" },
    .{ .keys = &.{.{ .flags = "RW insert", .first = 2 }}, .names = "XGROUP_CREATE " ++
        "XGROUP_CREATECONSUMER" },
    .{ .keys = &.{.{ .flags = "RW update" }}, .names = "EXPIRE EXPIREAT GEOADD HMSET HSET LSET " ++
        "PERSIST PEXPIRE PEXPIREAT SETRANGE XACK XADD XCLAIM XSETID ZADD" },
    .{ .keys = &.{.{ .flags = "RW update", .first = 2 }}, .names = "XGROUP_SETID" },
    .{ .keys = &.{.{ .flags = "RW delete" }}, .names = "HDEL LREM LTRIM SREM XAUTOCLAIM XDEL " ++
        "XTRIM ZREM ZREMRANGEBYLEX ZREMRANGEBYRANK ZREMRANGEBYSCORE" },
    .{ .keys = &.{.{ .flags = "RW delete", .first = 2 }}, .names = "XGROUP_DELCONSUMER " ++
        "XGROUP_DESTROY" },
    .{ .keys = &.{.{ .flags = "RW access", .end = .{ .before = 0 } }}, .names = "PFCOUNT" },
    .{ .keys = &.{.{ .flags = "RW access update" }}, .names = "BITFIELD DECR DECRBY GETEX " ++
        "GETSET HINCRBY HINCRBYFLOAT INCR INCRBY INCRBYFLOAT MOVE SET SETBIT ZINCRBY" },
    .{
        .keys = &.{.{ .flags = "RW access update", .first = 2, .end = .counted }},
        .names = "EVAL EVALSHA FCALL",
    },
    .{ .keys = &.{.{ .flags = "RW access delete" }}, .names = "GETDEL LPOP RPOP SPOP ZPOPMAX " ++
        "ZPOPMIN" },
    .{ .keys = &.{.{ .flags = "RW access delete", .end = .{ .before = 1 } }}, .names = "BLPOP " ++
        "BRPOP BZPOPMAX BZPOPMIN" },
    .{ .keys = &.{.{ .flags = "RW access delete", .end = .counted }}, .names = "LMPOP ZMPOP" },
    .{
        .keys = &.{.{ .flags = "RW access delete", .first = 2, .end = .counted }},
        .names = "BLMPOP BZMPOP",
    },
    .{ .keys = &.{
        .{ .flags = "RW access delete" },
        .{ .flags = "RW insert", .first = 2 },
    }, .names = "BLMOVE BRPOPLPUSH LMOVE RPOPLPUSH SMOVE" },
    .{ .keys = &.{
        .{ .flags = "RW access delete" },
        .{ .flags = "OW update", .first = 2 },
    }, .names = "RENAME" },
    .{ .keys = &.{
        .{ .flags = "RW access delete" },
        .{ .flags = "OW insert", .first = 2 },
    }, .names = "RENAMENX" },
    .{ .keys = &.{ .{}, .{ .flags = "OW update", .first = 2 } }, .names = "COPY" },
    .{ .keys = &.{
        .{ .flags = "OW update" },
        .{ .first = 2 },
    }, .names = "GEOSEARCHSTORE ZRANGESTORE" },
    .{ .keys = &.{
        .{ .flags = "OW update" },
        .{ .first = 2, .end = .{ .before = 0 } },
    }, .names = "SDIFFSTORE SUNIONSTORE" },
    .{ .keys = &.{
        .{ .flags = "RW update" },
        .{ .first = 2, .end = .{ .before = 0 } },
    }, .names = "SINTERSTORE" },
    .{ .keys = &.{
        .{ .flags = "RW access insert" },
        .{ .first = 2, .end = .{ .before = 0 } },
    }, .names = "PFMERGE" },
    .{ .keys = &.{
        .{ .flags = "OW update", .first = 2 },
        .{ .first = 3, .end = .{ .before = 0 } },
    }, .names = "BITOP" },
    .{ .keys = &.{
        .{ .flags = "OW update" },
        .{ .first = 2, .end = .counted },
    }, .names = "ZDIFFSTORE ZINTERSTORE ZUNIONSTORE" },
    .{ .keys = &.{
        .{ .flags = "RW access update" },
        .{ .first = 2, .end = .counted },
    }, .names = "TDIGEST.MERGE" },
    .{ .keys = &.{.{ .flags = "OW update", .end = .counted, .step = 2 }}, .names = "MSETEX" },
    .{ .keys = &.{
        .{},
        .{ .flags = "OW update", .first = 5, .end = .{ .option = "STORE" } },
        .{ .flags = "OW update", .first = 5, .end = .{ .option = "STOREDIST" } },
    }, .names = "GEORADIUSBYMEMBER" },
    .{ .keys = &.{
        .{},
        .{ .flags = "OW update", .first = 6, .end = .{ .option = "STORE" } },
        .{ .flags = "OW update", .first = 6, .end = .{ .option = "STOREDIST" } },
    }, .names = "GEORADIUS" },
};

const specs_of = map: {
    @setEvalBranchQuota(20_000);
    var entries: []const struct { []const u8, []const KeySpec } = &.{};
    for (rules) |rule| {
        var it = std.mem.tokenizeScalar(u8, rule.names, ' ');
        while (it.next()) |name| entries = entries ++ .{.{ name, rule.keys }};
    }
    break :map std.StaticStringMap([]const KeySpec).initComptime(entries);
};

/// The keys in a command. There are none if it is not a command, or if it says that there are
/// more keys than words. The flags are constants.
pub fn find(arena: Allocator, words: []const []const u8) ![]const Key {
    var name_buf: [64]u8 = undefined;
    const name = upper(&name_buf, words[0..1]) orelse return &.{};
    if (std.mem.eql(u8, name, "SORT")) return findInSort(arena, words);
    if (std.mem.eql(u8, name, "MIGRATE")) return findInMigrate(arena, words);
    if (specs_of.get(name)) |specs| {
        const keys = try collect(arena, words, specs);
        if (keys.len > 0) keys[0].flags = flagsOf(name, words) orelse keys[0].flags;
        return keys;
    }
    if (words.len > 1) {
        var both_buf: [64]u8 = undefined;
        if (upper(&both_buf, words[0..2])) |both| {
            if (specs_of.get(both)) |specs| return collect(arena, words, specs);
        }
    }
    return findInTable(arena, name, words);
}

/// The names of shard channels that a client wants to use. They are in slots as keys are. Null if
/// the command is about something else.
pub fn shardChannels(words: []const []const u8) ?[]const []const u8 {
    if (std.ascii.eqlIgnoreCase(words[0], "SSUBSCRIBE")) return words[1..];
    if (std.ascii.eqlIgnoreCase(words[0], "SPUBLISH")) return words[1..@min(2, words.len)];
    return null;
}

/// These may only read or only write, as their options say.
fn flagsOf(name: []const u8, words: []const []const u8) ?[]const u8 {
    if (std.mem.eql(u8, name, "SET")) {
        return if (indexOf(words, 3, "GET") == null) "OW update" else null;
    }
    if (std.mem.eql(u8, name, "BITFIELD")) return if (onlyGetsBits(words)) "RO access" else null;
    return null;
}

/// Whether a BITFIELD changes nothing. One that is wrong counts as a change.
fn onlyGetsBits(words: []const []const u8) bool {
    var index: usize = 2;
    while (index < words.len) {
        const values_count: usize = if (std.ascii.eqlIgnoreCase(words[index], "GET"))
            2
        else if (std.ascii.eqlIgnoreCase(words[index], "OVERFLOW"))
            1
        else
            return false;
        index += 1 + values_count;
        if (index > words.len) return false;
    }
    return true;
}

fn collect(arena: Allocator, words: []const []const u8, specs: []const KeySpec) ![]Key {
    var keys = std.ArrayList(Key).empty;
    for (specs) |spec| {
        const first, const end = range(words, spec) orelse continue;
        var index = first;
        while (index < end) : (index += spec.step) {
            try keys.append(arena, .{ .index = index, .flags = spec.flags });
        }
    }
    return keys.items;
}

/// The first of the words that `spec` is about, and the one after the last.
fn range(words: []const []const u8, spec: KeySpec) ?struct { usize, usize } {
    if (spec.first >= words.len) return null;
    switch (spec.end) {
        .one => return .{ spec.first, spec.first + 1 },
        .before => |others| return .{ spec.first, words.len -| others },
        .counted => {
            const count = numbers.parseCount(words[spec.first]) catch return null;
            const first = spec.first + 1;
            if (count == 0 or count > (words.len - first) / spec.step) return null;
            return .{ first, first + count * spec.step };
        },
        .streams => {
            const first = (indexOf(words, spec.first, "STREAMS") orelse return null) + 1;
            // An id for each of them follows
            return .{ first, first + (words.len - first) / 2 };
        },
        .option => |option| {
            const index = (lastIndexOf(words, spec.first, option) orelse return null) + 1;
            return if (index < words.len) .{ index, index + 1 } else null;
        },
    }
}

/// SORT key [BY pattern] [LIMIT offset count] [GET pattern ...] [ASC|DESC] [ALPHA] [STORE key]
fn findInSort(arena: Allocator, words: []const []const u8) ![]const Key {
    if (words.len < 2) return &.{};
    var destination: ?usize = null;
    var index: usize = 2;
    while (index < words.len) : (index += 1) {
        const word = words[index];
        if (std.ascii.eqlIgnoreCase(word, "LIMIT")) index += 2;
        if (std.ascii.eqlIgnoreCase(word, "BY") or std.ascii.eqlIgnoreCase(word, "GET")) index += 1;
        if (std.ascii.eqlIgnoreCase(word, "STORE")) {
            index += 1;
            if (index < words.len) destination = index;
        }
    }
    const keys = [_]Key{
        .{ .index = 1, .flags = "RO access" },
        .{ .index = destination orelse 0, .flags = "OW update" },
    };
    return arena.dupe(Key, keys[0..if (destination == null) 1 else 2]);
}

/// MIGRATE host port key|"" database timeout [COPY] [REPLACE] ... [KEYS key ...]
fn findInMigrate(arena: Allocator, words: []const []const u8) ![]const Key {
    if (words.len < 6) return &.{};
    const first = if (words[3].len > 0) 3 else (indexOf(words, 6, "KEYS") orelse return &.{}) + 1;
    const keys = try arena.alloc(Key, if (words[3].len > 0) 1 else words.len - first);
    for (keys, first..) |*key, index| key.* = .{ .index = index, .flags = "RW access delete" };
    return keys;
}

/// The commands of modules, and of newer versions of Redis.
fn findInTable(arena: Allocator, name: []const u8, words: []const []const u8) ![]const Key {
    const info = command_table.find(name) orelse return &.{};
    // The names of shard channels stand where keys would, for clusters to find their place.
    if (info.first_key <= 0 or info.hasFlag("pubsub")) return &.{};
    const flags = if (info.hasFlag("readonly")) "RO access" else "RW access update";
    const first: usize = @intCast(info.first_key);
    const end = if (info.last_key < 0)
        words.len -| @as(usize, @intCast(-info.last_key - 1))
    else
        @min(words.len, @as(usize, @intCast(info.last_key)) + 1);
    var keys = std.ArrayList(Key).empty;
    var index = first;
    while (index < end) : (index += @intCast(@max(info.step, 1))) {
        try keys.append(arena, .{ .index = index, .flags = flags });
    }
    return keys.items;
}

/// The words in upper case with a `_` between them, or null if they are too long for a name.
fn upper(buf: []u8, words: []const []const u8) ?[]const u8 {
    var len: usize = 0;
    for (words, 0..) |word, index| {
        if (len + 1 + word.len > buf.len) return null;
        if (index > 0) {
            buf[len] = '_';
            len += 1;
        }
        len += std.ascii.upperString(buf[len..], word).len;
    }
    return buf[0..len];
}

/// The place of `option`, from the word `start` on.
fn indexOf(words: []const []const u8, start: usize, option: []const u8) ?usize {
    for (words[@min(start, words.len)..], start..) |word, index| {
        if (std.ascii.eqlIgnoreCase(word, option)) return index;
    }
    return null;
}

fn lastIndexOf(words: []const []const u8, start: usize, option: []const u8) ?usize {
    var index = words.len;
    while (index > start) {
        index -= 1;
        if (std.ascii.eqlIgnoreCase(words[index], option)) return index;
    }
    return null;
}

const testing = std.testing;

/// `keys_expected` are the places of the keys, each with a `*` if the command changes it.
fn expectKeys(command: []const u8, keys_expected: []const u8) !void {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var words = std.ArrayList([]const u8).empty;
    var it = std.mem.splitScalar(u8, command, ' ');
    while (it.next()) |word| try words.append(arena, word);
    var text = std.ArrayList(u8).empty;
    for (try find(arena, words.items)) |key| {
        try text.print(arena, "{s}{d}{s}", .{
            if (text.items.len > 0) " " else "", key.index, if (key.isChanged()) "*" else "",
        });
    }
    try testing.expectEqualStrings(keys_expected, text.items);
}

test "find knows the keys wherever they are" {
    try expectKeys("GET k", "1");
    try expectKeys("get k", "1");
    try expectKeys("GET", "");
    try expectKeys("PING k", "");
    try expectKeys("NOSUCHCOMMAND k", "");
    try expectKeys("MSET a 1 b 2", "1* 3*");
    try expectKeys("BLPOP a b 0", "1* 2*");
    try expectKeys("LMOVE a b LEFT RIGHT", "1* 2*");
    try expectKeys("ZUNIONSTORE d 2 a b WEIGHTS 1 2", "1* 3 4");
    try expectKeys("ZUNION 3 a b", "");
    try expectKeys("ZUNION x a b", "");
    try expectKeys("BLMPOP 0 2 a b LEFT", "3* 4*");
    try expectKeys("EVAL return 1 k arg", "3*");
    try expectKeys("XREAD COUNT 2 STREAMS a b 0 0", "4 5");
    try expectKeys("XREADGROUP GROUP streams c STREAMS a >", "5");
    try expectKeys("BITOP AND d a b", "2* 3 4");
    try expectKeys("MSETEX 2 a 1 b 2 EX 10", "2* 4*");
    try expectKeys("MSETEX 2 a 1 b", "");
}

test "find minds options and subcommands" {
    try expectKeys("OBJECT ENCODING k", "2");
    try expectKeys("OBJECT HELP", "");
    try expectKeys("XGROUP create k g 0", "2*");
    try expectKeys("SORT k", "1");
    try expectKeys("SORT k BY STORE GET STORE STORE d", "1 7*");
    try expectKeys("SORT k STORE a STORE b", "1 5*");
    try expectKeys("GEORADIUS k 1 1 1 m STORE d", "1 7*");
    try expectKeys("MIGRATE h 1 k 0 5", "3*");
    try expectKeys("MIGRATE h 1  0 5 COPY KEYS a b", "8* 9*");
    try expectKeys("SET k GET", "1*");
    try expectKeys("BITFIELD k GET u8 0", "1");
    try expectKeys("BITFIELD k GET u8 0 INCRBY u8 0 1", "1*");
    try expectKeys("JSON.MSET a $ 1 b $ 2", "1* 4*");
    try expectKeys("TS.GET k", "1");
    try expectKeys("TDIGEST.MERGE d 1 a COMPRESSION 100", "1* 3");
}
