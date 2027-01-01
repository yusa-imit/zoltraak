//! OBJECT, which tells how the value of a key is kept and how often it is used.

const std = @import("std");
const memory = @import("../storage/memory.zig");
const numbers = @import("../utils/numbers.zig");
const Call = @import("call.zig").Call;
const Command = @import("call.zig").Command;
const HashFields = @import("../storage/hash_fields.zig").HashFields;
const ListElements = @import("../storage/list_elements.zig").ListElements;

const Storage = memory.Storage;
const Value = memory.Value;

pub const commands = [_]struct { []const u8, Command }{.{ "OBJECT", object }};

const subcommands = std.StaticStringMapWithEql(
    Command,
    std.static_string_map.eqlAsciiIgnoreCase,
).initComptime(.{
    .{ "ENCODING", encoding },
    .{ "FREQ", freq },
    .{ "IDLETIME", idletime },
    .{ "REFCOUNT", refcount },
    .{ "VERSION", version },
});

/// OBJECT subcommand [key]
fn object(call: *Call) !void {
    const name = call.words[1];
    if (call.is(1, "HELP") and call.words.len == 2) return help(call);
    const subcommand = subcommands.get(name) orelse {
        return call.fail("ERR unknown subcommand '{s}'. Try OBJECT HELP.", .{name});
    };
    if (call.words.len != 3) {
        const lower = try std.ascii.allocLowerString(call.arena, name);
        return call.fail("ERR wrong number of arguments for 'object|{s}' command", .{lower});
    }
    try subcommand(call);
}

fn help(call: *Call) !void {
    const lines = [_][]const u8{
        "OBJECT <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
        "ENCODING <key>",
        "    Return how the value of <key> is kept.",
        "FREQ <key>",
        "    Return how often <key> is used, on a scale that grows ever slower.",
        "IDLETIME <key>",
        "    Return for how long nobody has used <key>.",
        "REFCOUNT <key>",
        "    Return the number of references to the value of <key>.",
        "VERSION <key>",
        "    Return how often the value of <key> has changed.",
        "HELP",
        "    Print this help.",
    };
    try call.reply.array(lines.len);
    for (lines) |line| try call.reply.word(line);
}

/// The value that a subcommand is about. To ask for it is no use of the key, and nobody hears of
/// it if there is none.
fn find(call: *Call) ?*const Value {
    const value = call.storage.data.getPtr(call.words[2]);
    call.storage.server.statistics.countRead(value != null);
    return value;
}

/// OBJECT ENCODING key
fn encoding(call: *Call) !void {
    const value = find(call) orelse return call.reply.nothing();
    try call.reply.text(encodingOf(call.storage, value));
}

/// The word that Redis has for the way in which it keeps such a value. It is a promise to clients
/// about the memory that a value takes, more than about how this server keeps it.
pub fn encodingOf(storage: *Storage, value: *const Value) []const u8 {
    return switch (value.data) {
        .string => |*text| encodingOfText(text.bytes()),
        .hyperloglog => "raw",
        .list => |*list| encodingOfList(storage, list),
        .set => |*set| switch (set.*) {
            .integers => "intset",
            .few, .many => if (isSmall(storage, "set", set)) "listpack" else "hashtable",
        },
        .hash => |*hash| if (isSmallHash(storage, hash)) "listpack" else "hashtable",
        .sorted_set => |*set| if (isSmall(storage, "zset", set)) "listpack" else "skiplist",
        .stream => "stream",
        .json => "json",
    };
}

fn encodingOfText(text: []const u8) []const u8 {
    if (numbers.parseInt(i64, text)) |_| return "int" else |_| {}
    return if (text.len <= 44) "embstr" else "raw";
}

/// What a small collection has at most.
const Limits = struct {
    count: i64,
    len: i64,

    fn of(storage: *Storage, comptime kind: []const u8) Limits {
        return .{
            .count = storage.config.integer(kind ++ "-max-listpack-entries"),
            .len = storage.config.integer(kind ++ "-max-listpack-value"),
        };
    }
};

// Nothing here looks at each element of a large collection. Every HSCAN asks for it, for one

/// Whether a set or a sorted set is a small one.
fn isSmall(storage: *Storage, comptime kind: []const u8, set: anytype) bool {
    const limits: Limits = .of(storage, kind);
    return set.count() <= limits.count and set.longest() <= limits.len;
}

fn isSmallHash(storage: *Storage, hash: *const HashFields) bool {
    const limits: Limits = .of(storage, "hash");
    if (hash.storedCount() > limits.count) return false;
    var it = hash.iterator(storage.nowMs());
    while (it.next()) |entry| {
        if (@max(entry.name.len, entry.field.data.len) > limits.len) return false;
    }
    return true;
}

fn encodingOfList(storage: *Storage, list: *const ListElements) []const u8 {
    const limit = storage.config.integer("list-max-listpack-size");
    if (limit > 0 and list.count() > limit) return "quicklist";
    var total_max: usize = std.math.maxInt(usize);
    if (limit <= 0) {
        // -1 stands for 4 KiB, and each one below for twice as much
        const doublings: u3 = @intCast(if (limit == 0) 1 else @min(-(limit +| 1), 4));
        total_max = @as(usize, 4096) << doublings;
    }
    var total: usize = 0;
    var it = list.iterator(.head, 0);
    while (it.next()) |element| {
        total += element.len;
        if (total > total_max or element.len > storage.server.packed_node_len_max) {
            return "quicklist";
        }
    }
    return "listpack";
}

const policy_hint = "Please note that when switching between policies at runtime LRU and LFU " ++
    "data will take some time to adjust.";

/// OBJECT FREQ key
fn freq(call: *Call) !void {
    if (find(call) == null) return call.reply.nothing();
    const limits = &call.storage.config.limits;
    if (!limits.policy.countsUses()) {
        return call.fail("ERR An LFU maxmemory policy is not selected, access frequency not " ++
            "tracked. " ++ policy_hint, .{});
    }
    const use = &call.storage.data.map.get(call.words[2]).?.use;
    try call.reply.integer(use.frequencyAt(limits, call.storage.nowMs()));
}

/// OBJECT IDLETIME key
fn idletime(call: *Call) !void {
    if (find(call) == null) return call.reply.nothing();
    if (call.storage.config.limits.policy.countsUses()) {
        return call.fail("ERR An LFU maxmemory policy is selected, idle time not tracked. " ++
            policy_hint, .{});
    }
    try call.reply.integer(idleSeconds(call.storage, call.words[2]));
}

/// For how long nobody has used a key, which has to be there.
pub fn idleSeconds(storage: *Storage, key: []const u8) i64 {
    const use = &storage.data.map.get(key).?.use;
    return @divFloor(use.idleMs(storage.nowMs()), 1000);
}

/// OBJECT REFCOUNT key
fn refcount(call: *Call) !void {
    if (find(call) == null) return call.reply.nothing();
    try call.reply.integer(1);
}

/// OBJECT VERSION key
fn version(call: *Call) !void {
    if (find(call) == null) return call.reply.nothing();
    try call.reply.integer(call.storage.data.map.versionOf(call.words[2]).?);
}
