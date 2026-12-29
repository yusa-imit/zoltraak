//! MEMORY, which tells how much memory the server and its keys take. INFO shows the same numbers.
//!
//! Allocation: none but for the reply.

const std = @import("std");
const counted_memory = @import("../storage/counted_memory.zig");
const memory = @import("../storage/memory.zig");
const system_heap = @import("../utils/system_heap.zig");
const value_size = @import("../storage/value_size.zig");
const Call = @import("call.zig").Call;
const Command = @import("call.zig").Command;
const Map = @import("../storage/key_map.zig").Map;
const ReplicationState = @import("../storage/replication.zig").ReplicationState;

const Storage = memory.Storage;

pub const commands = [_]struct { []const u8, Command }{.{ "MEMORY", memoryCommand }};

const subcommands = std.StaticStringMapWithEql(
    Command,
    std.static_string_map.eqlAsciiIgnoreCase,
).initComptime(.{
    .{ "DOCTOR", doctor },
    .{ "HELP", help },
    .{ "MALLOC-STATS", mallocStats },
    .{ "PURGE", purge },
    .{ "STATS", stats },
    .{ "USAGE", usage },
});

/// How much memory the server takes, in bytes.
pub const Numbers = struct {
    used: u64,
    /// The most that it has been.
    peak: u64,
    /// What there was before the first key and client.
    start: u64,
    /// What the process has of the memory of the machine. It is `used` if the system does not say.
    resident: u64,
    /// What there is beside the keys and values: `start`, the places of the keys, what the
    /// replicas have yet to get, and what is kept for those that come back.
    overhead: u64,
    /// What the replicas have yet to get.
    replicas: u64,
    /// What is kept for replicas that come back.
    backlog: u64,
    /// The memory of scripts, which is not in `used`.
    lua: u64,
    keys_count: u64,

    pub fn read(databases: []const Storage, repl: ?*const ReplicationState) Numbers {
        const server = databases[0].server;
        const used = server.memory.used();
        server.memory.notePeak();
        const waiting = if (repl) |r| r.waitingBytes() else 0;
        const backlog = if (repl) |r| if (r.backlog) |kept| kept.bytes.len else 0 else 0;
        var keys_count: u64 = 0;
        var overhead = server.start_bytes + waiting + backlog;
        for (databases) |*storage| {
            keys_count += storage.data.count();
            overhead += placesBytes(&storage.data.map);
        }
        return .{
            .used = used,
            .peak = @max(used, server.memory.peak()),
            .start = server.start_bytes,
            .resident = counted_memory.residentBytes(server.io) orelse used,
            .overhead = @min(overhead, used),
            .replicas = waiting,
            .backlog = backlog,
            .lua = if (server.scripts.engine) |engine| engine.memoryBytes() else 0,
            .keys_count = keys_count,
        };
    }

    /// What the keys and values take.
    pub fn dataset(self: *const Numbers) u64 {
        return self.used - self.overhead;
    }

    /// `dataset` of all that has come since the start, in percent.
    pub fn datasetPercentage(self: *const Numbers) f64 {
        return 100 * ratio(self.dataset(), self.used -| self.start);
    }

    pub fn peakPercentage(self: *const Numbers) f64 {
        return 100 * ratio(self.used, self.peak);
    }

    pub fn fragmentation(self: *const Numbers) f64 {
        return ratio(self.resident, self.used);
    }

    pub fn fragmentationBytes(self: *const Numbers) i64 {
        return @as(i64, @intCast(self.resident)) - @as(i64, @intCast(self.used));
    }

    fn ratio(part: u64, whole: u64) f64 {
        if (whole == 0) return 0;
        return @as(f64, @floatFromInt(part)) / @as(f64, @floatFromInt(whole));
    }
};

fn placesBytes(map: *const Map) u64 {
    const place_size = @sizeOf(Map.Places.KV) + 1; // And a byte that says whether it is free
    return @as(u64, map.places.capacity()) * place_size;
}

/// MEMORY subcommand [argument ...]
fn memoryCommand(call: *Call) !void {
    // The table of commands knows how many words each one has
    try subcommands.get(call.words[1]).?(call);
}

fn help(call: *Call) !void {
    const lines = [_][]const u8{
        "MEMORY <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
        "DOCTOR",
        "    Say what is wrong with the memory of the server.",
        "MALLOC-STATS",
        "    Return what the allocator says about itself.",
        "PURGE",
        "    Ask the allocator to give back what it does not need.",
        "STATS",
        "    Return how much memory the server takes and what for.",
        "USAGE <key> [SAMPLES <count>]",
        "    Return about how many bytes <key> and its value take, going by some of the elements",
        "    of a collection. <count> makes no difference.",
        "HELP",
        "    Print this help.",
    };
    try call.reply.array(lines.len);
    for (lines) |line| try call.reply.word(line);
}

/// MEMORY USAGE key [SAMPLES count]
fn usage(call: *Call) !void {
    var index: usize = 3;
    while (index < call.words.len) : (index += 2) {
        if (!call.is(index, "SAMPLES") or index + 1 == call.words.len) return call.failSyntax();
        if (try call.integer(index + 1) < 0) return call.failSyntax();
    }
    const value = call.storage.data.getPtr(call.words[2]) orelse return call.reply.nothing();
    try call.reply.integer(value_size.estimate(call.words[2], value));
}

/// MEMORY DOCTOR
fn doctor(call: *Call) !void {
    const numbers: Numbers = .read(call.databases, call.client.session.repl);
    // Less than that tells nothing
    if (numbers.used < 5 * 1024 * 1024) {
        return call.reply.verbatim("This server uses very little memory, so there is nothing " ++
            "to find out yet.\n");
    }
    var text: std.ArrayList(u8) = .empty;
    if (numbers.peak > numbers.used / 2 * 3) try text.print(
        call.arena,
        "* It has used {d:.1} times as much memory before as it does now. The allocator keeps " ++
            "some of that, so the process looks bigger than it needs to be.\n",
        .{Numbers.ratio(numbers.peak, numbers.used)},
    );
    if (numbers.fragmentation() > 1.4 and numbers.fragmentationBytes() > 10 * 1024 * 1024) {
        try text.print(
            call.arena,
            "* The process has {d:.1} times the memory that the server uses.\n",
            .{numbers.fragmentation()},
        );
    }
    const scripts_count = call.storage.server.scripts.scripts.count();
    if (scripts_count > 1000) try text.print(
        call.arena,
        "* There are {d} scripts. Give a script what changes as an argument, so that its text " ++
            "stays the same.\n",
        .{scripts_count},
    );
    if (text.items.len == 0) return call.reply.verbatim("There is nothing wrong.\n");
    try call.reply.verbatim(text.items);
}

/// MEMORY PURGE
fn purge(call: *Call) !void {
    system_heap.giveBack();
    try call.reply.ok();
}

/// MEMORY MALLOC-STATS
fn mallocStats(call: *Call) !void {
    try call.reply.verbatim("The allocator keeps no statistics. INFO memory has all there is.\n");
}

/// MEMORY STATS
fn stats(call: *Call) !void {
    const numbers: Numbers = .read(call.databases, call.client.session.repl);
    var used_count: u64 = 0;
    for (call.databases) |*storage| used_count += @intFromBool(storage.data.count() > 0);
    const scripts = &call.storage.server.scripts;
    try call.reply.map(27 + used_count);
    try number(call, "peak.allocated", numbers.peak);
    try number(call, "total.allocated", numbers.used);
    try number(call, "startup.allocated", numbers.start);
    try number(call, "replication.backlog", numbers.backlog);
    try number(call, "clients.slaves", numbers.replicas);
    try number(call, "clients.normal", 0);
    try number(call, "cluster.links", 0);
    try number(call, "aof.buffer", 0);
    try number(call, "lua.caches", scripts.scripts.count() * @sizeOf(@TypeOf(scripts.scripts).KV));
    try number(call, "functions.caches", 0);
    for (call.databases) |*storage| {
        if (storage.data.count() == 0) continue;
        try call.reply.word(try std.fmt.allocPrint(call.arena, "db.{d}", .{storage.index}));
        try call.reply.map(3);
        try number(call, "overhead.hashtable.main", placesBytes(&storage.data.map));
        try number(call, "overhead.hashtable.expires", 0); // It is the same one
        try number(call, "overhead.hashtable.slot-to-keys", 0);
    }
    try number(call, "overhead.total", numbers.overhead);
    try number(call, "keys.count", numbers.keys_count);
    const bytes_since_start = numbers.used -| numbers.start;
    try number(call, "keys.bytes-per-key", bytes_since_start / @max(1, numbers.keys_count));
    try number(call, "dataset.bytes", numbers.dataset());
    try fraction(call, "dataset.percentage", numbers.datasetPercentage());
    try fraction(call, "peak.percentage", numbers.peakPercentage());
    try number(call, "allocator.allocated", numbers.used);
    try number(call, "allocator.active", numbers.resident);
    try number(call, "allocator.resident", numbers.resident);
    try fraction(call, "allocator-fragmentation.ratio", numbers.fragmentation());
    try number(call, "allocator-fragmentation.bytes", numbers.fragmentationBytes());
    try fraction(call, "allocator-rss.ratio", 1);
    try number(call, "allocator-rss.bytes", 0);
    try fraction(call, "rss-overhead.ratio", 1);
    try number(call, "rss-overhead.bytes", 0);
    try fraction(call, "fragmentation", numbers.fragmentation());
    try number(call, "fragmentation.bytes", numbers.fragmentationBytes());
}

fn number(call: *Call, name: []const u8, value: anytype) !void {
    try call.reply.text(name);
    try call.reply.integer(value);
}

fn fraction(call: *Call, name: []const u8, value: f64) !void {
    try call.reply.text(name);
    try call.reply.double(value);
}
