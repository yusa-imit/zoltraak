//! DEBUG, for tests of a server. It only works if the server was started for it, see `access.zig`.

const std = @import("std");
const call_mod = @import("call.zig");
const numbers = @import("../utils/numbers.zig");
const object = @import("object.zig");
const value_dump = @import("../storage/value_dump.zig");
const Persistence = @import("../storage/persistence.zig").Persistence;

const Call = call_mod.Call;

pub const commands = [_]struct { []const u8, call_mod.Command }{.{ "DEBUG", debug }};

const Subcommand = struct {
    run: call_mod.Command,
    /// How many words it takes after its name.
    least: usize = 0,
    most: usize = 0,
};

const subcommands: std.StaticStringMapWithEql(
    Subcommand,
    std.static_string_map.eqlAsciiIgnoreCase,
) = .initComptime(.{
    .{ "CHANGE-REPL-ID", Subcommand{ .run = changeReplicationId } },
    .{ "HELP", Subcommand{ .run = help } },
    .{ "OBJECT", Subcommand{ .run = describeKey, .least = 1, .most = 1 } },
    .{ "POPULATE", Subcommand{ .run = populate, .least = 1, .most = 3 } },
    .{ "QUICKLIST-PACKED-THRESHOLD", Subcommand{ .run = setNodeSize, .least = 1, .most = 1 } },
    .{ "RELOAD", Subcommand{ .run = reload } },
    .{ "SET-ACTIVE-EXPIRE", Subcommand{ .run = setActiveExpire, .least = 1, .most = 1 } },
    .{ "SLEEP", Subcommand{ .run = sleep, .least = 1, .most = 1 } },
});

/// DEBUG subcommand [argument ...]
fn debug(call: *Call) !void {
    const arguments_count = call.words.len - 2;
    if (subcommands.get(call.words[1])) |subcommand| {
        const has_room = arguments_count <= subcommand.most;
        if (has_room and arguments_count >= subcommand.least) return subcommand.run(call);
    }
    return call.fail("ERR unknown subcommand or wrong number of arguments for '{s}'. " ++
        "Try DEBUG HELP.", .{call.words[1][0..@min(call.words[1].len, 128)]});
}

fn help(call: *Call) !void {
    const lines = [_][]const u8{
        "DEBUG <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
        "CHANGE-REPL-ID",
        "    Take another replication ID, as after a failover.",
        "OBJECT <key>",
        "    Show how the value of <key> is kept.",
        "POPULATE <count> [<prefix>] [<size>]",
        "    Make <count> keys with texts. Those that are there already stay as they are.",
        "QUICKLIST-PACKED-THRESHOLD <size>",
        "    Set from which size on OBJECT ENCODING calls a list a quicklist. 0 is the usual one.",
        "RELOAD",
        "    Write all data into a snapshot in memory, and read it from there.",
        "SET-ACTIVE-EXPIRE <0|1>",
        "    Whether keys that have expired are removed before anybody asks for them.",
        "SLEEP <seconds>",
        "    Let everybody wait for that long.",
        "HELP",
        "    Print this help.",
    };
    try call.reply.array(lines.len);
    for (lines) |line| try call.reply.word(line);
}

/// DEBUG CHANGE-REPL-ID
fn changeReplicationId(call: *Call) !void {
    if (call.client.session.repl) |replication| {
        replication.regenerateReplid();
        replication.previous = null;
    }
    try call.reply.ok();
}

/// DEBUG OBJECT key
fn describeKey(call: *Call) !void {
    const key = call.words[2];
    const storage = call.storage;
    const value = storage.data.getPtr(key) orelse return call.fail("ERR no such key", .{});
    const dump = try value_dump.write(call.arena, value, storage.nowMs());
    const format = "Value at:0x0 refcount:1 encoding:{s} serializedlength:{d} lru:0 " ++
        "lru_seconds_idle:{d}";
    try call.reply.word(try std.fmt.allocPrint(call.arena, format, .{
        object.encodingOf(storage, value), dump.len, object.idleSeconds(storage, key),
    }));
}

/// DEBUG POPULATE count [prefix] [size]
fn populate(call: *Call) !void {
    const message = "value is out of range, must be positive";
    const count = try call.count(2, message);
    const prefix = if (call.words.len > 3) call.words[3] else "key";
    const size: ?usize = if (call.words.len > 4) try call.count(4, message) else null;
    var key: std.ArrayList(u8) = .empty;
    var text: std.ArrayList(u8) = .empty;
    for (0..count) |number| {
        key.clearRetainingCapacity();
        try key.print(call.arena, "{s}:{d}", .{ prefix, number });
        if (call.storage.data.getPtr(key.items) != null) continue;
        text.clearRetainingCapacity();
        try text.print(call.arena, "value:{d}", .{number});
        const start = text.items.len;
        if (size) |len| if (len > 0) {
            try text.resize(call.arena, len);
            if (len > start) @memset(text.items[start..], 0);
        };
        try call.storage.putText(key.items, text.items, null);
        call.storage.noteChange(key.items);
    }
    try call.reply.ok();
}

/// DEBUG QUICKLIST-PACKED-THRESHOLD size
fn setNodeSize(call: *Call) !void {
    const usual_len = 4096;
    const len = try call.count(2, "argument must be a memory value bigger than 1 and smaller " ++
        "than 4gb");
    call.storage.server.packed_node_len_max = @intCast(if (len == 0) usual_len else len);
    try call.reply.ok();
}

/// DEBUG RELOAD
fn reload(call: *Call) !void {
    const snapshot = try Persistence.saveToBytes(call.databases, call.arena);
    for (call.databases) |*database| database.destroyAll(.now);
    _ = try Persistence.loadFromBytes(call.databases, snapshot);
    try call.reply.ok();
}

/// DEBUG SET-ACTIVE-EXPIRE 0|1
fn setActiveExpire(call: *Call) !void {
    call.storage.server.active_expire_enabled = try call.integer(2) != 0;
    try call.reply.ok();
}

/// DEBUG SLEEP seconds
fn sleep(call: *Call) !void {
    const seconds = numbers.parseFloat(f64, call.words[2]) catch std.math.nan(f64);
    if (!(seconds >= 0)) return call.fail("ERR value is not a valid float", .{});
    const duration_ns = std.math.lossyCast(u64, seconds * 1_000_000_000);
    try call.storage.io.sleep(.fromNanoseconds(duration_ns), .awake);
    try call.reply.ok();
}
