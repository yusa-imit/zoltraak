//! The commands of CLUSTER with which slots move to another group (`cluster/migration.zig`): those
//! of a user, which are the ones of Valkey 9, and what the two groups say to each other.
//!
//!     CLUSTER IMPORT BEGIN source term count target slots facts
//!     CLUSTER IMPORT KEYS source term count key expiry value [...]    no value: the key is gone
//!     CLUSTER IMPORT PART source term count key start bytes           of a long value
//!     CLUSTER IMPORT WHOLE source term count key expiry               that was the last part
//!     CLUSTER IMPORT END source term count                            the slots do not come
//!
//! `cluster/cluster.zig` says what an import is. Each of these gets its reply when most servers of
//! this group have it.

const std = @import("std");
const cluster_mod = @import("../cluster/cluster.zig");
const group_cluster = @import("group_cluster.zig");
const imports = @import("../cluster/imports.zig");
const strays = @import("../cluster/strays.zig");
const table_mod = @import("../cluster/table.zig");
const Call = @import("call.zig").Call;
const Group = @import("../group.zig").Group;
const Import = cluster_mod.Import;
const Migration = @import("../cluster/migration.zig").Migration;
const keySlot = @import("../cluster/slot.zig").keySlot;

const Id = table_mod.Id;
const SlotSet = table_mod.SlotSet;

// ---- for a user ---------------------------------------------------------------------------------

/// CLUSTER MIGRATESLOTS SLOTSRANGE start end [start end ...] NODE id
pub fn migrate(call: *Call, group: *Group) !void {
    const words = call.words;
    _ = try group_cluster.ownId(call, group);
    try group_cluster.refuseUnlessLeading(call, group);
    if (words.len < 7 or words.len % 2 == 0) return call.failSyntax();
    if (!call.is(2, "SLOTSRANGE") or !call.is(words.len - 2, "NODE")) return call.failSyntax();
    const slots = try group_cluster.slotsAt(call, 3, words.len - 2);
    const cluster = &group.cluster.?;
    if (!slots.subsetOf(cluster.ownSlots())) {
        return call.fail("ERR This group does not have all of these slots", .{});
    }
    const node = words[words.len - 1];
    const target = group_cluster.findGroup(group, node) orelse
        return call.fail("ERR Unknown node {s}", .{node});
    if (std.mem.eql(u8, &target.id, &cluster.own.?)) {
        return call.fail("ERR That node is in this group, which has the slots already", .{});
    }
    if (target.nodes == null) {
        return call.fail("ERR Nobody has said yet where the servers of that group are", .{});
    }
    if (group.migration) |last| if (last.is_busy) return call.fail("ERR Slots are on their way " ++
        "already. CLUSTER GETSLOTMIGRATIONS says how far that is", .{});
    const node_id: *const Id = node[0..@typeInfo(Id).array.len];
    Migration.create(group, &target.id, node_id, &slots) catch |err| return switch (err) {
        error.OutOfMemory => error.OutOfMemory,
        else => call.fail("ERR The server can do no more at once", .{}),
    };
    try call.reply.ok();
}

/// CLUSTER CANCELSLOTMIGRATIONS: the slots that have not moved yet stay.
pub fn cancel(call: *Call, group: *Group) !void {
    try group_cluster.refuseUnlessLeading(call, group);
    if (group.migration) |migration| {
        if (migration.state == .running) migration.is_cancelled = true;
    }
    try call.reply.ok();
}

/// CLUSTER GETSLOTMIGRATIONS: the last one that this server was told of, and what comes to it.
pub fn list(call: *Call, group: *Group) !void {
    const own = try group_cluster.ownId(call, group);
    const expected = &group.cluster.?.import;
    const migration = group.migration;
    try call.reply.array(@as(usize, @intFromBool(migration != null)) +
        @intFromBool(expected.* != null));
    const own_node = group_cluster.nodeId(own, group.options.id);
    if (migration) |move| {
        const count = move.changed.count();
        const progress = "{d} slots to go, and {d} keys to send before the next ones move";
        const is_quiet = move.message_len == 0 and move.state == .running;
        try describe(call, &.{
            .name = &move.name,
            .operation = "EXPORT",
            .slots = &move.slots,
            .target = &move.target_node,
            .source = &own_node,
            .started_s = move.started_s,
            .changed_s = move.changed_s,
            .state = @tagName(move.state),
            .message = if (is_quiet)
                try std.fmt.allocPrint(call.arena, progress, .{ move.left.count(), count })
            else
                move.messageText(),
        });
    }
    if (expected.*) |*coming| try describe(call, &.{
        .name = &coming.source,
        .operation = "IMPORT",
        .slots = &coming.slots,
        .target = &own_node,
        .source = &coming.source,
        .started_s = 0,
        .changed_s = 0,
        .state = "running",
        .message = "",
    });
}

const Move = struct {
    name: *const Id,
    operation: []const u8,
    slots: *const SlotSet,
    target: *const Id,
    source: *const Id,
    started_s: i64,
    changed_s: i64,
    state: []const u8,
    message: []const u8,
};

fn describe(call: *Call, move: *const Move) !void {
    const ranges: table_mod.SlotRanges = .{ .set = move.slots };
    try call.reply.map(12);
    try call.reply.texts(&.{ "name", move.name, "operation", move.operation });
    try call.reply.text("slot_ranges");
    try call.reply.text(try std.fmt.allocPrint(call.arena, "{f}", .{ranges}));
    try call.reply.texts(&.{ "target_node", move.target, "source_node", move.source });
    for ([_][]const u8{ "create_time", "last_update_time", "last_ack_time" }, [_]i64{
        move.started_s, move.changed_s, move.changed_s,
    }) |name, time| {
        try call.reply.text(name);
        try call.reply.integer(time);
    }
    try call.reply.texts(&.{ "state", move.state, "message", move.message });
    // Of memory that a process of its own would need, and of what waits in a buffer
    for ([_][]const u8{ "cow_size", "remaining_repl_size" }) |name| {
        try call.reply.text(name);
        try call.reply.integer(0);
    }
}

// ---- between two groups -------------------------------------------------------------------------

const Step = *const fn (*Call, *Group, *const Import) anyerror!void;

const steps: std.StaticStringMap(Step) = .initComptime(.{
    .{ "KEYS", takeKeys },
    .{ "PART", takePart },
    .{ "WHOLE", takeWhole },
    .{ "END", end },
});

/// CLUSTER IMPORT step source term count [argument ...]
pub fn import(call: *Call, group: *Group) !void {
    _ = try group_cluster.ownId(call, group);
    try group_cluster.refuseUnlessLeading(call, group);
    if (call.words.len < 6 or !table_mod.isId(call.words[3])) return call.failSyntax();
    const number: Import.Number = .{
        .term = std.fmt.parseInt(u64, call.words[4], 10) catch return call.failSyntax(),
        .count = std.fmt.parseInt(u64, call.words[5], 10) catch return call.failSyntax(),
    };
    if (std.mem.eql(u8, call.words[2], "BEGIN")) return begin(call, group, number);
    const run = steps.get(call.words[2]) orelse return call.failSyntax();
    // The log takes it as a whole
    if (!group.server.aof.?.hasRoomFor(0, call.words)) {
        return call.fail("ERR That is more than the log of the group takes at once", .{});
    }
    if (group.cluster.?.import) |*coming| {
        const is_source = std.mem.eql(u8, &coming.source, call.words[3]);
        if (is_source and coming.number.order(number) == .eq) return run(call, group, coming);
    }
    // It may have ended before, and whoever asks did not get the reply
    if (run == &end) return call.reply.ok();
    return call.fail("ERR This group does not take these slots any more", .{});
}

fn begin(call: *Call, group: *Group, number: Import.Number) !void {
    if (call.words.len != 9) return call.failSyntax();
    const source: *const Id = call.words[3][0..@typeInfo(Id).array.len];
    // Another group can have got the address since. The slots would go to nobody then
    if (!std.mem.eql(u8, call.words[6], &group.cluster.?.own.?)) {
        return call.fail("ERR The group with that ID is not here any more", .{});
    }
    const slots = table_mod.parseSlots(call.words[7]) catch return call.failSyntax();
    // This can end the import before: then its slots are here
    _ = try group_cluster.learn(call, group, call.words[8]);
    const cluster = &group.cluster.?;
    const table = &cluster.table;
    const place = table.find(source) orelse return call.fail("ERR Unknown group", .{});
    const is_old = table.groups.items[place].term > number.term;
    if (is_old or !slots.subsetOf(table.slotsOf(source))) {
        return call.fail("ERR That server does not lead the group that has these slots", .{});
    }
    if (!strays.areGone(group)) {
        group.strays_wanted.set(group.io);
        return call.fail("TRYAGAIN This group still removes keys of slots that it had", .{});
    }
    if (cluster.import) |*other| {
        if (!std.mem.eql(u8, &other.source, source)) {
            return call.fail("TRYAGAIN Slots of another group are on their way to this one", .{});
        }
        if (number.order(other.number) != .gt) {
            return call.fail("ERR These slots have begun to come again since", .{});
        }
    }
    try group_cluster.change(call, group, .{ .import = .{
        .source = source.*,
        .number = number,
        .slots = slots,
    } });
    try call.reply.ok();
}

fn takeKeys(call: *Call, group: *Group, coming: *const Import) !void {
    const triples = call.words[6..];
    if (triples.len % 3 != 0) return call.failSyntax();
    var index: usize = 0;
    while (index < triples.len) : (index += 3) try checkKey(call, coming, triples[index]);
    const storage = &call.databases[imports.database];
    const log = group.server.aof.?;
    const now_ms = storage.nowMs();
    index = 0;
    while (index < triples.len) : (index += 3) {
        const key = triples[index];
        const bytes = triples[index + 2];
        if (bytes.len == 0) {
            storage.destroyKey(key);
            log.append(imports.database, now_ms, &.{ "DEL", key });
            continue;
        }
        const expires_at = try parseExpiry(call, triples[index + 1]);
        var value = imports.read(storage, bytes, expires_at) catch |err| return switch (err) {
            error.OutOfMemory => error.OutOfMemory,
            error.InvalidFacts => call.fail(invalid_value_message, .{}),
        };
        storage.put(key, value) catch |err| {
            value.deinit(storage.allocator);
            return err;
        };
        log.append(imports.database, now_ms, &.{
            "RESTORE", key, triples[index + 1], bytes, "REPLACE", "ABSTTL",
        });
    }
    try call.reply.ok();
}

const invalid_value_message = "ERR That is no value which this version knows";

fn checkKey(call: *Call, coming: *const Import, key: []const u8) !void {
    if (coming.slots.isSet(keySlot(key))) return;
    return call.fail("ERR That key is in another slot", .{});
}

fn parseExpiry(call: *Call, text: []const u8) !i64 {
    return std.fmt.parseInt(u63, text, 10) catch call.failSyntax();
}

fn takePart(call: *Call, group: *Group, coming: *const Import) !void {
    if (call.words.len != 9) return call.failSyntax();
    const key = call.words[6];
    try checkKey(call, coming, key);
    const start = std.fmt.parseInt(usize, call.words[7], 10) catch return call.failSyntax();
    const bytes = call.words[8];
    const storage = &call.databases[imports.database];
    const log = group.server.aof.?;
    if (start == 0) {
        const owned = try storage.allocator.dupe(u8, bytes);
        storage.put(key, .{ .string = .{ .data = owned, .expires_at = null } }) catch |err| {
            storage.allocator.free(owned);
            return err;
        };
        log.append(imports.database, storage.nowMs(), &.{ "SET", key, bytes });
        return call.reply.ok();
    }
    const value = storage.data.getPtr(key);
    if (value == null or value.?.* != .string or value.?.string.data.len != start) {
        return call.fail("ERR The part before that is not here", .{});
    }
    try value.?.string.resize(storage.allocator, start + bytes.len);
    @memcpy(value.?.string.data[start..], bytes);
    log.append(imports.database, storage.nowMs(), &.{ "APPEND", key, bytes });
    try call.reply.ok();
}

fn takeWhole(call: *Call, group: *Group, coming: *const Import) !void {
    if (call.words.len != 8) return call.failSyntax();
    const key = call.words[6];
    try checkKey(call, coming, key);
    const expires_at = try parseExpiry(call, call.words[7]);
    // The other servers cannot refuse it any more, so it has to be right
    const storage = &call.databases[imports.database];
    const parts = storage.data.getPtr(key);
    if (parts == null or parts.?.* != .string) return call.fail(invalid_value_message, .{});
    var value = imports.read(storage, parts.?.string.data, expires_at) catch |err| {
        if (err == error.OutOfMemory) return error.OutOfMemory;
        return call.fail(invalid_value_message, .{});
    };
    value.deinit(storage.allocator);
    try group_cluster.change(call, group, .{ .whole = .{ .key = key, .expires_at = expires_at } });
    try call.reply.ok();
}

fn end(call: *Call, group: *Group, _: *const Import) !void {
    try group_cluster.change(call, group, .discard);
    try call.reply.ok();
}
