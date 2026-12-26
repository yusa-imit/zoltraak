//! XINFO, which tells what is in a stream and who reads it.

const std = @import("std");
const stream_mod = @import("../storage/stream.zig");
const streams = @import("streams.zig");
const Call = @import("call.zig").Call;
const Command = @import("call.zig").Command;
const StreamId = @import("../storage/stream_id.zig").StreamId;
const findGroup = @import("stream_groups.zig").findGroup;

const Consumer = stream_mod.Consumer;
const Group = stream_mod.Group;
const Stream = stream_mod.Stream;

pub const commands = [_]struct { []const u8, Command }{.{ "XINFO", xinfo }};

/// How many entries of each kind XINFO STREAM FULL shows if nobody says how many.
const full_count = 10;

/// So many entries Redis keeps in one node of its tree.
const node_entries_count = 100;

const subcommands = std.StaticStringMapWithEql(
    Command,
    std.static_string_map.eqlAsciiIgnoreCase,
).initComptime(.{
    .{ "CONSUMERS", consumersOf },
    .{ "GROUPS", groupsOf },
    .{ "STREAM", streamOf },
});

/// XINFO subcommand key ...
fn xinfo(call: *Call) !void {
    const name = call.words[1];
    if (call.is(1, "HELP") and call.words.len == 2) return help(call);
    const subcommand = subcommands.get(name) orelse {
        return call.fail("ERR unknown subcommand '{s}'. Try XINFO HELP.", .{name});
    };
    const is_right = switch (call.words.len) {
        0...2 => false,
        3 => !call.is(1, "CONSUMERS"),
        4 => !call.is(1, "GROUPS"),
        else => call.is(1, "STREAM"),
    };
    if (!is_right) {
        const lower = try std.ascii.allocLowerString(call.arena, name);
        return call.fail("ERR wrong number of arguments for 'xinfo|{s}' command", .{lower});
    }
    try subcommand(call);
}

fn help(call: *Call) !void {
    const lines = [_][]const u8{
        "XINFO <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
        "CONSUMERS <key> <group>",
        "    Show the consumers of a group.",
        "GROUPS <key>",
        "    Show the groups of a stream.",
        "STREAM <key> [FULL [COUNT <count>]]",
        "    Show what is in a stream, with FULL its entries and groups too.",
        "HELP",
        "    Print this help.",
    };
    try call.reply.array(lines.len);
    for (lines) |line| try call.reply.word(line);
}

fn findStream(call: *Call) !*Stream {
    const value = try call.storage.read(call.words[2], .stream) orelse
        return call.fail("ERR no such key", .{});
    return &value.data;
}

fn writeIdOf(call: *Call, name: []const u8, id: StreamId) !void {
    try call.reply.text(name);
    try streams.writeId(&call.reply, id);
}

fn writeInteger(call: *Call, name: []const u8, value: anytype) !void {
    try call.reply.text(name);
    try call.reply.integer(value);
}

/// XINFO CONSUMERS key group
fn consumersOf(call: *Call) !void {
    const group = try findGroup(call, try findStream(call));
    const now_ms = call.storage.nowMs();
    try call.reply.array(group.consumers.items().len);
    for (group.consumers.items()) |consumer| {
        try call.reply.map(4);
        try call.reply.text("name");
        try call.reply.text(consumer.name);
        try writeInteger(call, "pending", consumer.pending_count);
        try writeInteger(call, "idle", @max(0, now_ms - consumer.seen_at_ms));
        const inactive_ms: i64 = if (consumer.active_at_ms) |time_ms|
            @max(0, now_ms - time_ms)
        else
            -1;
        try writeInteger(call, "inactive", inactive_ms);
    }
}

/// XINFO GROUPS key
fn groupsOf(call: *Call) !void {
    const stream = try findStream(call);
    try call.reply.array(stream.groups.items().len);
    for (stream.groups.items()) |group| {
        try call.reply.map(6);
        try call.reply.text("name");
        try call.reply.text(group.name);
        try writeInteger(call, "consumers", group.consumers.items().len);
        try writeInteger(call, "pending", group.pending.count());
        try writeProgress(call, stream, group);
    }
}

/// How far a group has got: three fields.
fn writeProgress(call: *Call, stream: *const Stream, group: *const Group) !void {
    try writeIdOf(call, "last-delivered-id", group.last_id);
    try call.reply.text("entries-read");
    if (group.read_count) |count| try call.reply.integer(count) else try call.reply.nothing();
    try writeInteger(call, "lag", group.lag(stream));
}

/// XINFO STREAM key [FULL [COUNT count]]
fn streamOf(call: *Call) !void {
    const stream = try findStream(call);
    const words_count = call.words.len;
    const has_count = words_count == 6 and call.is(4, "COUNT");
    if (words_count > 3 and (!call.is(3, "FULL") or (words_count > 4 and !has_count))) {
        return call.fail("ERR unknown subcommand or wrong number of arguments for '{s}'. " ++
            "Try XINFO HELP.", .{call.words[1]});
    }
    if (words_count == 3) return writeStream(call, stream);
    const count = if (has_count) try call.integer(5) else full_count;
    const count_max: usize = if (count < 0)
        full_count
    else if (count == 0) std.math.maxInt(usize) else @intCast(count);
    try writeFull(call, stream, count_max);
}

fn writeStream(call: *Call, stream: *const Stream) !void {
    // Only who uses names for messages asks for these
    const has_producers = stream.producers.isUsed();
    try call.reply.map(if (has_producers) 16 else 10);
    try writeSizes(call, stream);
    if (has_producers) try writeProducers(call, stream);
    try writeInteger(call, "groups", stream.groups.items().len);
    const first = stream.entries.first();
    try call.reply.text("first-entry");
    if (first) |entry| try streams.writeEntry(&call.reply, entry) else try call.reply.nothing();
    const last = stream.entries.last();
    try call.reply.text("last-entry");
    if (last) |entry| try streams.writeEntry(&call.reply, entry) else try call.reply.nothing();
}

/// Seven fields. Those on the tree are what Redis would say.
fn writeSizes(call: *Call, stream: *const Stream) !void {
    const count = stream.entries.count();
    const nodes_count = (count + node_entries_count - 1) / node_entries_count;
    try writeInteger(call, "length", count);
    try writeInteger(call, "radix-tree-keys", nodes_count);
    try writeInteger(call, "radix-tree-nodes", nodes_count + 1);
    try writeIdOf(call, "last-generated-id", stream.last_id);
    try writeIdOf(call, "max-deleted-entry-id", stream.deleted_id_max);
    try writeInteger(call, "entries-added", stream.added_count);
    const first_id = if (stream.entries.first()) |entry| entry.id else StreamId.min;
    try writeIdOf(call, "recorded-first-entry-id", first_id);
}

/// Six fields.
fn writeProducers(call: *Call, stream: *const Stream) !void {
    const producers = &stream.producers;
    const counts = producers.counts(call.storage.nowMs());
    try writeInteger(call, "idmp-duration", producers.duration_s);
    try writeInteger(call, "idmp-maxsize", producers.count_max);
    try writeInteger(call, "pids-tracked", counts.producers);
    try writeInteger(call, "iids-tracked", counts.messages);
    try writeInteger(call, "iids-added", producers.added_count);
    try writeInteger(call, "iids-duplicates", producers.duplicates_count);
}

fn writeFull(call: *Call, stream: *const Stream, count_max: usize) !void {
    const has_producers = stream.producers.isUsed();
    try call.reply.map(if (has_producers) 15 else 9);
    try writeSizes(call, stream);
    if (has_producers) try writeProducers(call, stream);
    try call.reply.text("entries");
    try streams.writeEntries(&call.reply, stream.entries.all(), count_max);
    try call.reply.text("groups");
    try call.reply.array(stream.groups.items().len);
    for (stream.groups.items()) |group| {
        try call.reply.map(7);
        try call.reply.text("name");
        try call.reply.text(group.name);
        try writeProgress(call, stream, group);
        try writeInteger(call, "pel-count", group.pending.count());
        try call.reply.text("pending");
        try writePending(call, group, null, count_max);
        try call.reply.text("consumers");
        try call.reply.array(group.consumers.items().len);
        for (group.consumers.items()) |consumer| {
            try writeConsumer(call, group, consumer, count_max);
        }
    }
}

fn writeConsumer(
    call: *Call,
    group: *const Group,
    consumer: *const Consumer,
    count_max: usize,
) !void {
    try call.reply.map(5);
    try call.reply.text("name");
    try call.reply.text(consumer.name);
    try writeInteger(call, "seen-time", consumer.seen_at_ms);
    try writeInteger(call, "active-time", consumer.active_at_ms orelse -1);
    try writeInteger(call, "pel-count", consumer.pending_count);
    try call.reply.text("pending");
    try writePending(call, group, consumer, count_max);
}

/// The first pending entries, of all consumers or of one, whose name is not repeated then.
fn writePending(
    call: *Call,
    group: *const Group,
    consumer: ?*const Consumer,
    count_max: usize,
) !void {
    const total = if (consumer) |one| one.pending_count else group.pending.count();
    const count = @min(total, count_max);
    try call.reply.array(count);
    var it = group.pending.all();
    var written_count: usize = 0;
    while (written_count < count) {
        const pending = it.next().?;
        if (consumer != null and pending.item.consumer != consumer) continue;
        try call.reply.array(if (consumer == null) 4 else 3);
        try streams.writeId(&call.reply, pending.id);
        if (consumer == null) try call.reply.text(pending.item.consumer.name);
        try call.reply.integer(pending.item.delivered_at_ms);
        try call.reply.integer(pending.item.delivery_count);
        written_count += 1;
    }
}
