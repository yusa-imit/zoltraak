//! The commands for the groups of consumers that share the entries of a stream.
//!
//! A group hands out each entry once and remembers who has it until it is acknowledged. A change
//! that only a group sees ends no transaction that watches the stream, as in Redis.

const std = @import("std");
const command_turn = @import("../storage/command_turn.zig");
const stream_mod = @import("../storage/stream.zig");
const streams = @import("streams.zig");
const Call = @import("call.zig").Call;
const Command = @import("call.zig").Command;
const Reply = @import("../protocol/reply.zig").Reply;
const StreamId = @import("../storage/stream_id.zig").StreamId;

const Consumer = stream_mod.Consumer;
const Group = stream_mod.Group;
const Stream = stream_mod.Stream;
const Wait = command_turn.Wait;

pub const commands = [_]struct { []const u8, Command }{
    .{ "XGROUP", xgroup },
    .{ "XREADGROUP", xreadgroup },
    .{ "XACK", xack },
    .{ "XACKDEL", xackdel },
    .{ "XPENDING", xpending },
    .{ "XCLAIM", xclaim },
    .{ "XAUTOCLAIM", xautoclaim },
};

const Subcommand = struct {
    words_count: usize,
    /// Whether options may follow.
    has_options: bool = false,
    run: Command,
};

const subcommands = std.StaticStringMapWithEql(
    Subcommand,
    std.static_string_map.eqlAsciiIgnoreCase,
).initComptime(.{
    .{ "CREATE", Subcommand{ .words_count = 5, .has_options = true, .run = create } },
    .{ "SETID", Subcommand{ .words_count = 5, .has_options = true, .run = setId } },
    .{ "DESTROY", Subcommand{ .words_count = 4, .run = destroy } },
    .{ "CREATECONSUMER", Subcommand{ .words_count = 5, .run = createConsumer } },
    .{ "DELCONSUMER", Subcommand{ .words_count = 5, .run = delConsumer } },
});

/// XGROUP subcommand key group ...
fn xgroup(call: *Call) !void {
    const name = call.words[1];
    if (call.is(1, "HELP") and call.words.len == 2) return help(call);
    const subcommand = subcommands.get(name) orelse {
        return call.fail("ERR unknown subcommand '{s}'. Try XGROUP HELP.", .{name});
    };
    const count = call.words.len;
    if (count < subcommand.words_count or
        (count > subcommand.words_count and !subcommand.has_options))
    {
        const lower = try std.ascii.allocLowerString(call.arena, name);
        return call.fail("ERR wrong number of arguments for 'xgroup|{s}' command", .{lower});
    }
    try subcommand.run(call);
}

fn help(call: *Call) !void {
    const lines = [_][]const u8{
        "XGROUP <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
        "CREATE <key> <group> <id|$> [MKSTREAM] [ENTRIESREAD <count>]",
        "    Make a group that starts after the entry <id>, or after the last one.",
        "CREATECONSUMER <key> <group> <consumer>",
        "    Make a consumer in <group>.",
        "DELCONSUMER <key> <group> <consumer>",
        "    Remove a consumer and return how many entries it has not acknowledged.",
        "DESTROY <key> <group>",
        "    Remove a group.",
        "SETID <key> <group> <id|$> [ENTRIESREAD <count>]",
        "    Let <group> go on after the entry <id>, or after the last one.",
        "HELP",
        "    Print this help.",
    };
    try call.reply.array(lines.len);
    for (lines) |line| try call.reply.word(line);
}

/// A group has changed, and nothing else in the stream.
fn noteGroupChange(call: *Call, key: []const u8, event: []const u8) void {
    call.noteInnerChange(key);
    call.storage.notify(.stream, event, key);
}

fn findStream(call: *Call) !*Stream {
    return try call.storage.find(call.words[2], .stream) orelse {
        return call.fail("ERR The XGROUP subcommand requires the key to exist. Note that for " ++
            "CREATE you may want to use the MKSTREAM option to create an empty stream " ++
            "automatically.", .{});
    };
}

/// The group that a subcommand names. XINFO looks for it in the same way.
pub fn findGroup(call: *Call, stream: *const Stream) !*Group {
    const key, const name = call.words[2..4].*;
    return stream.groups.get(name) orelse {
        return call.fail("NOGROUP No such consumer group '{s}' for key name '{s}'", .{ name, key });
    };
}

const GroupOptions = struct { makes_stream: bool = false, read_count: ?u64 = null };

fn parseGroupOptions(call: *Call, is_new: bool) !GroupOptions {
    var options: GroupOptions = .{};
    var index: usize = 5;
    while (index < call.words.len) : (index += 1) {
        if (is_new and call.is(index, "MKSTREAM")) {
            options.makes_stream = true;
        } else if (call.is(index, "ENTRIESREAD") and index + 1 < call.words.len) {
            index += 1;
            const count = try call.integer(index);
            if (count < -1) {
                return call.fail("ERR value for ENTRIESREAD must be positive or -1", .{});
            }
            options.read_count = if (count >= 0) @intCast(count) else null;
        } else return call.fail("ERR unknown subcommand or wrong number of arguments for '{s}'. " ++
            "Try XGROUP HELP.", .{call.words[1]});
    }
    return options;
}

/// XGROUP CREATE key group id|$ [MKSTREAM] [ENTRIESREAD entries-read]
fn create(call: *Call) !void {
    const options = try parseGroupOptions(call, true);
    const key, const name, const start = call.words[2..5].*;
    const existing = if (options.makes_stream)
        try call.storage.find(key, .stream)
    else
        try findStream(call);
    const is_last = std.mem.eql(u8, start, "$");
    const last_id: StreamId = if (!is_last)
        try streams.parseId(call, 4)
    else if (existing) |stream| stream.last_id else .min;
    if (existing) |stream| {
        if (stream.groups.get(name) != null) {
            return call.fail("BUSYGROUP Consumer Group name already exists", .{});
        }
    }
    const stream = existing orelse try call.storage.findOrMake(key, .stream);
    errdefer if (existing == null) call.storage.destroyKey(key);
    const group = try stream.addGroup(call.storage.allocator, name, last_id);
    group.read_count = options.read_count;
    if (existing == null) call.storage.noteChange(key);
    noteGroupChange(call, key, "xgroup-create");
    try call.reply.ok();
}

/// XGROUP SETID key group id|$ [ENTRIESREAD entries-read]
fn setId(call: *Call) !void {
    const options = try parseGroupOptions(call, false);
    const stream = try findStream(call);
    const group = try findGroup(call, stream);
    const is_last = std.mem.eql(u8, call.words[4], "$");
    group.last_id = if (is_last) stream.last_id else try streams.parseAnyId(call, 4);
    group.read_count = options.read_count;
    noteGroupChange(call, call.words[2], "xgroup-setid");
    try call.reply.ok();
}

/// XGROUP DESTROY key group
fn destroy(call: *Call) !void {
    const stream = try findStream(call);
    const is_removed = stream.removeGroup(call.storage.allocator, call.words[3]);
    if (is_removed) noteGroupChange(call, call.words[2], "xgroup-destroy");
    try call.reply.yes(is_removed);
}

/// XGROUP CREATECONSUMER key group consumer
fn createConsumer(call: *Call) !void {
    const key, _, const name = call.words[2..5].*;
    const group = try findGroup(call, try findStream(call));
    const is_new = group.consumers.get(name) == null;
    if (is_new) _ = try addConsumer(call, key, group, name);
    try call.reply.yes(is_new);
}

fn addConsumer(call: *Call, key: []const u8, group: *Group, name: []const u8) !*Consumer {
    const consumer = try group.addConsumer(call.storage.allocator, name, call.storage.nowMs());
    noteGroupChange(call, key, "xgroup-createconsumer");
    return consumer;
}

/// The consumer who asks for entries now. Whoever is not there yet is made, whether there is an
/// entry or not. Only that is a change to record, not every time that somebody asks.
fn arrivingConsumer(call: *Call, key: []const u8, group: *Group, name: []const u8) !*Consumer {
    const consumer = group.consumers.get(name) orelse try addConsumer(call, key, group, name);
    consumer.seen_at_ms = call.storage.nowMs();
    return consumer;
}

/// XGROUP DELCONSUMER key group consumer
fn delConsumer(call: *Call) !void {
    const group = try findGroup(call, try findStream(call));
    const name = call.words[4];
    const consumer = group.consumers.get(name) orelse return call.reply.integer(0);
    try call.reply.integer(consumer.pending_count);
    group.removeConsumer(call.storage.allocator, name);
    noteGroupChange(call, call.words[2], "xgroup-delconsumer");
}

/// XREADGROUP GROUP group consumer [COUNT count] [BLOCK milliseconds] [NOACK]
/// STREAMS key [key ...] id [id ...]
fn xreadgroup(call: *Call) !void {
    const options = try streams.parseReadOptions(call, true);
    if (try readGroup(call, &options, false)) return;
    const timeout_ms = options.timeout_ms orelse return call.reply.noArray();
    var wait = Wait.init(call.storage, options.keys, timeout_ms);
    defer wait.deinit();
    while (try call.waitAgain(&wait)) {
        if (try readGroup(call, &options, true)) return;
    }
    try call.reply.noArray();
}

/// What a consumer asks for in one stream.
const Request = struct {
    key: []const u8,
    stream: *Stream,
    group: *Group,
    /// The entries that it already has, after this one. Null for new entries.
    history_after: ?StreamId,
};

/// Hand out new entries, or show those that the consumer has. Returns false if there are none.
/// Nothing is handed out unless all streams and groups are there.
fn readGroup(call: *Call, options: *const streams.ReadOptions, has_waited: bool) !bool {
    const requests = try call.arena.alloc(Request, options.keys.len);
    for (requests, options.keys, 0..) |*request, key, place| {
        request.* = try findRequest(call, options, key, options.ids_index + place);
    }
    var answers_count: usize = 0;
    for (requests) |request| {
        const name = options.consumer;
        const consumer = try arrivingConsumer(call, request.key, request.group, name);
        if (request.history_after) |id| {
            try showHistory(call, &request, consumer, id, options.countMax(has_waited));
        } else if (!try handOut(call, &request, consumer, options, has_waited)) continue;
        answers_count += 1;
    }
    if (answers_count == 0) return false;
    // A key may be there twice, so only now it is known how many streams have an answer
    var header: Reply = .{ .gpa = call.arena, .is_resp3 = call.reply.is_resp3 };
    try streams.writeStreamsLength(&header, answers_count);
    try call.reply.bytes.insertSlice(call.reply.gpa, 0, header.bytes.items);
    return true;
}

fn findRequest(
    call: *Call,
    options: *const streams.ReadOptions,
    key: []const u8,
    id_index: usize,
) !Request {
    const name = options.group.?;
    const stream = try call.storage.read(key, .stream);
    const group = if (stream) |existing| existing.groups.get(name) else null;
    if (group == null) return call.fail("NOGROUP No such key '{s}' or consumer group '{s}' in " ++
        "XREADGROUP with GROUP option", .{ key, name });
    const word = call.words[id_index];
    if (std.mem.eql(u8, word, "$")) return call.fail("ERR The $ ID is meaningless in the " ++
        "context of XREADGROUP: you want to read the history of this consumer by specifying a " ++
        "proper ID, or use the > ID to get new messages. The $ ID would just return an empty " ++
        "result set.", .{});
    const is_new = std.mem.eql(u8, word, ">");
    return .{
        .key = key,
        .stream = stream.?,
        .group = group.?,
        .history_after = if (is_new) null else try streams.parseId(call, id_index),
    };
}

/// The entries that a consumer has, and which it gets once more. Of one that has been deleted
/// only the ID is left.
fn showHistory(
    call: *Call,
    request: *const Request,
    consumer: *Consumer,
    after_id: StreamId,
    count_max: usize,
) !void {
    try streams.writeStreamKey(&call.reply, request.key);
    const start = after_id.next() orelse return call.reply.array(0);
    var ids: std.ArrayList(StreamId) = .empty;
    if (consumer.pending_count > 0) {
        var it = request.group.pending.range(start, .max, .ascending);
        while (ids.items.len < count_max) {
            const pending = it.next() orelse break;
            if (pending.item.consumer == consumer) try ids.append(call.arena, pending.id);
        }
    }
    try call.reply.array(ids.items.len);
    for (ids.items) |id| {
        if (request.stream.entries.get(id)) |fields| {
            call.noteInnerChange(request.key);
            const pending = request.group.pending.get(id).?;
            pending.delivered_at_ms = call.storage.nowMs();
            pending.delivery_count +|= 1;
            try streams.writeEntry(&call.reply, .{ .id = id, .fields = fields });
        } else {
            try call.reply.array(2);
            try streams.writeId(&call.reply, id);
            try call.reply.noArray();
        }
    }
}

/// Give new entries to a consumer. Returns false if there are none.
fn handOut(
    call: *Call,
    request: *const Request,
    consumer: *Consumer,
    options: *const streams.ReadOptions,
    has_waited: bool,
) !bool {
    const group = request.group;
    var entries = request.stream.after(group.last_id);
    const count = entries.count(options.countMax(has_waited));
    if (count == 0) return false;
    try streams.writeStreamKey(&call.reply, request.key);
    try streams.writeEntries(&call.reply, entries, count);
    const now_ms = call.storage.nowMs();
    var last_id: StreamId = undefined;
    for (0..count) |_| {
        last_id = entries.next().?.id;
        if (options.acknowledges) continue;
        // After XGROUP SETID somebody may have the entry already
        try group.assign(call.storage.allocator, last_id, .{
            .consumer = consumer,
            .delivered_at_ms = now_ms,
            .delivery_count = 1,
        });
    }
    group.advance(request.stream, last_id, count);
    call.noteInnerChange(request.key);
    consumer.active_at_ms = now_ms;
    return true;
}

/// XACK key group id [id ...]
fn xack(call: *Call) !void {
    const stream = try call.storage.find(call.key(), .stream) orelse return call.reply.integer(0);
    const group = stream.groups.get(call.words[2]) orelse return call.reply.integer(0);
    var acknowledged_count: u64 = 0;
    for (try streams.parseIds(call, 3, call.words.len)) |id| {
        if (group.acknowledge(call.storage.allocator, id)) acknowledged_count += 1;
    }
    if (acknowledged_count > 0) call.noteInnerChange(call.key());
    try call.reply.integer(acknowledged_count);
}

/// XACKDEL key group [KEEPREF|DELREF|ACKED] IDS numids id [id ...]
fn xackdel(call: *Call) !void {
    const options = try streams.DeleteOptions.parse(call, 3);
    const stream = try call.storage.find(call.key(), .stream);
    const group = if (stream) |existing| existing.groups.get(call.words[2]) else null;
    try call.reply.array(options.ids.len);
    var is_deleted = false;
    for (options.ids) |id| {
        var result: streams.Deletion = .missing;
        // Only who has the entry can be done with it
        if (group != null and group.?.acknowledge(call.storage.allocator, id)) {
            call.noteInnerChange(call.key());
            result = streams.deleteEntry(call, stream.?, id, options.references);
        }
        if (result == .deleted) is_deleted = true;
        try call.reply.integer(@backingInt(result));
    }
    if (is_deleted) call.noteChange(.stream, "xdel", call.key());
}

/// The group in the words of a command: key group ...
fn findKeyAndGroup(call: *Call, stream: ?*Stream) !*Group {
    const key, const name = call.words[1..3].*;
    if (stream) |existing| if (existing.groups.get(name)) |group| return group;
    return call.fail("NOGROUP No such key '{s}' or consumer group '{s}'", .{ key, name });
}

/// XPENDING key group [[IDLE min-idle-time] start end count [consumer]]
fn xpending(call: *Call) !void {
    if (call.words.len == 3) {
        const stream = try call.storage.read(call.key(), .stream);
        return writePendingSummary(call, try findKeyAndGroup(call, stream));
    }
    const has_idle = call.is(3, "IDLE");
    const start_index: usize = if (has_idle) 5 else 3;
    const idle_min_ms = if (has_idle and call.words.len > 4) try call.integer(4) else 0;
    const rest_count = call.words.len -| start_index;
    if (rest_count < 3 or rest_count > 4) return call.failSyntax();
    const count_max: usize = @intCast(@max(0, try call.integer(start_index + 2)));
    const start = try streams.parseStart(call, start_index);
    const end = try streams.parseEnd(call, start_index + 1);
    const stream = try call.storage.read(call.key(), .stream);
    const group = try findKeyAndGroup(call, stream);
    var consumer: ?*Consumer = null;
    if (rest_count == 4) {
        consumer = group.consumers.get(call.words[start_index + 3]) orelse {
            return call.reply.array(0);
        };
    }
    const now_ms = call.storage.nowMs();
    const Entry = @TypeOf(group.pending).Entry;
    var found: std.ArrayList(Entry) = .empty;
    var it = group.pending.range(start, end, .ascending);
    while (found.items.len < count_max) {
        const pending = it.next() orelse break;
        if (consumer != null and pending.item.consumer != consumer) continue;
        if (now_ms - pending.item.delivered_at_ms < idle_min_ms) continue;
        try found.append(call.arena, pending);
    }
    try call.reply.array(found.items.len);
    for (found.items) |pending| {
        try call.reply.array(4);
        try streams.writeId(&call.reply, pending.id);
        try call.reply.text(pending.item.consumer.name);
        try call.reply.integer(@max(0, now_ms - pending.item.delivered_at_ms));
        try call.reply.integer(pending.item.delivery_count);
    }
}

/// How many entries are pending, the first and the last, and how many each consumer has.
fn writePendingSummary(call: *Call, group: *const Group) !void {
    try call.reply.array(4);
    try call.reply.integer(group.pending.count());
    if (group.pending.count() == 0) {
        try call.reply.nothing();
        try call.reply.nothing();
        return call.reply.noArray();
    }
    try streams.writeId(&call.reply, group.pending.first().?.id);
    try streams.writeId(&call.reply, group.pending.last().?.id);
    var consumers_count: usize = 0;
    for (group.consumers.items()) |consumer| {
        if (consumer.pending_count > 0) consumers_count += 1;
    }
    try call.reply.array(consumers_count);
    for (group.consumers.items()) |consumer| {
        if (consumer.pending_count == 0) continue;
        try call.reply.array(2);
        try call.reply.text(consumer.name);
        const text = try std.fmt.allocPrint(call.arena, "{d}", .{consumer.pending_count});
        try call.reply.text(text);
    }
}

fn parseIdleMin(call: *Call, comptime name: []const u8) !i64 {
    const idle_ms = call.integer(4) catch
        return call.fail("ERR Invalid min-idle-time argument for " ++ name, .{});
    return @max(0, idle_ms);
}

const ClaimOptions = struct {
    ids: []const StreamId,
    /// Null for now.
    delivered_at_ms: ?i64 = null,
    /// Null to count one more, unless only the IDs are asked for.
    delivery_count: ?u64 = null,
    /// Whether to claim entries that nobody has.
    is_forced: bool = false,
    has_ids_only: bool = false,
    last_id: StreamId = .min,

    fn parse(call: *Call) !ClaimOptions {
        var index: usize = 5;
        while (index < call.words.len) : (index += 1) {
            // The first word that is no ID has to be an option
            if (StreamId.parse(call.words[index], 0) == null) break;
        }
        var options: ClaimOptions = .{ .ids = try streams.parseIds(call, 5, index) };
        while (index < call.words.len) : (index += 1) {
            if (call.is(index, "FORCE")) {
                options.is_forced = true;
            } else if (call.is(index, "JUSTID")) {
                options.has_ids_only = true;
            } else if (index + 1 < call.words.len and try options.parsePair(call, index)) {
                index += 1;
            } else {
                const word = call.words[index];
                return call.fail("ERR Unrecognized XCLAIM option '{s}'", .{word});
            }
        }
        return options;
    }

    /// Returns false if the word at `index` is no option with a value after it.
    fn parsePair(self: *ClaimOptions, call: *Call, index: usize) !bool {
        const now_ms = call.storage.nowMs();
        if (call.is(index, "IDLE")) {
            const idle_ms = call.integer(index + 1) catch
                return call.fail("ERR Invalid IDLE option argument for XCLAIM", .{});
            self.delivered_at_ms = now_ms -| idle_ms;
        } else if (call.is(index, "TIME")) {
            self.delivered_at_ms = call.integer(index + 1) catch
                return call.fail("ERR Invalid TIME option argument for XCLAIM", .{});
        } else if (call.is(index, "RETRYCOUNT")) {
            const count = call.integer(index + 1) catch
                return call.fail("ERR Invalid RETRYCOUNT option argument for XCLAIM", .{});
            self.delivery_count = if (count >= 0) @intCast(count) else null;
        } else if (call.is(index, "LASTID")) {
            self.last_id = try streams.parseId(call, index + 1);
        } else return false;
        // The clock of the client may be ahead
        if (self.delivered_at_ms) |time_ms| {
            if (time_ms < 0 or time_ms > now_ms) self.delivered_at_ms = null;
        }
        return true;
    }
};

/// XCLAIM key group consumer min-idle-time id [id ...] [IDLE milliseconds] [TIME unix-milliseconds]
/// [RETRYCOUNT count] [FORCE] [JUSTID] [LASTID last-id]
fn xclaim(call: *Call) !void {
    const stream = try call.storage.find(call.key(), .stream);
    const group = try findKeyAndGroup(call, stream);
    const idle_min_ms = try parseIdleMin(call, "XCLAIM");
    const options = try ClaimOptions.parse(call);
    const gpa = call.storage.allocator;
    const now_ms = call.storage.nowMs();
    const consumer = try arrivingConsumer(call, call.key(), group, call.words[3]);
    if (group.last_id.isBefore(options.last_id)) {
        group.last_id = options.last_id;
        call.noteInnerChange(call.key());
    }
    var claimed: std.ArrayList(StreamId) = .empty;
    for (options.ids) |id| {
        if (stream.?.entries.get(id) == null) {
            // Nobody can do anything with it any more
            if (group.acknowledge(gpa, id)) call.noteInnerChange(call.key());
            continue;
        }
        const pending = group.pending.get(id);
        if (pending == null and !options.is_forced) continue;
        if (pending) |current| {
            if (now_ms - current.delivered_at_ms < idle_min_ms) continue;
        }
        const count_before = if (pending) |current| current.delivery_count else 1;
        const count_added: u64 = if (options.has_ids_only) 0 else 1;
        try group.assign(gpa, id, .{
            .consumer = consumer,
            .delivered_at_ms = options.delivered_at_ms orelse now_ms,
            .delivery_count = options.delivery_count orelse count_before +| count_added,
        });
        try claimed.append(call.arena, id);
    }
    if (claimed.items.len > 0) {
        consumer.active_at_ms = now_ms;
        call.noteInnerChange(call.key());
    }
    try writeClaimed(call, stream.?, claimed.items, options.has_ids_only);
}

fn writeClaimed(call: *Call, stream: *const Stream, ids: []const StreamId, ids_only: bool) !void {
    try call.reply.array(ids.len);
    for (ids) |id| {
        if (ids_only) {
            try streams.writeId(&call.reply, id);
        } else {
            const fields = stream.entries.get(id).?;
            try streams.writeEntry(&call.reply, .{ .id = id, .fields = fields });
        }
    }
}

/// How many entries XAUTOCLAIM looks at for each one that it may claim.
const looks_per_claim = 10;

/// XAUTOCLAIM key group consumer min-idle-time start [COUNT count] [JUSTID]
fn xautoclaim(call: *Call) !void {
    const idle_min_ms = try parseIdleMin(call, "XAUTOCLAIM");
    const start = try streams.parseStart(call, 5);
    var count_max: usize = 100;
    var has_ids_only = false;
    var index: usize = 6;
    while (index < call.words.len) : (index += 1) {
        if (call.is(index, "COUNT") and index + 1 < call.words.len) {
            index += 1;
            count_max = try call.integerFrom(index, 1, "COUNT must be > 0");
            // Redis says the same of what is too much for it
            const is_too_much = count_max > std.math.maxInt(i64) / 16;
            if (is_too_much) return call.fail("ERR COUNT must be > 0", .{});
        } else if (call.is(index, "JUSTID")) {
            has_ids_only = true;
        } else return call.failSyntax();
    }
    const stream = try call.storage.find(call.key(), .stream);
    const group = try findKeyAndGroup(call, stream);

    const consumer = try arrivingConsumer(call, call.key(), group, call.words[3]);
    var claimed: std.ArrayList(StreamId) = .empty;
    var missing: std.ArrayList(StreamId) = .empty;
    var next: ?StreamId = start;
    for (0..count_max *| looks_per_claim) |_| {
        if (claimed.items.len + missing.items.len == count_max) break;
        var it = group.pending.range(next orelse break, .max, .ascending);
        const pending = it.next() orelse break;
        next = pending.id.next();
        if (stream.?.entries.get(pending.id) == null) {
            try missing.append(call.arena, pending.id);
            _ = group.acknowledge(call.storage.allocator, pending.id);
            continue;
        }
        const now_ms = call.storage.nowMs();
        if (now_ms - pending.item.delivered_at_ms < idle_min_ms) continue;
        const count_added: u64 = if (has_ids_only) 0 else 1;
        try group.assign(call.storage.allocator, pending.id, .{
            .consumer = consumer,
            .delivered_at_ms = now_ms,
            .delivery_count = pending.item.delivery_count +| count_added,
        });
        try claimed.append(call.arena, pending.id);
    }
    if (claimed.items.len > 0) consumer.active_at_ms = call.storage.nowMs();
    if (claimed.items.len + missing.items.len > 0) call.noteInnerChange(call.key());
    try passOnClaimed(call, &.{ claimed.items, missing.items }, has_ids_only);

    // Where the next call goes on: at an entry that this one has not looked at
    var rest = group.pending.range(next orelse .max, .max, .ascending);
    const following = if (next == null) null else rest.next();
    try call.reply.array(3);
    try streams.writeId(&call.reply, if (following) |pending| pending.id else .min);
    try writeClaimed(call, stream.?, claimed.items, has_ids_only);
    try call.reply.array(missing.items.len);
    for (missing.items) |id| try streams.writeId(&call.reply, id);
}

/// Let others claim these, and not look for them: what is idle for long enough is another question
/// at another time.
fn passOnClaimed(call: *Call, lists: []const []const StreamId, has_ids_only: bool) !void {
    const group_words = call.words[1..3];
    const consumer_name = call.words[3];
    var words: std.ArrayList([]const u8) = .empty;
    try words.append(call.arena, "XCLAIM");
    try words.appendSlice(call.arena, group_words);
    try words.appendSlice(call.arena, &.{ consumer_name, call.words[4] });
    const start_len = words.items.len;
    for (lists) |ids| for (ids) |id| {
        var buffer: [StreamId.text_max]u8 = undefined;
        try words.append(call.arena, try call.arena.dupe(u8, id.write(&buffer)));
    };
    if (words.items.len == start_len) {
        // There can be a new consumer all the same
        const parts: []const []const []const u8 =
            &.{ &.{ "XGROUP", "CREATECONSUMER" }, group_words, &.{consumer_name} };
        return call.passOn(try std.mem.concat(call.arena, []const u8, parts));
    }
    if (has_ids_only) try words.append(call.arena, "JUSTID");
    call.passOn(words.items);
}
