//! The commands for the entries of a stream.
//!
//! A stream may be empty: it still knows its last ID and its groups. An entry is an array of its
//! ID and its fields, whatever the protocol of the client.

const std = @import("std");
const command_turn = @import("../storage/command_turn.zig");
const producers = @import("../storage/producers.zig");
const stream_mod = @import("../storage/stream.zig");
const Call = @import("call.zig").Call;
const Command = @import("call.zig").Command;
const Entry = @import("../storage/stream_entries.zig").Entry;
const Entries = @import("../storage/stream_entries.zig").StreamEntries;
const Order = @import("../storage/id_map.zig").Order;
const Reply = @import("../protocol/reply.zig").Reply;
const StreamId = @import("../storage/stream_id.zig").StreamId;

const References = stream_mod.References;
const Stream = stream_mod.Stream;
const Trim = stream_mod.Trim;
const Wait = command_turn.Wait;

pub const commands = [_]struct { []const u8, Command }{
    .{ "XADD", xadd },
    .{ "XLEN", xlen },
    .{ "XRANGE", xrange },
    .{ "XREVRANGE", xrevrange },
    .{ "XREAD", xread },
    .{ "XDEL", xdel },
    .{ "XDELEX", xdelex },
    .{ "XTRIM", xtrim },
    .{ "XSETID", xsetid },
    .{ "XCFGSET", xcfgset },
};

/// How many entries a client gets at most that has waited for them and has not said how many.
pub const count_after_wait = 1000;

const id_message = "ERR Invalid stream ID specified as stream command argument";

pub fn writeId(reply: *Reply, id: StreamId) !void {
    var buffer: [StreamId.text_max]u8 = undefined;
    try reply.text(id.write(&buffer));
}

pub fn writeEntry(reply: *Reply, entry: Entry) !void {
    try reply.array(2);
    try writeId(reply, entry.id);
    try reply.array(entry.fields.count);
    var words = entry.fields.iterator();
    while (words.next()) |word| try reply.text(word);
}

/// The first entries of a range, up to `count_max` of them.
pub fn writeEntries(reply: *Reply, entries: Entries.Range, count_max: usize) !void {
    const count = entries.count(count_max);
    try reply.array(count);
    var it = entries;
    for (0..count) |_| try writeEntry(reply, it.next().?);
}

/// An ID, or milliseconds alone, which stand for the first ID in them.
pub fn parseId(call: *Call, index: usize) !StreamId {
    return StreamId.parse(call.words[index], 0) orelse call.fail(id_message, .{});
}

pub fn parseIds(call: *Call, start: usize, end: usize) ![]const StreamId {
    const ids = try call.arena.alloc(StreamId, end - start);
    for (ids, start..) |*id, index| id.* = try parseId(call, index);
    return ids;
}

/// The same, where "-" and "+" are the first and the last ID that there can be.
pub fn parseAnyId(call: *Call, index: usize) !StreamId {
    if (std.mem.eql(u8, call.words[index], "-")) return .min;
    if (std.mem.eql(u8, call.words[index], "+")) return .max;
    return parseId(call, index);
}

/// Where a range starts: "-" and "+" are the ends of a stream, and "(" excludes the ID itself.
pub fn parseStart(call: *Call, index: usize) !StreamId {
    const word = call.words[index];
    if (word.len < 2 or word[0] != '(') return parseAnyId(call, index);
    const id = StreamId.parse(word[1..], 0) orelse return call.fail(id_message, .{});
    return id.next() orelse call.fail("ERR invalid start ID for the interval", .{});
}

/// Where it ends. Milliseconds alone stand for the last ID in them.
pub fn parseEnd(call: *Call, index: usize) !StreamId {
    const word = call.words[index];
    const seq_max = std.math.maxInt(u64);
    if (std.mem.eql(u8, word, "-")) return .min;
    if (std.mem.eql(u8, word, "+")) return .max;
    if (word.len < 2 or word[0] != '(') {
        return StreamId.parse(word, seq_max) orelse call.fail(id_message, .{});
    }
    const id = StreamId.parse(word[1..], seq_max) orelse return call.fail(id_message, .{});
    return id.previous() orelse call.fail("ERR invalid end ID for the interval", .{});
}

/// Milliseconds since 1970, for the IDs of new entries.
fn nowForId(call: *Call) u64 {
    return @intCast(@max(0, call.storage.nowMs()));
}

/// The options of XADD and XTRIM.
const AddOptions = struct {
    trim: ?@FieldType(Trim, "rule") = null,
    is_approximate: bool = false,
    limit: ?u64 = null,
    references: ?References = null,
    makes_stream: bool = true,
    /// Who adds the entry, and the name of the message, or null to make one from what is in it.
    producer: ?[]const u8 = null,
    message: ?[]const u8 = null,

    /// Null if nothing is to be trimmed.
    fn trimOptions(self: *const AddOptions, call: *Call) !?Trim {
        const limit = self.limit orelse 0;
        const rule = self.trim orelse {
            if (limit == 0) return null;
            return call.fail("ERR syntax error, LIMIT cannot be used without specifying a " ++
                "trimming strategy", .{});
        };
        if (self.limit != null and !self.is_approximate) return call.fail("ERR syntax error, " ++
            "LIMIT cannot be used without the special ~ option", .{});
        var trim: Trim = .{ .rule = rule, .references = self.references orelse .keepref };
        if (limit > 0) trim.limit = limit;
        return trim;
    }
};

fn trimStream(call: *Call, stream: *Stream, options: Trim) u64 {
    var trim = options;
    // Without a group there is nobody whose word to wait for
    if (stream.groups.items().len == 0) trim.references = .keepref;
    return stream.trim(call.storage.allocator, trim);
}

/// Reads the options from the word `start` on, and returns the index of the first word that is
/// none. XTRIM has no other words.
fn parseAddOptions(call: *Call, start: usize, is_add: bool, options: *AddOptions) !usize {
    var index = start;
    while (index < call.words.len) : (index += 1) {
        const rest_count = call.words.len - 1 - index;
        if (rest_count > 0 and (call.is(index, "MAXLEN") or call.is(index, "MINID"))) {
            index = try parseTrimRule(call, index, options);
        } else if (rest_count > 0 and call.is(index, "LIMIT")) {
            index += 1;
            const limit = try call.integer(index);
            if (limit < 0) return call.fail("ERR The LIMIT argument must be >= 0.", .{});
            options.limit = @intCast(limit);
        } else if (parseReferences(call.words[index])) |references| {
            if (options.references != null) return call.failSyntax();
            options.references = references;
        } else if (is_add and call.is(index, "NOMKSTREAM")) {
            options.makes_stream = false;
        } else if (is_add and rest_count > 1 and call.is(index, "IDMP")) {
            if (options.producer != null) return call.failSyntax();
            options.producer, options.message = call.words[index + 1 ..][0..2].*;
            index += 2;
        } else if (is_add and rest_count > 0 and call.is(index, "IDMPAUTO")) {
            if (options.producer != null) return call.failSyntax();
            index += 1;
            options.producer = call.words[index];
        } else if (is_add) {
            break;
        } else return call.failSyntax();
    }
    return index;
}

/// MAXLEN|MINID [=|~] threshold. Returns the index of the last word.
fn parseTrimRule(call: *Call, start: usize, options: *AddOptions) !usize {
    if (options.trim != null) return call.fail("ERR syntax error, MAXLEN and MINID options at " ++
        "the same time are not compatible", .{});
    var index = start + 1;
    if (index + 1 < call.words.len) {
        options.is_approximate = call.is(index, "~");
        if (options.is_approximate or call.is(index, "=")) index += 1;
    }
    if (call.is(start, "MINID")) {
        options.trim = .{ .first_id = try parseId(call, index) };
        return index;
    }
    const count_max = try call.integer(index);
    if (count_max < 0) return call.fail("ERR The MAXLEN argument must be >= 0.", .{});
    options.trim = .{ .count_max = @intCast(count_max) };
    return index;
}

fn parseReferences(word: []const u8) ?References {
    for (std.enums.values(References)) |references| {
        if (std.ascii.eqlIgnoreCase(word, @tagName(references))) return references;
    }
    return null;
}

/// XADD key [NOMKSTREAM] [KEEPREF|DELREF|ACKED] [IDMPAUTO producer | IDMP producer message]
/// [MAXLEN|MINID [=|~] threshold [LIMIT count]] *|id field value [field value ...]
fn xadd(call: *Call) !void {
    var options: AddOptions = .{};
    const id_index = try parseAddOptions(call, 2, true, &options);
    if (id_index == call.words.len) return failAddLength(call);
    const wanted = try parseNewId(call, id_index);
    const trim = try options.trimOptions(call);
    if (options.producer != null and wanted != .next) return call.failSyntax();
    const words = call.words[id_index + 1 ..];
    if (words.len < 2 or words.len % 2 != 0) return failAddLength(call);
    if (wanted == .exact and wanted.exact.number() == 0) {
        return call.fail("ERR The ID specified in XADD must be greater than 0-0", .{});
    }

    const existing = try call.storage.find(call.key(), .stream);
    if (existing == null and !options.makes_stream) return call.reply.nothing();
    const stream = existing orelse try call.storage.findOrMake(call.key(), .stream);
    errdefer if (existing == null) call.storage.destroyKey(call.key());
    if (options.producer) |producer| {
        if (options.message == null) options.message = try nameOfMessage(call, words);
        const known = stream.producers.find(
            call.storage.allocator,
            producer,
            options.message.?,
            call.storage.nowMs(),
        );
        if (known) |id| {
            // Nothing but this count has changed, so nobody has to hear of it
            stream.producers.duplicates_count +|= 1;
            call.noteInnerChange(call.key());
            return writeId(&call.reply, id);
        }
    }
    const id = try chooseId(call, stream, wanted);
    try addEntry(call, stream, id, words, &options);
    if (trim) |rule| {
        if (trimStream(call, stream, rule) > 0) call.storage.notify(.stream, "xtrim", call.key());
    }
    try writeId(&call.reply, id);
}

fn failAddLength(call: *Call) Call.Error {
    return call.fail("ERR wrong number of arguments for 'xadd' command", .{});
}

fn addEntry(
    call: *Call,
    stream: *Stream,
    id: StreamId,
    words: []const []const u8,
    options: *const AddOptions,
) !void {
    const gpa = call.storage.allocator;
    try stream.add(gpa, id, words);
    call.noteChange(.stream, "xadd", call.key());
    if (options.producer) |producer| {
        try stream.producers.remember(gpa, producer, .{
            .message = options.message.?,
            .entry_id = id,
            .added_at_ms = call.storage.nowMs(),
        });
    }
}

/// A name that no other message has, made from all that is in this one.
fn nameOfMessage(call: *Call, words: []const []const u8) ![]const u8 {
    var hash: std.crypto.hash.Blake3 = .init(.{});
    hash.update(&std.mem.toBytes(std.mem.nativeToLittle(u32, @intCast(words.len))));
    for (words) |word| {
        hash.update(&std.mem.toBytes(std.mem.nativeToLittle(u32, @intCast(word.len))));
        hash.update(word);
    }
    const name = try call.arena.create([16]u8);
    hash.final(name);
    return name;
}

const NewId = union(enum) {
    /// The next one now.
    next,
    /// The next one in these milliseconds.
    next_in: u64,
    exact: StreamId,
};

fn parseNewId(call: *Call, index: usize) !NewId {
    const word = call.words[index];
    if (std.mem.eql(u8, word, "*")) return .next;
    if (!std.mem.endsWith(u8, word, "-*")) return .{ .exact = try parseId(call, index) };
    const ms = StreamId.parseNumber(word[0 .. word.len - 2]) orelse
        return call.fail(id_message, .{});
    return .{ .next_in = ms };
}

fn chooseId(call: *Call, stream: *const Stream, wanted: NewId) !StreamId {
    const last = stream.last_id;
    if (last.next() == null) return call.fail("ERR The stream has exhausted the last possible " ++
        "ID, unable to add more items", .{});
    const id: StreamId = switch (wanted) {
        .next => return stream.nextId(nowForId(call)).?,
        .next_in => |ms| if (ms == last.ms)
            // After the last one in these milliseconds comes the first one in the next
            last.next().?
        else
            .{ .ms = ms, .seq = 0 },
        .exact => |id| id,
    };
    const is_in_wanted_ms = wanted != .next_in or wanted.next_in == id.ms;
    if (last.isBefore(id) and is_in_wanted_ms) return id;
    return call.fail("ERR The ID specified in XADD is equal or smaller than the target stream " ++
        "top item", .{});
}

/// XLEN key
fn xlen(call: *Call) !void {
    const stream = try call.storage.read(call.key(), .stream) orelse return call.reply.integer(0);
    try call.reply.integer(stream.entries.count());
}

/// XRANGE key start end [COUNT count]
fn xrange(call: *Call) !void {
    const start = try parseStart(call, 2);
    try answerRange(call, start, try parseEnd(call, 3), .ascending);
}

/// XREVRANGE key end start [COUNT count]
fn xrevrange(call: *Call) !void {
    const start = try parseStart(call, 3);
    try answerRange(call, start, try parseEnd(call, 2), .descending);
}

fn answerRange(call: *Call, start: StreamId, end: StreamId, order: Order) !void {
    var count_max: i64 = std.math.maxInt(i64);
    var index: usize = 4;
    while (index < call.words.len) : (index += 2) {
        if (!call.is(index, "COUNT") or index + 1 == call.words.len) return call.failSyntax();
        count_max = @max(0, try call.integer(index + 1));
    }
    const stream = try call.storage.read(call.key(), .stream) orelse return call.reply.array(0);
    if (count_max == 0) return call.reply.noArray();
    const entries = stream.entries.range(start, end, order);
    try writeEntries(&call.reply, entries, @intCast(count_max));
}

/// XREAD [COUNT count] [BLOCK milliseconds] STREAMS key [key ...] id [id ...]
fn xread(call: *Call) !void {
    const options = try parseReadOptions(call, false);
    // What "$" and "+" mean is settled once, before any wait
    const starts = try call.arena.alloc(StreamId, options.keys.len);
    for (starts, options.keys, 0..) |*start, key, place| {
        const stream = try call.storage.read(key, .stream);
        start.* = try parseReadStart(call, options.ids_index + place, stream);
    }
    if (try readStreams(call, &options, starts, false)) return;
    const timeout_ms = options.timeout_ms orelse return call.reply.noArray();
    var wait = Wait.init(call.storage, options.keys, timeout_ms);
    defer wait.deinit();
    while (try call.waitAgain(&wait)) {
        if (try readStreams(call, &options, starts, true)) return;
    }
    try call.reply.noArray();
}

/// After which entry XREAD starts.
fn parseReadStart(call: *Call, index: usize, stream: ?*const Stream) !StreamId {
    const word = call.words[index];
    const last_id = if (stream) |existing| existing.last_id else StreamId.min;
    if (std.mem.eql(u8, word, "$")) return last_id;
    if (std.mem.eql(u8, word, "+")) {
        // The last entry itself, if there is one
        const last = (stream orelse return .min).entries.last() orelse return last_id;
        return last.id.previous().?;
    }
    if (std.mem.eql(u8, word, ">")) return call.fail("ERR The > ID can be specified only when " ++
        "calling XREADGROUP using the GROUP <group> <consumer> option.", .{});
    return parseId(call, index);
}

/// Answer with the entries after `starts`. Returns false if there are none.
fn readStreams(
    call: *Call,
    options: *const ReadOptions,
    starts: []const StreamId,
    has_waited: bool,
) !bool {
    const Found = struct { key: []const u8, entries: Entries.Range };
    var found: std.ArrayList(Found) = .empty;
    for (options.keys, starts) |key, start| {
        // Who waits goes on waiting for a key that became something else
        const existing = call.storage.find(key, .stream) catch |err| switch (err) {
            error.WrongType => if (has_waited) continue else return err,
        };
        const stream = existing orelse continue;
        const entries = stream.after(start);
        if (entries.count(1) > 0) try found.append(call.arena, .{ .key = key, .entries = entries });
    }
    if (found.items.len == 0) return false;
    try writeStreamsLength(&call.reply, found.items.len);
    for (found.items) |stream| {
        try writeStreamKey(&call.reply, stream.key);
        try writeEntries(&call.reply, stream.entries, options.countMax(has_waited));
    }
    return true;
}

/// In RESP3 a map of the streams, otherwise an array of pairs.
pub fn writeStreamsLength(reply: *Reply, count: usize) !void {
    if (reply.is_resp3) try reply.map(count) else try reply.array(count);
}

pub fn writeStreamKey(reply: *Reply, key: []const u8) !void {
    if (!reply.is_resp3) try reply.array(2);
    try reply.text(key);
}

/// The options of XREAD and XREADGROUP.
pub const ReadOptions = struct {
    count: ?u64 = null,
    /// Null if the command does not wait.
    timeout_ms: ?u64 = null,
    group: ?[]const u8 = null,
    consumer: []const u8 = "",
    /// Whether the group takes entries for acknowledged as soon as it has handed them out.
    acknowledges: bool = false,
    keys: []const []const u8 = &.{},
    /// Where the ID of the first key is.
    ids_index: usize = 0,

    pub fn countMax(self: *const ReadOptions, has_waited: bool) usize {
        if (self.count) |count| return count;
        return if (has_waited) count_after_wait else std.math.maxInt(usize);
    }
};

pub fn parseReadOptions(call: *Call, is_group: bool) !ReadOptions {
    var options: ReadOptions = .{};
    var index: usize = 1;
    while (index < call.words.len) : (index += 1) {
        const rest_count = call.words.len - 1 - index;
        if (rest_count > 0 and call.is(index, "BLOCK")) {
            index += 1;
            options.timeout_ms = try parseBlockTime(call, index);
        } else if (rest_count > 0 and call.is(index, "COUNT")) {
            index += 1;
            const count = try call.integer(index);
            options.count = if (count > 0) @intCast(count) else null;
        } else if (rest_count > 0 and call.is(index, "STREAMS")) {
            try parseStreams(call, index + 1, is_group, &options);
            if (is_group and options.group == null) {
                return call.fail("ERR Missing GROUP option for XREADGROUP", .{});
            }
            return options;
        } else if (rest_count > 1 and call.is(index, "GROUP")) {
            if (!is_group) return call.fail("ERR The GROUP option is only supported by " ++
                "XREADGROUP. You called XREAD instead.", .{});
            options.group, options.consumer = call.words[index + 1 ..][0..2].*;
            index += 2;
        } else if (call.is(index, "NOACK")) {
            if (!is_group) return call.fail("ERR The NOACK option is only supported by " ++
                "XREADGROUP. You called XREAD instead.", .{});
            options.acknowledges = true;
        } else return call.failSyntax();
    }
    return call.failSyntax();
}

fn parseStreams(call: *Call, start: usize, is_group: bool, options: *ReadOptions) !void {
    const count = call.words.len - start;
    if (count % 2 != 0) return call.fail("ERR Unbalanced {s} list of streams: for each stream " ++
        "key an ID or '{c}' must be specified.", .{
        if (is_group) "XREADGROUP" else "XREAD",
        @as(u8, if (is_group) '>' else '$'),
    });
    options.keys = call.words[start..][0 .. count / 2];
    options.ids_index = start + count / 2;
}

/// Milliseconds, where zero stands for no end.
fn parseBlockTime(call: *Call, index: usize) !u64 {
    const time_ms = call.integer(index) catch
        return call.fail("ERR timeout is not an integer or out of range", .{});
    if (time_ms < 0) return call.fail("ERR timeout is negative", .{});
    return @intCast(time_ms);
}

/// XDEL key id [id ...]
fn xdel(call: *Call) !void {
    const stream = try call.storage.find(call.key(), .stream) orelse return call.reply.integer(0);
    const ids = try parseIds(call, 2, call.words.len);
    var deleted_count: u64 = 0;
    for (ids) |id| {
        if (stream.delete(call.storage.allocator, id)) deleted_count += 1;
    }
    if (deleted_count > 0) call.noteChange(.stream, "xdel", call.key());
    try call.reply.integer(deleted_count);
}

/// The words of XDELEX and XACKDEL after the key and the group:
/// [KEEPREF|DELREF|ACKED] IDS numids id [id ...]
pub const DeleteOptions = struct {
    references: References,
    ids: []const StreamId,

    pub fn parse(call: *Call, start: usize) !DeleteOptions {
        var references: ?References = null;
        var ids: ?[]const StreamId = null;
        var index = start;
        while (index < call.words.len) {
            if (parseReferences(call.words[index])) |option| {
                if (references != null) return call.failSyntax();
                references = option;
                index += 1;
            } else if (call.is(index, "IDS") and index + 1 < call.words.len and ids == null) {
                const message = "Number of IDs must be a positive integer";
                const count = try call.integerFrom(index + 1, 1, message);
                index += 2;
                if (count > call.words.len - index) return call.fail("ERR The `numids` " ++
                    "parameter must match the number of arguments", .{});
                ids = try parseIds(call, index, index + count);
                index += count;
            } else return call.failSyntax();
        }
        return .{
            .references = references orelse .keepref,
            .ids = ids orelse return call.failSyntax(),
        };
    }
};

/// What XDELEX and XACKDEL say about each entry.
pub const Deletion = enum(i64) { missing = -1, deleted = 1, referenced = 2 };

/// Delete an entry as `references` says. Some group has to have read it for `acked`.
pub fn deleteEntry(call: *Call, stream: *Stream, id: StreamId, references: References) Deletion {
    const gpa = call.storage.allocator;
    if (references == .delref) stream.removeReferences(gpa, id);
    if (stream.entries.get(id) == null) return .missing;
    if (references == .acked) {
        if (stream.groups.items().len == 0 or stream.isReferenced(id)) return .referenced;
    }
    const is_deleted = stream.delete(gpa, id);
    std.debug.assert(is_deleted);
    return .deleted;
}

/// XDELEX key [KEEPREF|DELREF|ACKED] IDS numids id [id ...]
fn xdelex(call: *Call) !void {
    const options = try DeleteOptions.parse(call, 2);
    const stream = try call.storage.find(call.key(), .stream);
    try call.reply.array(options.ids.len);
    var is_deleted = false;
    for (options.ids) |id| {
        const result = if (stream) |existing|
            deleteEntry(call, existing, id, options.references)
        else
            .missing;
        if (result == .deleted) is_deleted = true;
        try call.reply.integer(@backingInt(result));
    }
    // Groups may have forgotten entries that were gone already
    if (stream != null and options.references == .delref) call.noteInnerChange(call.key());
    if (is_deleted) call.noteChange(.stream, "xdel", call.key());
}

/// XTRIM key MAXLEN|MINID [=|~] threshold [LIMIT count] [KEEPREF|DELREF|ACKED]
fn xtrim(call: *Call) !void {
    var options: AddOptions = .{};
    _ = try parseAddOptions(call, 2, false, &options);
    const trim = try options.trimOptions(call) orelse return call.fail("ERR syntax error, " ++
        "XTRIM must be called with a trimming strategy", .{});
    const stream = try call.storage.find(call.key(), .stream) orelse return call.reply.integer(0);
    const trimmed_count = trimStream(call, stream, trim);
    if (trimmed_count > 0) call.noteChange(.stream, "xtrim", call.key());
    try call.reply.integer(trimmed_count);
}

/// XSETID key last-id [ENTRIESADDED entries-added] [MAXDELETEDID max-deleted-id]
fn xsetid(call: *Call) !void {
    const id = try parseId(call, 2);
    var added_count: ?u64 = null;
    var deleted_id_max: StreamId = .min;
    var index: usize = 3;
    while (index < call.words.len) : (index += 2) {
        if (index + 1 == call.words.len) return call.failSyntax();
        if (call.is(index, "ENTRIESADDED")) {
            const count = try call.integer(index + 1);
            if (count < 0) return call.fail("ERR entries_added must be positive", .{});
            added_count = @intCast(count);
        } else if (call.is(index, "MAXDELETEDID")) {
            deleted_id_max = try parseId(call, index + 1);
            if (id.isBefore(deleted_id_max)) return call.fail("ERR The ID specified in XSETID " ++
                "is smaller than the provided max_deleted_entry_id", .{});
        } else return call.failSyntax();
    }
    const stream = try call.storage.find(call.key(), .stream) orelse
        return call.fail("ERR no such key", .{});
    if (stream.entries.last()) |last| {
        if (id.isBefore(last.id)) return call.fail("ERR The ID specified in XSETID is smaller " ++
            "than the target stream top item", .{});
        if (added_count != null and added_count.? < stream.entries.count()) return call.fail(
            "ERR The entries_added specified in XSETID is smaller than the target stream length",
            .{},
        );
    }
    if (id.isBefore(stream.deleted_id_max)) return call.fail("ERR The ID specified in XSETID is " ++
        "smaller than current max_deleted_entry_id", .{});
    stream.last_id = id;
    if (added_count) |count| stream.added_count = count;
    if (deleted_id_max.number() > 0) stream.deleted_id_max = deleted_id_max;
    call.noteInnerChange(call.key());
    call.storage.notify(.stream, "xsetid", call.key());
    try call.reply.ok();
}

/// XCFGSET key [IDMP-DURATION seconds] [IDMP-MAXSIZE count]
fn xcfgset(call: *Call) !void {
    var duration_s: ?u32 = null;
    var count_max: ?u32 = null;
    var index: usize = 2;
    while (index < call.words.len) : (index += 2) {
        if (index + 1 == call.words.len) return call.failSyntax();
        const value = try call.integer(index + 1);
        if (call.is(index, "IDMP-DURATION")) {
            if (value < 1 or value > producers.duration_max_s) {
                return call.fail("ERR invalid duration", .{});
            }
            duration_s = @intCast(value);
        } else if (call.is(index, "IDMP-MAXSIZE")) {
            if (value < 1 or value > producers.count_limit) {
                return call.fail("ERR invalid maxsize", .{});
            }
            count_max = @intCast(value);
        } else return call.failSyntax();
    }
    if (index == 2) return call.failSyntax();
    const stream = try call.storage.find(call.key(), .stream) orelse
        return call.fail("ERR no such key", .{});
    const known = &stream.producers;
    known.configure(
        call.storage.allocator,
        duration_s orelse known.duration_s,
        count_max orelse known.count_max,
    );
    call.noteInnerChange(call.key());
    try call.reply.ok();
}
