//! What a Redis gets as a replica of this server. It runs each command a little later, at a time of
//! its own, and with the means of its version. So it is told what has come of a command where that
//! could be something else there: until when a key lasts, which ID an entry has, which ones a
//! consumer has claimed. What only newer versions know is said with commands of Redis 7.0.
//!
//! A Zoltraak that follows this server at the same time gets the same, and has the same data then.
//!
//! Allocation: an arena, which the words need not outlive.

const std = @import("std");
const command_table = @import("command_table.zig");
const Storage = @import("../storage/memory.zig").Storage;
const Group = stream_data.Group;
const Pending = stream_data.Pending;
const stream_data = @import("../storage/stream.zig");
const StreamId = @import("../storage/stream_id.zig").StreamId;
const value_dump = @import("../storage/value_dump.zig");

const Allocator = std.mem.Allocator;
const Words = []const []const u8;

/// Returns the commands that say together what `words` has done. It has just run.
pub fn of(arena: Allocator, storage: *Storage, words: Words) ![]const Words {
    var self: Told = .{ .arena = arena, .storage = storage, .words = words };
    const info = command_table.find(words[0]) orelse return self.asItIs();
    const tell = tellers[info.number] orelse return self.asItIs();
    try tell(&self);
    return self.commands.items;
}

const Teller = *const fn (*Told) Error!void;
const Error = error{ OutOfMemory, WrongType };

const tellers = command_table.listed(Teller, .{
    .{ "blmove", moved },              .{ "blmpop", firstOfMany },
    .{ "blpop", firstElement },        .{ "brpop", firstElement },
    .{ "brpoplpush", moved },          .{ "bzmpop", firstOfMany },
    .{ "bzpopmax", firstElement },     .{ "bzpopmin", firstElement },
    .{ "delex", removal },             .{ "expire", lifetime },
    .{ "expireat", lifetime },         .{ "getex", lifetime },
    .{ "hexpire", fieldLifetimes },    .{ "hexpireat", fieldLifetimes },
    .{ "hgetdel", fieldLifetimes },    .{ "hgetex", fieldLifetimes },
    .{ "hincrbyfloat", sumOfField },   .{ "hpexpire", fieldLifetimes },
    .{ "hpexpireat", fieldLifetimes }, .{ "hsetex", newFields },
    .{ "incrbyfloat", text },          .{ "msetex", texts },
    .{ "pexpire", lifetime },          .{ "pexpireat", lifetime },
    .{ "psetex", text },               .{ "restore", wholeValue },
    .{ "set", text },                  .{ "setex", text },
    .{ "xackdel", entriesGone },       .{ "xadd", newEntry },
    .{ "xclaim", claims },             .{ "xdelex", entriesGone },
    .{ "xreadgroup", deliveries },     .{ "xtrim", trimmed },
});

const Told = struct {
    arena: Allocator,
    storage: *Storage,
    /// What a client has sent, or the command has passed on.
    words: Words,
    commands: std.ArrayList(Words) = .empty,

    fn asItIs(self: *Told) ![]const Words {
        return self.arena.dupe(Words, &.{self.words});
    }

    fn add(self: *Told, parts: []const Words) !void {
        try self.commands.append(self.arena, try std.mem.concat(self.arena, []const u8, parts));
    }

    fn key(self: *const Told) []const u8 {
        return self.words[1];
    }

    fn is(self: *const Told, index: usize, word: []const u8) bool {
        return std.ascii.eqlIgnoreCase(self.words[index], word);
    }

    fn number(self: *Told, value: anytype) ![]const u8 {
        return std.fmt.allocPrint(self.arena, "{d}", .{value});
    }

    fn id(self: *Told, value: StreamId) ![]const u8 {
        var buffer: [StreamId.text_max]u8 = undefined;
        return self.arena.dupe(u8, value.write(&buffer));
    }
};

/// The key is gone, if it is.
fn removal(self: *Told) Error!void {
    if (self.storage.data.getPtr(self.key()) != null) return;
    try self.add(&.{&.{ "DEL", self.key() }});
}

/// Until when the key lasts now.
fn lifetime(self: *Told) Error!void {
    const value = self.storage.data.getPtr(self.key()) orelse return removal(self);
    if (value.getExpiration()) |time_ms| {
        try self.add(&.{&.{ "PEXPIREAT", self.key(), try self.number(time_ms) }});
    } else try self.add(&.{&.{ "PERSIST", self.key() }});
}

/// The text that the key has now.
fn text(self: *Told) Error!void {
    return textOf(self, self.key());
}

fn textOf(self: *Told, key: []const u8) Error!void {
    const found = try self.storage.find(key, .string) orelse
        return self.add(&.{&.{ "DEL", key }});
    const set: Words = &.{ "SET", key, try self.arena.dupe(u8, found.bytes()) };
    const time_ms = self.storage.data.getPtr(key).?.getExpiration() orelse
        return self.add(&.{set});
    try self.add(&.{ set, &.{ "PXAT", try self.number(time_ms) } });
}

fn texts(self: *Told) Error!void {
    const count = std.fmt.parseInt(usize, self.words[1], 10) catch return;
    for (0..count) |index| try textOf(self, self.words[2 + 2 * index]);
}

/// The value as DUMP gives it. This is for what Redis may do in another way, and nobody does often.
fn wholeValue(self: *Told) Error!void {
    try self.add(&.{&.{ "DEL", self.key() }});
    const value = self.storage.data.getPtr(self.key()) orelse return;
    const bytes = value_dump.write(self.arena, value, self.storage.nowMs()) catch |err| {
        switch (err) {
            error.OutOfMemory => |e| return e,
        }
    };
    const time = try self.number(value.getExpiration() orelse 0);
    try self.add(&.{&.{ "RESTORE", self.key(), time, bytes, "ABSTTL" }});
}

// ---- what waits ----------------------------------------------------------------------------

// A Redis ends if the one that it follows lets it wait for something. Should it not have the same
// data for whatever reason, a command that only looks does nothing there.

/// BLPOP and its like: LMPOP and ZMPOP take the same element, from the first key that has one.
fn firstElement(self: *Told) Error!void {
    const keys = self.words[1 .. self.words.len - 1];
    const is_sorted = self.is(0, "BZPOPMIN") or self.is(0, "BZPOPMAX");
    const end = if (is_sorted)
        if (self.is(0, "BZPOPMIN")) "MIN" else "MAX"
    else if (self.is(0, "BLPOP")) "LEFT" else "RIGHT";
    const name = if (is_sorted) "ZMPOP" else "LMPOP";
    try self.add(&.{ &.{ name, try self.number(keys.len) }, keys, &.{end} });
}

/// BLMPOP and BZMPOP, which begin with the time.
fn firstOfMany(self: *Told) Error!void {
    try self.add(&.{ &.{self.words[0][1..]}, self.words[2..] });
}

/// BLMOVE and BRPOPLPUSH, which end with it.
fn moved(self: *Told) Error!void {
    try self.add(&.{ &.{self.words[0][1..]}, self.words[1 .. self.words.len - 1] });
}

// ---- fields of a hash ----------------------------------------------------------------------

/// The words behind `name` and a number, which are all the rest.
fn listBehind(self: *const Told, name: []const u8) Words {
    const index = for (2..self.words.len) |index| {
        if (self.is(index, name)) break index;
    } else unreachable; // proof: the command has run, so it has a list
    return self.words[index + 2 ..];
}

fn fieldLifetimes(self: *Told) Error!void {
    for (listBehind(self, "FIELDS")) |name| try fieldNow(self, name, .lifetime);
}

fn newFields(self: *Told) Error!void {
    const pairs = listBehind(self, "FIELDS");
    for (0..pairs.len / 2) |index| try fieldNow(self, pairs[2 * index], .value);
}

fn sumOfField(self: *Told) Error!void {
    return fieldNow(self, self.words[2], .value);
}

/// What a field is now: its value too if that may be another one.
fn fieldNow(self: *Told, name: []const u8, changed: enum { lifetime, value }) Error!void {
    const key = self.key();
    const fields = try self.storage.find(key, .hash);
    const found = if (fields) |all| all.get(name, self.storage.nowMs()) else null;
    const field = found orelse return self.add(&.{&.{ "HDEL", key, name }});
    const data = try self.arena.dupe(u8, field.data);
    if (changed == .value) try self.add(&.{&.{ "HSET", key, name, data }});
    if (field.expires_at) |time_ms| {
        const time = try self.number(time_ms);
        try self.add(&.{&.{ "HPEXPIREAT", key, time, "FIELDS", "1", name }});
    } else if (changed == .lifetime) {
        try self.add(&.{&.{ "HPERSIST", key, "FIELDS", "1", name }});
    }
}

// ---- streams -------------------------------------------------------------------------------

/// What XADD and XTRIM say before the ID.
const Options = struct {
    /// Where the ID of XADD is.
    end: usize = 2,
    trims: bool = false,
    /// Whether the command goes by who has an entry, or takes it from them.
    has_references: bool = false,
    has_producer: bool = false,

    fn of(self: *const Told) Options {
        var options: Options = .{};
        while (options.end < self.words.len) {
            const index = options.end;
            if (self.is(index, "MAXLEN") or self.is(index, "MINID")) {
                options.trims = true;
                const has_sign = self.is(index + 1, "=") or self.is(index + 1, "~");
                options.end += if (has_sign) 3 else 2;
            } else if (self.is(index, "LIMIT")) {
                options.end += 2;
            } else if (self.is(index, "KEEPREF") or self.is(index, "NOMKSTREAM")) {
                options.end += 1;
            } else if (self.is(index, "DELREF") or self.is(index, "ACKED")) {
                options.has_references = true;
                options.end += 1;
            } else if (self.is(index, "IDMP") or self.is(index, "IDMPAUTO")) {
                options.has_producer = true;
                options.end += if (self.is(index, "IDMP")) 3 else 2;
            } else break;
        }
        return options;
    }
};

fn newEntry(self: *Told) Error!void {
    const options: Options = .of(self);
    // Redis has no such streams, and a Zoltraak has to remember the message as well
    if (options.has_producer) return self.add(&.{self.words});
    if (options.trims and options.has_references) return wholeValue(self);
    const stream = (try self.storage.find(self.key(), .stream)).?.*;
    const trim: Words = if (options.trims)
        &.{ "MAXLEN", "=", try self.number(stream.entries.count()) }
    else
        &.{};
    const fields = self.words[options.end + 1 ..];
    const last_id = try self.id(stream.last_id);
    try self.add(&.{ &.{ "XADD", self.key() }, trim, &.{last_id}, fields });
}

/// How many entries are left. Redis would count them in another way after `~`.
fn trimmed(self: *Told) Error!void {
    const options: Options = .of(self);
    if (options.has_references) return wholeValue(self);
    const stream = (try self.storage.find(self.key(), .stream)).?.*;
    const count = try self.number(stream.entries.count());
    try self.add(&.{&.{ "XTRIM", self.key(), "MAXLEN", "=", count }});
}

/// XDELEX and XACKDEL: which of the entries are gone, and which groups have not got them any more.
fn entriesGone(self: *Told) Error!void {
    const stream = (try self.storage.find(self.key(), .stream) orelse return removal(self)).*;
    for (listBehind(self, "IDS")) |word| {
        const entry_id = StreamId.parse(word, 0) orelse continue;
        for (stream.groups.items()) |group| {
            if (group.pending.get(entry_id) != null) continue;
            try self.add(&.{&.{ "XACK", self.key(), group.name, word }});
        }
        if (stream.entries.get(entry_id) != null) continue;
        try self.add(&.{&.{ "XDEL", self.key(), word }});
    }
}

/// What XREADGROUP says before its streams.
const Reading = struct {
    group: []const u8 = "",
    consumer: []const u8 = "",
    count: usize = std.math.maxInt(usize),
    keys: Words = &.{},
    /// Each of them after which ID.
    from: Words = &.{},

    fn of(self: *const Told) Reading {
        var reading: Reading = .{};
        var index: usize = 1;
        while (!self.is(index, "STREAMS")) : (index += 1) {
            if (self.is(index, "GROUP")) {
                reading.group, reading.consumer = self.words[index + 1 ..][0..2].*;
                index += 2;
            } else if (self.is(index, "COUNT")) {
                index += 1;
                const count = std.fmt.parseInt(i64, self.words[index], 10) catch 0;
                if (count > 0) reading.count = @intCast(count);
            } else if (self.is(index, "BLOCK")) index += 1;
        }
        const rest = self.words[index + 1 ..];
        reading.keys = rest[0 .. rest.len / 2];
        reading.from = rest[rest.len / 2 ..];
        return reading;
    }
};

/// XREADGROUP: what the consumer has got now, and how far the group is.
fn deliveries(self: *Told) Error!void {
    const reading: Reading = .of(self);
    for (reading.keys, reading.from) |key, from| {
        const stream = (try self.storage.find(key, .stream) orelse continue).*;
        const group = stream.groups.get(reading.group) orelse continue;
        const group_words: Words = &.{ key, reading.group };
        if (std.mem.eql(u8, from, ">")) {
            try newDeliveries(self, group_words, reading.consumer, group);
            continue;
        }
        const consumer: Words = &.{reading.consumer};
        try self.add(&.{ &.{ "XGROUP", "CREATECONSUMER" }, group_words, consumer });
        // It has got these once more
        const after = StreamId.parse(from, 0) orelse continue;
        var left = reading.count;
        var waiting = group.pending.range(after.next() orelse continue, .max, .ascending);
        while (left > 0) {
            const pending = waiting.next() orelse break;
            if (!std.mem.eql(u8, pending.item.consumer.name, reading.consumer)) continue;
            left -= 1;
            if (stream.entries.get(pending.id) == null) continue;
            try claimed(self, group_words, group.last_id, pending.id, pending.item);
        }
    }
}

fn newDeliveries(
    self: *Told,
    group_words: Words,
    consumer_name: []const u8,
    group: *const Group,
) Error!void {
    const now_ms = self.storage.nowMs();
    // They are the ones just before where the group goes on
    var ids: std.ArrayList([]const u8) = .empty;
    var latest = group.pending.range(.min, group.last_id, .descending);
    while (latest.next()) |pending| {
        const is_new = pending.item.delivered_at_ms == now_ms and
            pending.item.delivery_count == 1 and
            std.mem.eql(u8, pending.item.consumer.name, consumer_name);
        if (!is_new) break;
        try ids.append(self.arena, try self.id(pending.id));
    }
    if (ids.items.len == 0) {
        const create: Words = &.{ "XGROUP", "CREATECONSUMER" };
        try self.add(&.{ create, group_words, &.{consumer_name} });
    } else try self.add(&.{
        &.{"XCLAIM"},                          group_words,
        &.{ consumer_name, "0" },              ids.items,
        &.{ "TIME", try self.number(now_ms) }, &.{ "RETRYCOUNT", "1", "FORCE", "JUSTID" },
    });
    const last_id: Words = &.{try self.id(group.last_id)};
    const read: Words = if (group.read_count) |read_count|
        &.{ "ENTRIESREAD", try self.number(read_count) }
    else
        &.{};
    try self.add(&.{ &.{ "XGROUP", "SETID" }, group_words, last_id, read });
}

/// XCLAIM: who has each of the entries now, since when, and how often somebody has got it.
fn claims(self: *Told) Error!void {
    const stream = (try self.storage.find(self.key(), .stream)).?.*;
    const group_words: Words = &.{ self.key(), self.words[2] };
    const group = stream.groups.get(self.words[2]).?;
    try self.add(&.{ &.{ "XGROUP", "CREATECONSUMER" }, group_words, &.{self.words[3]} });
    for (self.words[5..]) |word| {
        const entry_id = StreamId.parse(word, 0) orelse break;
        if (group.pending.get(entry_id)) |pending| {
            try claimed(self, group_words, group.last_id, entry_id, pending);
        } else try self.add(&.{ &.{"XACK"}, group_words, &.{word} });
    }
}

/// How `pending`, the entry with this ID, is now.
fn claimed(
    self: *Told,
    group_words: Words,
    last_id: StreamId,
    entry_id: StreamId,
    pending: *const Pending,
) Error!void {
    try self.add(&.{ &.{"XCLAIM"}, group_words, &.{
        try self.arena.dupe(u8, pending.consumer.name), "0",
        try self.id(entry_id),                          "TIME",
        try self.number(pending.delivered_at_ms),       "RETRYCOUNT",
        try self.number(pending.delivery_count),        "FORCE",
        "JUSTID",                                       "LASTID",
        try self.id(last_id),
    } });
}
