//! Streams in the format of Redis (see `redis_values.zig`).
//!
//! The entries come in listpacks of up to 100, each after the ID of its first entry. A listpack
//! begins with what it has in it and with the fields of that first entry, which others leave out
//! if they have the same. Then come for each entry:
//!
//!   flags, the ID as a distance from the first one in two numbers, the number of fields and the
//!   fields with their values or only the values, and how many elements that were
//!
//! After them: how many entries there are, the last ID, and since version 7.0 the first one, the
//! highest that was deleted and how many were ever added. The groups follow, each with its name,
//! its last ID, how many it has read since 7.0, all that is pending, and its consumers with what
//! is pending there. Since 8.6 there are the producers.

const std = @import("std");
const redis_packs = @import("redis_packs.zig");
const redis_values = @import("redis_values.zig");
const producers = @import("producers.zig");
const ListWriter = @import("../utils/list_writer.zig").ListWriter;
const Item = redis_packs.Item;
const Items = redis_packs.Items;
const Source = redis_values.Source;
const Stream = @import("stream.zig").Stream;
const StreamId = @import("stream_id.zig").StreamId;

const Allocator = std.mem.Allocator;
const Fields = @import("stream.zig").Fields;
const Group = @import("stream.zig").Group;
const writeLen = redis_values.writeLen;
const writeString = redis_values.writeString;

const Flags = packed struct(u8) {
    /// It is not there any more.
    is_deleted: bool = false,
    has_first_fields: bool = false,
    unused: u6 = 0,
};

/// Where a listpack ends, as in Redis: `stream-node-max-entries` and `stream-node-max-bytes`.
const pack_entries_max = 100;
const pack_bytes_max = 4096;

/// How many entries a group has read, if nobody knows.
const read_count_unknown = std.math.maxInt(u64);

/// As type 19, which Redis 7.0 can read. When a consumer last got an entry is not in it.
pub fn write(w: ListWriter, stream: *const Stream, scratch: Allocator) Allocator.Error!void {
    var packs: std.ArrayList(u8) = .empty;
    defer packs.deinit(scratch);
    const packs_count = try writePacks(.init(&packs, scratch), stream, scratch);
    try writeLen(w, packs_count);
    try w.writeAll(packs.items);
    try writeLen(w, stream.entries.count());
    try writeId(w, stream.last_id);
    try writeId(w, if (stream.entries.first()) |entry| entry.id else .min);
    try writeId(w, stream.deleted_id_max);
    try writeLen(w, stream.added_count);
    try writeLen(w, stream.groups.items().len);
    for (stream.groups.items()) |group| try writeGroup(w, group);
}

/// Returns how many there are.
fn writePacks(w: ListWriter, stream: *const Stream, scratch: Allocator) Allocator.Error!u64 {
    var bytes: std.ArrayList(u8) = .empty;
    defer bytes.deinit(scratch);
    var count: u64 = 0;
    var entries = stream.entries.all();
    var next = entries.next();
    while (next) |first| {
        // It says at its start how many entries it has
        const entries_count = countForPack(stream, first.id);
        bytes.clearRetainingCapacity();
        var pack: redis_packs.Listpack = try .begin(.init(&bytes, scratch));
        const fields_count = first.item.count() / 2;
        try pack.integer(entries_count);
        try pack.integer(0);
        try pack.integer(fields_count);
        var words = first.item.iterator();
        while (words.next()) |name| : (_ = words.next()) try pack.text(name);
        try pack.integer(0);
        for (0..entries_count) |_| {
            const entry = next.?;
            try writeEntry(&pack, first.id, first.item.*, entry.id, entry.item.*);
            next = entries.next();
        }
        try pack.end();
        try writeLen(w, id_size);
        try writeRawId(w, first.id);
        try writeString(w, bytes.items);
        count += 1;
    }
    return count;
}

/// How many entries from the one with `id` on come into one listpack.
fn countForPack(stream: *const Stream, id: StreamId) u32 {
    var entries = stream.entries.range(id, .max, .ascending);
    var count: u32 = 0;
    var bytes: usize = 0;
    while (entries.next()) |entry| {
        bytes += entry.item.bytes.len;
        if (count > 0 and bytes > pack_bytes_max) break;
        count += 1;
        if (count == pack_entries_max) break;
    }
    return count;
}

fn writeEntry(
    pack: *redis_packs.Listpack,
    first_id: StreamId,
    first: Fields,
    id: StreamId,
    fields: Fields,
) Allocator.Error!void {
    const count_before = pack.count;
    const is_same = hasSameNames(first, fields);
    try pack.integer(@as(u8, @bitCast(Flags{ .has_first_fields = is_same })));
    try pack.integer(@bitCast(id.ms -% first_id.ms));
    try pack.integer(@bitCast(id.seq -% first_id.seq));
    if (!is_same) try pack.integer(fields.count() / 2);
    var words = fields.iterator();
    while (words.next()) |name| {
        if (!is_same) try pack.text(name);
        try pack.text(words.next().?);
    }
    try pack.integer(pack.count - count_before);
}

fn hasSameNames(one: Fields, other: Fields) bool {
    if (one.count() != other.count()) return false;
    var words = one.iterator();
    var other_words = other.iterator();
    while (words.next()) |name| {
        if (!std.mem.eql(u8, name, other_words.next().?)) return false;
        _ = words.next();
        _ = other_words.next();
    }
    return true;
}

const id_size = 16;

fn writeRawId(w: ListWriter, id: StreamId) Allocator.Error!void {
    try w.writeInt(u128, id.number(), .big);
}

fn writeId(w: ListWriter, id: StreamId) Allocator.Error!void {
    try writeLen(w, id.ms);
    try writeLen(w, id.seq);
}

fn writeGroup(w: ListWriter, group: *const Group) Allocator.Error!void {
    try writeString(w, group.name);
    try writeId(w, group.last_id);
    try writeLen(w, group.read_count orelse read_count_unknown);
    try writeLen(w, group.pending.count());
    var pending = group.pending.all();
    while (pending.next()) |entry| {
        try writeRawId(w, entry.id);
        try w.writeInt(i64, entry.item.delivered_at_ms, .little);
        try writeLen(w, entry.item.delivery_count);
    }
    try writeLen(w, group.consumers.items().len);
    for (group.consumers.items()) |consumer| {
        try writeString(w, consumer.name);
        try w.writeInt(i64, consumer.seen_at_ms, .little);
        try writeLen(w, consumer.pending_count);
        var own = group.pending.all();
        while (own.next()) |entry| {
            if (entry.item.consumer == consumer) try writeRawId(w, entry.id);
        }
    }
}

pub fn read(source: *Source, value_type: redis_values.Type, gpa: Allocator) !Stream {
    var stream: Stream = .empty;
    errdefer stream.deinit(gpa);
    const version: Version = switch (value_type) {
        .stream => .v5_0,
        .stream_2 => .v7_0,
        .stream_3 => .v7_2,
        .stream_4 => .v8_6,
        .stream_5 => .v8_8,
        else => return error.InvalidData, // the caller asks for none of them
    };
    for (0..try source.count()) |_| try readPack(source, gpa, &stream);
    if (try source.len() != stream.entries.count()) return error.InvalidData;
    const last_id = try readId(source);
    if (last_id.isBefore(stream.last_id)) return error.InvalidData;
    stream.last_id = last_id;
    if (version.isFrom(.v7_0)) {
        _ = try readId(source); // the first one
        stream.deleted_id_max = try readId(source);
        stream.added_count = @min(try source.len(), 1 << 62);
        if (stream.added_count < stream.entries.count()) return error.InvalidData;
    }
    for (0..try source.count()) |_| try readGroup(source, version, gpa, &stream);
    if (version.isFrom(.v8_6)) try readProducers(source, gpa, &stream.producers);
    return stream;
}

const Version = enum {
    v5_0,
    v7_0,
    v7_2,
    v8_6,
    v8_8,

    fn isFrom(self: Version, other: Version) bool {
        return @backingInt(self) >= @backingInt(other);
    }
};

fn readId(source: *Source) !StreamId {
    const ms = try source.len();
    return .{ .ms = ms, .seq = try source.len() };
}

fn readRawId(source: *Source) !StreamId {
    const ms = try source.int(u64, .big);
    return .{ .ms = ms, .seq = try source.int(u64, .big) };
}

fn readPack(source: *Source, gpa: Allocator, stream: *Stream) !void {
    const arena = source.arena;
    var first_source: Source = .{ .data = try source.string(), .arena = arena };
    const first_id = try readRawId(&first_source);
    var items = try source.items(.listpack);
    const entries_count = try nextInteger(&items);
    const deleted_count = try nextInteger(&items);
    const names = try arena.alloc([]const u8, try nextCount(&items));
    defer arena.free(names);
    for (names) |*name| name.* = try nextText(&items, arena);
    if (try nextInteger(&items) != 0) return error.InvalidData;

    var words: std.ArrayList([]const u8) = .empty;
    defer words.deinit(arena);
    var found_counts: [2]i64 = @splat(0);
    while (try items.next()) |item| {
        const flags: Flags = @bitCast(std.math.cast(u8, try item.asInteger()) orelse
            return error.InvalidData);
        const ms_distance: u64 = @bitCast(try nextInteger(&items));
        const seq_distance: u64 = @bitCast(try nextInteger(&items));
        words.clearRetainingCapacity();
        const fields_count = if (flags.has_first_fields) names.len else try nextCount(&items);
        for (0..fields_count) |index| {
            const name = if (flags.has_first_fields) names[index] else try nextText(&items, arena);
            try words.append(arena, name);
            try words.append(arena, try nextText(&items, arena));
        }
        _ = try nextInteger(&items); // for whoever goes backwards
        found_counts[@intFromBool(flags.is_deleted)] += 1;
        if (flags.is_deleted) continue;
        const id: StreamId = .{
            .ms = first_id.ms +% ms_distance,
            .seq = first_id.seq +% seq_distance,
        };
        const is_first = stream.entries.count() == 0;
        if (!is_first and !stream.last_id.isBefore(id)) return error.InvalidData;
        try stream.insert(gpa, id, words.items);
    }
    if (found_counts[0] != entries_count or found_counts[1] != deleted_count) {
        return error.InvalidData;
    }
}

fn nextInteger(items: *Items) !i64 {
    return (try items.next() orelse return error.InvalidData).asInteger();
}

/// A number of things, each of which has at least one byte.
fn nextCount(items: *Items) !usize {
    const count = try nextInteger(items);
    if (count < 0 or count > items.rest.len) return error.InvalidData;
    return @intCast(count);
}

fn nextText(items: *Items, arena: Allocator) ![]const u8 {
    return switch (try items.next() orelse return error.InvalidData) {
        .text => |text| text,
        .integer => |number| std.fmt.allocPrint(arena, "{d}", .{number}),
    };
}

/// What is pending in a group, before it is known who has it.
const Waiting = struct {
    id: StreamId,
    delivered_at_ms: i64,
    delivery_count: u64,

    fn order(id: StreamId, item: Waiting) std.math.Order {
        return std.math.order(id.number(), item.id.number());
    }
};

fn readGroup(source: *Source, version: Version, gpa: Allocator, stream: *Stream) !void {
    const name = try source.string();
    if (stream.groups.get(name) != null) return error.InvalidData;
    const group = try stream.addGroup(gpa, name, try readId(source));
    group.read_count = if (version.isFrom(.v7_0)) known: {
        const count = try source.len();
        break :known if (count == read_count_unknown) null else @min(count, 1 << 62);
    } else stream.countUpTo(group.last_id);

    const waiting = try source.arena.alloc(Waiting, try source.count());
    defer source.arena.free(waiting);
    for (waiting, 0..) |*item, index| {
        item.* = .{
            .id = try readRawId(source),
            .delivered_at_ms = try source.time(),
            .delivery_count = @min(try source.len(), 1 << 62),
        };
        if (index > 0 and !waiting[index - 1].id.isBefore(item.id)) return error.InvalidData;
    }
    for (0..try source.count()) |_| try readConsumer(source, version, gpa, group, waiting);
    if (group.pending.count() != waiting.len) return error.InvalidData;
    // Entries that a consumer has given back, which are nobody's then: there is no such thing here
    if (version.isFrom(.v8_8) and try source.len() > 0) return error.InvalidData;
}

fn readConsumer(
    source: *Source,
    version: Version,
    gpa: Allocator,
    group: *Group,
    waiting: []const Waiting,
) !void {
    const name = try source.string();
    if (group.consumers.get(name) != null) return error.InvalidData;
    const consumer = try group.addConsumer(gpa, name, try source.time());
    consumer.active_at_ms = if (version.isFrom(.v7_2)) active: {
        const time_ms = try source.int(i64, .little);
        break :active if (time_ms < 0) null else @min(time_ms, 1 << 62);
    } else consumer.seen_at_ms;
    for (0..try source.count()) |_| {
        const id = try readRawId(source);
        const index = std.sort.binarySearch(Waiting, waiting, id, Waiting.order) orelse
            return error.InvalidData;
        if (group.pending.get(id) != null) return error.InvalidData;
        try group.assign(gpa, id, .{
            .consumer = consumer,
            .delivered_at_ms = waiting[index].delivered_at_ms,
            .delivery_count = waiting[index].delivery_count,
        });
    }
}

fn readProducers(source: *Source, gpa: Allocator, known: *producers.Producers) !void {
    known.duration_s = @intCast(std.math.clamp(try source.len(), 1, producers.duration_max_s));
    known.count_max = @intCast(std.math.clamp(try source.len(), 1, producers.count_limit));
    for (0..try source.count()) |_| {
        const name = try source.string();
        for (0..try source.count()) |_| {
            const message = try source.string();
            if (known.all.getPtr(name)) |producer| {
                if (producer.entries.contains(message)) return error.InvalidData;
            }
            const id = try readId(source);
            // In Redis the ID says when it was added
            const added_at_ms: i64 = @intCast(@min(id.ms, 1 << 62));
            try known.remember(gpa, name, .{
                .message = message,
                .entry_id = id,
                .added_at_ms = added_at_ms,
            });
        }
    }
    known.added_count = @min(try source.len(), 1 << 62);
    known.duplicates_count = @min(try source.len(), 1 << 62);
}
