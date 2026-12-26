//! The bytes of a value, in snapshots and for DUMP, RESTORE and COPY.
//!
//! The format is Zoltraak's own, not the one of Redis. Integers are little-endian, and a blob is
//! its length in 4 bytes and then its bytes. An expiry is a flag byte, and if that is 1, Unix
//! milliseconds in 8 bytes.
//!
//! Version 2 added the expiry of each hash field, the consumer groups of a stream and its
//! idempotent producers. Version 3 has the right ranks in a HyperLogLog. Older versions are still
//! read.
//!
//! What it reads may come from anyone. Of the types that Redis has too, it takes nothing that the
//! commands could not make.

const std = @import("std");
const memory = @import("memory.zig");
const json_value = @import("json_value.zig");
const HashFields = @import("hash_fields.zig").HashFields;
const HyperLogLog = @import("hyper_log_log.zig").HyperLogLog;
const ListElements = @import("list_elements.zig").ListElements;
const ListWriter = @import("../utils/list_writer.zig").ListWriter;
const SetMembers = @import("set_members.zig").SetMembers;
const SortedMembers = @import("sorted_members.zig").SortedMembers;
const Stream = @import("stream.zig").Stream;
const StreamId = @import("stream_id.zig").StreamId;
const producers = @import("producers.zig");

const Allocator = std.mem.Allocator;
const Crc64 = std.hash.crc.@"CRC-64/REDIS";
const Value = memory.Value;

pub const version_current: u8 = 3;

/// First version with field expiries, consumer groups and idempotent producers.
const version_groups: u8 = 2;

/// First version where the ranks in a HyperLogLog are right.
const version_ranks: u8 = 3;

/// The byte that stands for each type.
pub const TypeByte = enum(u8) {
    string = 0,
    list = 1,
    set = 2,
    hash = 3,
    sorted_set = 4,
    stream = 5,
    hyperloglog = 6,
    json = 0x0F,
    vector_set = 0xF7,
    t_digest = 0xF8,
    top_k = 0xF9,
    count_min_sketch = 0xFA,
    cuckoo = 0xFB,
    bloom = 0xFC,
    timeseries = 0xFD,

    pub fn of(value: *const Value) TypeByte {
        return switch (std.meta.activeTag(value.*)) {
            inline else => |tag| @field(TypeByte, @tagName(tag)),
        };
    }
};

/// Reads the parts of a value or a snapshot. Every read checks that there is that much.
pub const Reader = struct {
    data: []const u8,
    pos: usize,
    version: u8,

    pub fn bytes(self: *Reader, len: usize) ![]const u8 {
        if (len > self.data.len - self.pos) return error.InvalidData;
        defer self.pos += len;
        return self.data[self.pos..][0..len];
    }

    pub fn int(self: *Reader, comptime T: type) !T {
        const size = @divExact(@typeInfo(T).int.bits, 8);
        return std.mem.readInt(T, (try self.bytes(size))[0..size], .little);
    }

    pub fn flag(self: *Reader) !bool {
        return try self.int(u8) == 1;
    }

    /// A slice of the data: whoever keeps it has to copy it.
    pub fn blob(self: *Reader) ![]const u8 {
        return self.bytes(try self.int(u32));
    }

    pub fn expiry(self: *Reader) !?i64 {
        return if (try self.flag()) try self.int(i64) else null;
    }

    /// A number of things. No command would get near the limit, which leaves room to add to it.
    fn count(self: *Reader) !u64 {
        return @min(try self.int(u64), 1 << 62);
    }

    /// When something has happened, in Unix milliseconds, so that times can be subtracted.
    fn time(self: *Reader) !i64 {
        return std.math.clamp(try self.int(i64), 0, 1 << 62);
    }

    /// The same for what may never have happened, which is a negative number.
    fn timeOrNever(self: *Reader) !?i64 {
        const time_ms = try self.int(i64);
        return if (time_ms < 0) null else @min(time_ms, 1 << 62);
    }

    fn streamId(self: *Reader) !StreamId {
        const ms = try self.int(u64);
        return .{ .ms = ms, .seq = try self.int(u64) };
    }
};

pub fn writeBlob(w: ListWriter, data: []const u8) !void {
    try w.writeInt(u32, @intCast(data.len), .little);
    try w.writeAll(data);
}

pub fn writeExpiry(w: ListWriter, expires_at: ?i64) !void {
    try w.writeByte(@intFromBool(expires_at != null));
    if (expires_at) |time_ms| try w.writeInt(i64, time_ms, .little);
}

fn writeStreamId(w: ListWriter, id: StreamId) !void {
    try w.writeInt(u64, id.ms, .little);
    try w.writeInt(u64, id.seq, .little);
}

/// A value on its own, as DUMP gives it to a client: TYPE[1], payload, VERSION[2], CRC64[8]. That
/// is the frame of Redis, whose versions are below 256, so neither takes the other for its own.
const dump_version_base: u16 = 'Z' << 8;
const dump_end_size = 2 + 8;

pub fn dump(gpa: Allocator, value: *const Value, now_ms: i64) ![]u8 {
    var bytes = std.ArrayList(u8).empty;
    errdefer bytes.deinit(gpa);
    const w = ListWriter.init(&bytes, gpa);
    try w.writeByte(@backingInt(TypeByte.of(value)));
    try write(w, value, now_ms, gpa);
    try w.writeInt(u16, dump_version_base | version_current, .little);
    try w.writeInt(u64, Crc64.hash(bytes.items), .little);
    return bytes.toOwnedSlice(gpa);
}

/// Returns null if it is not from `dump` or has changed since.
pub fn openDump(bytes: []const u8) ?struct { type: TypeByte, reader: Reader } {
    if (bytes.len <= dump_end_size) return null;
    const checked = bytes[0 .. bytes.len - 8];
    const checksum = std.mem.readInt(u64, bytes[checked.len..][0..8], .little);
    if (checksum != Crc64.hash(checked)) return null;
    const data = checked[0 .. checked.len - 2];
    const version = std.mem.readInt(u16, checked[data.len..][0..2], .little);
    if (version & 0xFF00 != dump_version_base) return null;
    if (version & 0xFF == 0 or version & 0xFF > version_current) return null;
    const type_byte = std.enums.fromInt(TypeByte, data[0]) orelse return null;
    return .{
        .type = type_byte,
        .reader = .{ .data = data, .pos = 1, .version = @truncate(version) },
    };
}

/// A value of its own with the same in it, fields of a hash that have expired left out.
pub fn copy(gpa: Allocator, value: *const Value, now_ms: i64, options: ReadOptions) !Value {
    var bytes = std.ArrayList(u8).empty;
    defer bytes.deinit(gpa);
    try write(.init(&bytes, gpa), value, now_ms, gpa);
    var reader: Reader = .{ .data = bytes.items, .pos = 0, .version = version_current };
    return (try read(&reader, .of(value), gpa, options)).?;
}

/// Write the payload of a value, which has neither its type nor its expiry in it.
pub fn write(w: ListWriter, value: *const Value, now: i64, allocator: Allocator) !void {
    switch (value.*) {
        .string => |s| try writeBlob(w, s.data),
        .list => |l| {
            try w.writeInt(u32, @intCast(l.data.count()), .little);
            for (0..l.data.count()) |index| try writeBlob(w, l.data.at(index));
        },
        .set => |*s| try writeSet(w, s),
        .hash => |h| {
            try w.writeInt(u32, @intCast(h.data.count(now)), .little);
            var it = h.data.iterator(now);
            while (it.next()) |entry| {
                try writeBlob(w, entry.name);
                try writeBlob(w, entry.field.data);
                try writeExpiry(w, entry.field.expires_at);
            }
        },
        .sorted_set => |z| {
            try w.writeInt(u32, @intCast(z.data.count()), .little);
            for (z.data.entries.items) |scored| {
                try w.writeInt(u64, @bitCast(scored.score), .little);
                try writeBlob(w, scored.member);
            }
        },
        .stream => |*s| {
            try writeStreamEntries(w, &s.data);
            try writeStreamGroups(w, &s.data);
            try writeStreamProducers(w, &s.data.producers);
        },
        .hyperloglog => |*hll| try writeBlob(w, hll.data.registers),
        .json => |j| {
            const text = try j.root.stringify(j.allocator);
            defer j.allocator.free(text);
            try writeBlob(w, text);
        },
        inline else => |*other| {
            const bytes = try other.rdbSerialize(allocator);
            defer allocator.free(bytes);
            try writeBlob(w, bytes);
        },
    }
}

/// Write the members of a set as text, whatever its encoding.
fn writeSet(w: ListWriter, set: *const Value.SetValue) !void {
    try w.writeInt(u32, @intCast(set.data.count()), .little);
    var it = set.data.iterator();
    while (it.next()) |member| try writeBlob(w, member);
}

fn writeStreamEntries(w: ListWriter, stream: *const Stream) !void {
    try w.writeInt(u64, stream.added_count, .little);
    try writeStreamId(w, stream.deleted_id_max);
    // There was a time when a stream might have no last ID
    try w.writeByte(1);
    try writeStreamId(w, stream.last_id);
    try w.writeInt(u32, @intCast(stream.entries.count()), .little);
    var entries = stream.entries.all();
    while (entries.next()) |entry| {
        try writeStreamId(w, entry.id);
        try w.writeInt(u32, entry.item.count(), .little);
        var words = entry.item.iterator();
        while (words.next()) |word| try writeBlob(w, word);
    }
}

fn writeStreamGroups(w: ListWriter, stream: *const Stream) !void {
    try w.writeInt(u32, @intCast(stream.groups.items().len), .little);
    for (stream.groups.items()) |group| {
        try writeBlob(w, group.name);
        try writeStreamId(w, group.last_id);
        try w.writeInt(u64, group.read_count orelse 0, .little);
        try w.writeInt(i64, unused_time, .little);
        try w.writeByte(@intFromBool(group.read_count == null));

        try w.writeInt(u32, @intCast(group.consumers.items().len), .little);
        for (group.consumers.items()) |consumer| {
            try writeBlob(w, consumer.name);
            try w.writeInt(i64, unused_time, .little);
            try w.writeInt(i64, consumer.seen_at_ms, .little);
            try w.writeInt(i64, consumer.active_at_ms orelse -1, .little);
            // Here were the IDs of its entries, which the list below has too
            try w.writeInt(u32, 0, .little);
        }

        try w.writeInt(u32, @intCast(group.pending.count()), .little);
        var pending = group.pending.all();
        while (pending.next()) |entry| {
            try writeStreamId(w, entry.id);
            try writeBlob(w, entry.item.consumer.name);
            try w.writeInt(i64, entry.item.delivered_at_ms, .little);
            try w.writeInt(u64, entry.item.delivery_count, .little);
        }
    }
}

/// When a group or a consumer was made, which nobody can ask for.
const unused_time: i64 = 0;

fn writeStreamProducers(w: ListWriter, known: *const producers.Producers) !void {
    try w.writeInt(u32, known.duration_s, .little);
    try w.writeInt(u32, known.count_max, .little);
    try w.writeInt(u64, known.added_count, .little);
    try w.writeInt(u64, known.duplicates_count, .little);
    try w.writeInt(u32, known.all.count(), .little);
    var it = known.all.iterator();
    while (it.next()) |producer| {
        try writeBlob(w, producer.key_ptr.*);
        try w.writeInt(u32, @intCast(producer.value_ptr.records.len), .little);
        var records = producer.value_ptr.records.iterator();
        while (records.next()) |record| {
            try writeBlob(w, record.message);
            try writeStreamId(w, record.entry_id);
            try w.writeInt(i64, record.added_at_ms, .little);
        }
    }
}

pub const ReadOptions = struct {
    expires_at: ?i64,
    /// Up to so many integers are a set of integers.
    integers_max: usize,
};

/// Read the payload of a value. Returns null if nothing is in it, which older versions kept.
pub fn read(reader: *Reader, type_byte: TypeByte, gpa: Allocator, options: ReadOptions) !?Value {
    const expires_at = options.expires_at;
    var value: Value = switch (type_byte) {
        .string => .{ .string = .{
            .data = try gpa.dupe(u8, try reader.blob()),
            .expires_at = expires_at,
        } },
        .list => .{ .list = .{ .data = try readList(reader, gpa), .expires_at = expires_at } },
        .set => .{ .set = .{
            .data = try readSet(reader, gpa, options.integers_max),
            .expires_at = expires_at,
        } },
        .hash => .{ .hash = .{ .data = try readFields(reader, gpa), .expires_at = expires_at } },
        .sorted_set => .{ .sorted_set = .{
            .data = try readSortedSet(reader, gpa),
            .expires_at = expires_at,
        } },
        .stream => .{ .stream = .{
            .data = try readStream(reader, gpa),
            .expires_at = expires_at,
        } },
        .hyperloglog => .{
            .hyperloglog = .{ .data = try readRegisters(reader, gpa), .expires_at = expires_at },
        },
        .json => .{ .json = .{
            .root = try json_value.JsonNode.parse(gpa, try reader.blob()),
            .expires_at = expires_at,
            .allocator = gpa,
        } },
        inline .count_min_sketch, .t_digest, .vector_set => |tag| blk: {
            const T = @FieldType(Value, @tagName(tag));
            var other = try T.rdbDeserialize(gpa, try reader.blob());
            other.expires_at = expires_at;
            break :blk @unionInit(Value, @tagName(tag), other);
        },
        inline .bloom, .cuckoo, .top_k, .timeseries => |tag| blk: {
            const T = @FieldType(Value, @tagName(tag));
            const other = try T.rdbDeserialize(gpa, try reader.blob(), expires_at);
            break :blk @unionInit(Value, @tagName(tag), other);
        },
    };
    const is_empty = switch (value) {
        .list => |list| list.data.count() == 0,
        .set => |set| set.data.count() == 0,
        .hash => |hash| hash.data.storedCount() == 0,
        .sorted_set => |sorted| sorted.data.count() == 0,
        else => false,
    };
    if (!is_empty) return value;
    value.deinit(gpa);
    return null;
}

fn readList(reader: *Reader, gpa: Allocator) !ListElements {
    var list: ListElements = .empty;
    errdefer list.deinit(gpa);
    for (0..try reader.int(u32)) |_| try list.push(gpa, .tail, try reader.blob());
    return list;
}

fn readSet(reader: *Reader, gpa: Allocator, integers_max: usize) !SetMembers {
    var set: SetMembers = .init(gpa);
    errdefer set.deinit(gpa);
    for (0..try reader.int(u32)) |_| _ = try set.add(gpa, try reader.blob(), integers_max);
    return set;
}

fn readSortedSet(reader: *Reader, gpa: Allocator) !SortedMembers {
    var set: SortedMembers = .empty;
    errdefer set.deinit(gpa);
    for (0..try reader.int(u32)) |_| {
        const score: f64 = @bitCast(try reader.int(u64));
        if (std.math.isNan(score)) return error.InvalidData;
        try set.put(gpa, try reader.blob(), score);
    }
    return set;
}

fn readRegisters(reader: *Reader, gpa: Allocator) !HyperLogLog {
    var set = try HyperLogLog.init(gpa);
    errdefer set.deinit(gpa);
    set.copyFrom(try reader.blob()) catch return error.InvalidData;
    if (reader.version < version_ranks) set.repair();
    return set;
}

fn readFields(reader: *Reader, gpa: Allocator) !HashFields {
    var fields = HashFields.init(gpa);
    errdefer fields.deinit();
    for (0..try reader.int(u32)) |_| {
        const name = try reader.blob();
        const data = try reader.blob();
        const expires_at = if (reader.version < version_groups) null else try reader.expiry();
        // A field that has expired since goes when someone looks for the hash
        _ = try fields.put(name, data, .{ .at_ms = expires_at }, 0);
    }
    return fields;
}

fn readStream(reader: *Reader, gpa: Allocator) !Stream {
    var stream: Stream = .empty;
    errdefer stream.deinit(gpa);
    const added_count = try reader.count();
    const deleted_id_max = try reader.streamId();
    const last_id: StreamId = if (try reader.flag()) try reader.streamId() else .min;
    for (0..try reader.int(u32)) |_| try readStreamEntry(reader, gpa, &stream);
    stream.added_count = added_count;
    stream.deleted_id_max = deleted_id_max;
    if (stream.last_id.isBefore(last_id)) stream.last_id = last_id;
    if (reader.version >= version_groups) {
        for (0..try reader.int(u32)) |_| try readStreamGroup(reader, gpa, &stream);
        try readStreamProducers(reader, gpa, &stream.producers);
    }
    return stream;
}

fn readStreamEntry(reader: *Reader, gpa: Allocator, stream: *Stream) !void {
    const id = try reader.streamId();
    var words: std.ArrayList([]const u8) = .empty;
    defer words.deinit(gpa);
    for (0..try reader.int(u32)) |_| try words.append(gpa, try reader.blob());
    if (words.items.len % 2 != 0) return error.InvalidData;
    // Up to version 0.2.14 XSETID could turn the IDs back, so entries may be out of order
    if (stream.entries.get(id) != null) return error.InvalidData;
    try stream.insert(gpa, id, words.items);
}

fn readStreamGroup(reader: *Reader, gpa: Allocator, stream: *Stream) !void {
    const name = try reader.blob();
    if (stream.groups.get(name) != null) return error.InvalidData;
    const group = try stream.addGroup(gpa, name, try reader.streamId());
    const read_count = try reader.count();
    _ = try reader.time();
    group.read_count = if (try reader.flag()) null else read_count;

    for (0..try reader.int(u32)) |_| {
        const consumer_name = try reader.blob();
        if (group.consumers.get(consumer_name) != null) return error.InvalidData;
        _ = try reader.time();
        const consumer = try group.addConsumer(gpa, consumer_name, try reader.time());
        consumer.active_at_ms = try reader.timeOrNever();
        for (0..try reader.int(u32)) |_| _ = try reader.streamId();
    }
    for (0..try reader.int(u32)) |_| {
        const id = try reader.streamId();
        const consumer = group.consumers.get(try reader.blob()) orelse return error.InvalidData;
        try group.assign(gpa, id, .{
            .consumer = consumer,
            .delivered_at_ms = try reader.time(),
            .delivery_count = try reader.count(),
        });
    }
}

fn readStreamProducers(reader: *Reader, gpa: Allocator, known: *producers.Producers) !void {
    known.duration_s = std.math.clamp(try reader.int(u32), 1, producers.duration_max_s);
    known.count_max = std.math.clamp(try reader.int(u32), 1, producers.count_limit);
    const added_count = try reader.count();
    const duplicates_count = try reader.count();
    for (0..try reader.int(u32)) |_| {
        const name = try reader.blob();
        for (0..try reader.int(u32)) |_| {
            const message = try reader.blob();
            if (known.all.getPtr(name)) |producer| {
                if (producer.entries.contains(message)) return error.InvalidData;
            }
            try known.remember(gpa, name, .{
                .message = message,
                .entry_id = try reader.streamId(),
                .added_at_ms = try reader.time(),
            });
        }
    }
    known.added_count = added_count;
    known.duplicates_count = duplicates_count;
}
