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

    fn streamId(self: *Reader) !Value.StreamId {
        const ms = try self.int(i64);
        if (ms < 0) return error.InvalidData;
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

fn writeStreamId(w: ListWriter, id: Value.StreamId) !void {
    try w.writeInt(i64, id.ms, .little);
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
            try writeStreamEntries(w, s);
            try writeStreamGroups(w, s);
            try writeStreamProducers(w, s);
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

fn writeStreamEntries(w: ListWriter, stream: *const Value.StreamValue) !void {
    try w.writeInt(u64, stream.entries_added, .little);
    try writeStreamId(w, stream.max_deleted_entry_id);
    try w.writeByte(@intFromBool(stream.last_id != null));
    if (stream.last_id) |id| try writeStreamId(w, id);
    try w.writeInt(u32, @intCast(stream.entries.items.len), .little);
    for (stream.entries.items) |entry| {
        try writeStreamId(w, entry.id);
        try w.writeInt(u32, @intCast(entry.fields.items.len), .little);
        for (entry.fields.items) |field| try writeBlob(w, field);
    }
}

fn writeStreamGroups(w: ListWriter, stream: *const Value.StreamValue) !void {
    try w.writeInt(u32, stream.consumer_groups.count(), .little);
    var groups = stream.consumer_groups.valueIterator();
    while (groups.next()) |group| {
        try writeBlob(w, group.name);
        try writeStreamId(w, group.last_delivered_id);
        try w.writeInt(u64, group.entries_read, .little);
        try w.writeInt(i64, group.creation_time, .little);
        try w.writeByte(@intFromBool(group.arbitrary_start));

        try w.writeInt(u32, group.consumers.count(), .little);
        var consumers = group.consumers.valueIterator();
        while (consumers.next()) |consumer| {
            try writeBlob(w, consumer.name);
            try w.writeInt(i64, consumer.creation_time, .little);
            try w.writeInt(i64, consumer.last_attempted_time, .little);
            try w.writeInt(i64, consumer.last_successful_time, .little);
            try w.writeInt(u32, @intCast(consumer.pending.items.len), .little);
            for (consumer.pending.items) |id| try writeStreamId(w, id);
        }

        try w.writeInt(u32, @intCast(group.pending.items.len), .little);
        for (group.pending.items) |pending| {
            try writeStreamId(w, pending.id);
            try writeBlob(w, pending.consumer);
            try w.writeInt(i64, pending.delivery_time, .little);
            try w.writeInt(u64, pending.delivery_count, .little);
        }
    }
}

fn writeStreamProducers(w: ListWriter, stream: *const Value.StreamValue) !void {
    try w.writeInt(u32, stream.idmp_duration_sec, .little);
    try w.writeInt(u32, stream.idmp_maxsize, .little);
    try w.writeInt(u64, stream.idmp_iids_added, .little);
    try w.writeInt(u64, stream.idmp_iids_duplicates, .little);
    try w.writeInt(u32, stream.idmp_producers.count(), .little);
    var producers = stream.idmp_producers.iterator();
    while (producers.next()) |producer| {
        try writeBlob(w, producer.key_ptr.*);
        const order = producer.value_ptr.order.items;
        try w.writeInt(u32, @intCast(order.len), .little);
        for (order) |iid| {
            const record = producer.value_ptr.iids.get(iid).?;
            try writeBlob(w, iid);
            try writeStreamId(w, record.entry_id);
            try w.writeInt(i64, record.added_at, .little);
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
        .stream => .{ .stream = try readStream(reader, gpa, expires_at) },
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

fn readStream(reader: *Reader, gpa: Allocator, expires_at: ?i64) !Value.StreamValue {
    var stream = Value.StreamValue{
        .entries = .empty,
        .last_id = null,
        .expires_at = expires_at,
        .consumer_groups = .init(gpa),
        .entries_added = try reader.count(),
        .max_deleted_entry_id = try reader.streamId(),
    };
    errdefer stream.deinit(gpa);

    if (try reader.flag()) stream.last_id = try reader.streamId();
    for (0..try reader.int(u32)) |_| {
        const entry = try stream.entries.addOne(gpa);
        entry.* = .{ .id = undefined, .fields = .empty };
        entry.id = try reader.streamId();
        for (0..try reader.int(u32)) |_| try appendCopy(&entry.fields, gpa, try reader.blob());
        if (entry.fields.items.len % 2 != 0) return error.InvalidData;
    }
    if (stream.entries.items.len > 0) {
        // Up to version 0.2.14 XSETID could turn the IDs back
        std.mem.sort(Value.StreamEntry, stream.entries.items, {}, isEarlier);
        const last = stream.entries.getLast().id;
        const last_id = stream.last_id orelse last;
        stream.last_id = if (last_id.lessThan(last)) last else last_id;
    }
    if (reader.version >= version_groups) {
        for (0..try reader.int(u32)) |_| try readStreamGroup(reader, gpa, &stream);
        try readStreamProducers(reader, gpa, &stream);
    }
    return stream;
}

fn isEarlier(_: void, a: Value.StreamEntry, b: Value.StreamEntry) bool {
    return a.id.lessThan(b.id);
}

fn appendCopy(list: *std.ArrayList([]const u8), gpa: Allocator, bytes: []const u8) !void {
    const owned = try gpa.dupe(u8, bytes);
    errdefer gpa.free(owned);
    try list.append(gpa, owned);
}

fn readStreamGroup(reader: *Reader, gpa: Allocator, stream: *Value.StreamValue) !void {
    var group = Value.ConsumerGroup{
        .name = try gpa.dupe(u8, try reader.blob()),
        .last_delivered_id = undefined,
        .consumers = .init(gpa),
        .pending = .empty,
        .entries_read = undefined,
        .creation_time = undefined,
        .arbitrary_start = undefined,
    };
    errdefer group.deinit(gpa);
    group.last_delivered_id = try reader.streamId();
    group.entries_read = try reader.count();
    group.creation_time = try reader.time();
    group.arbitrary_start = try reader.flag();

    for (0..try reader.int(u32)) |_| {
        var consumer = Value.Consumer{
            .name = try gpa.dupe(u8, try reader.blob()),
            .pending = .empty,
            .last_attempted_time = undefined,
            .last_successful_time = undefined,
            .creation_time = undefined,
        };
        errdefer consumer.deinit(gpa);
        consumer.creation_time = try reader.time();
        consumer.last_attempted_time = try reader.time();
        consumer.last_successful_time = try reader.time();
        for (0..try reader.int(u32)) |_| {
            try consumer.pending.append(gpa, try reader.streamId());
        }
        if (group.consumers.contains(consumer.name)) return error.InvalidData;
        // The map's key is the name in its value
        try group.consumers.putNoClobber(consumer.name, consumer);
    }
    for (0..try reader.int(u32)) |_| {
        const id = try reader.streamId();
        try group.pending.ensureUnusedCapacity(gpa, 1);
        const consumer = try gpa.dupe(u8, try reader.blob());
        const pending = group.pending.addOneAssumeCapacity();
        pending.* = .{ .id = id, .consumer = consumer, .delivery_time = 0, .delivery_count = 0 };
        if (!group.consumers.contains(consumer)) return error.InvalidData;
        pending.delivery_time = try reader.time();
        pending.delivery_count = try reader.count();
    }
    if (stream.consumer_groups.contains(group.name)) return error.InvalidData;
    try stream.consumer_groups.putNoClobber(group.name, group);
}

fn readStreamProducers(reader: *Reader, gpa: Allocator, stream: *Value.StreamValue) !void {
    stream.idmp_duration_sec = try reader.int(u32);
    stream.idmp_maxsize = try reader.int(u32);
    stream.idmp_iids_added = try reader.count();
    stream.idmp_iids_duplicates = try reader.count();
    for (0..try reader.int(u32)) |_| {
        const name = try gpa.dupe(u8, try reader.blob());
        var producer: Value.ProducerIdmp = .{};
        errdefer {
            gpa.free(name);
            producer.deinit(gpa);
        }
        for (0..try reader.int(u32)) |_| {
            try producer.iids.ensureUnusedCapacity(gpa, 1);
            try producer.order.ensureUnusedCapacity(gpa, 1);
            const iid_read = try reader.blob();
            const entry_id = try reader.streamId();
            const added_at = try reader.time();
            if (producer.iids.contains(iid_read)) return error.InvalidData;
            const iid = try gpa.dupe(u8, iid_read);
            producer.iids.putAssumeCapacityNoClobber(
                iid,
                .{ .entry_id = entry_id, .added_at = added_at },
            );
            producer.order.appendAssumeCapacity(iid);
        }
        if (stream.idmp_producers.contains(name)) return error.InvalidData;
        try stream.idmp_producers.putNoClobber(gpa, name, producer);
    }
}
