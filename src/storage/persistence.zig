//! Snapshots: every database of a server as one file or one byte string.
//!
//! `SAVE`, `BGSAVE` and `SHUTDOWN SAVE` write them to `dump.rdb`, a primary sends one to each new
//! replica, and the server reads one when it starts. The format is Zoltraak's own, not the one of
//! Redis. Integers are little-endian:
//!
//!   MAGIC[8] = "ZOLTRAAK", VERSION[1]
//!   for each database that has keys:
//!     0xFE, INDEX (see `writeLengthEncoded`)
//!     for each key:
//!       TYPE[1], EXPIRY, KEY, payload of the type
//!   0xFF
//!   CRC32[4] of everything before it
//!
//! An EXPIRY is a flag byte, and if that is 1, Unix milliseconds in 8 bytes. A blob, such as KEY,
//! is its length in 4 bytes and then its bytes.
//!
//! Version 2 added the expiry of each hash field, the consumer groups of a stream and its
//! idempotent producers. Version 1 is still read.
//!
//! Allocation: a snapshot is built and read in memory as a whole.

const std = @import("std");
const memory = @import("memory.zig");
const json_value = @import("json_value.zig");
const ListWriter = @import("../utils/list_writer.zig").ListWriter;

const Allocator = std.mem.Allocator;
const Storage = memory.Storage;
const Value = memory.Value;

/// The file of `SAVE`, in the directory where the server was started.
pub const default_path = "dump.rdb";

const magic = "ZOLTRAAK";
const version_current: u8 = 2;

/// First version with field expiries, consumer groups and idempotent producers.
const version_groups: u8 = 2;

const database_selector: u8 = 0xFE;
const end_marker: u8 = 0xFF;

/// The byte that stands for each type in a snapshot.
const TypeByte = enum(u8) {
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
};

/// Replace the file at `path` with `bytes`: write `<path>.tmp`, then rename it into place, so a
/// reader sees either the old or the new content. The bytes are on the disk before the rename.
pub fn replaceFile(io: std.Io, path: []const u8, bytes: []const u8) !void {
    var tmp_buf: [512]u8 = undefined;
    const tmp_path = try std.fmt.bufPrint(&tmp_buf, "{s}.tmp", .{path});
    const cwd = std.Io.Dir.cwd();
    {
        const file = try cwd.createFile(io, tmp_path, .{});
        defer file.close(io);
        try file.writeStreamingAll(io, bytes);
        try file.sync(io);
    }
    try cwd.rename(tmp_path, cwd, path, io);
}

pub const Persistence = struct {
    /// Write a snapshot of `databases` to the file at `path`, which is replaced as a whole.
    pub fn save(databases: []Storage, path: []const u8, allocator: Allocator) !void {
        const bytes = try saveToBytes(databases, allocator);
        defer allocator.free(bytes);
        try replaceFile(databases[0].io, path, bytes);
        for (databases) |*storage| storage.updateLastSaveTime();
    }

    /// Load the snapshot in the file at `path` into `databases` and return the number of keys.
    /// Returns 0 if there is no such file.
    pub fn load(databases: []Storage, path: []const u8, allocator: Allocator) !usize {
        const cwd = std.Io.Dir.cwd();
        const io = databases[0].io;
        const data = cwd.readFileAlloc(io, path, allocator, .unlimited) catch |err| switch (err) {
            error.FileNotFound => return 0,
            else => return err,
        };
        defer allocator.free(data);
        return loadFromBytes(databases, data, allocator);
    }

    /// Build a snapshot of `databases`. The caller owns the bytes.
    pub fn saveToBytes(databases: []Storage, allocator: Allocator) ![]u8 {
        var buf = std.ArrayList(u8).empty;
        errdefer buf.deinit(allocator);
        const w = ListWriter.init(&buf, allocator);

        try w.writeAll(magic);
        try w.writeByte(version_current);
        const now = databases[0].nowMs();
        for (databases, 0..) |*storage, index| {
            try writeDatabase(w, storage, @intCast(index), now, allocator);
        }
        try w.writeByte(end_marker);
        try w.writeInt(u32, std.hash.Crc32.hash(buf.items), .little);
        return buf.toOwnedSlice(allocator);
    }

    /// Load a snapshot into `databases` and return the number of keys. Keys that have expired are
    /// left out. The value of a key that is there already is replaced.
    pub fn loadFromBytes(databases: []Storage, data: []const u8, allocator: Allocator) !usize {
        if (data.len < magic.len + 1 + 4) return error.InvalidRdbFile;
        const payload = data[0 .. data.len - 4];
        const checksum = std.mem.readInt(u32, data[payload.len..][0..4], .little);
        if (checksum != std.hash.Crc32.hash(payload)) return error.RdbChecksumMismatch;
        if (!std.mem.startsWith(u8, payload, magic)) return error.InvalidRdbFile;

        const version = payload[magic.len];
        if (version == 0 or version > version_current) return error.UnsupportedRdbVersion;
        var reader = Reader{ .data = payload, .pos = magic.len + 1, .version = version };

        const now = databases[0].nowMs();
        var keys_loaded: usize = 0;
        var storage = &databases[0];
        while (reader.pos < payload.len) {
            const byte = try reader.int(u8);
            if (byte == end_marker) break;
            if (byte == database_selector) {
                const index = try readLengthEncoded(&reader);
                if (index >= databases.len) return error.InvalidDatabaseIndex;
                storage = &databases[index];
                continue;
            }
            const type_byte = std.enums.fromInt(TypeByte, byte) orelse
                return error.InvalidRdbFile;
            const expires_at = try reader.expiry();
            const key = try reader.blob();
            _ = storage.del(&.{key});
            try readValue(&reader, type_byte, storage, key, expires_at, allocator);
            if (expires_at != null and expires_at.? <= now) {
                _ = storage.del(&.{key});
            } else keys_loaded += 1;
        }
        return keys_loaded;
    }
};

/// Reads the parts of a snapshot. Every read checks that the snapshot holds that much.
const Reader = struct {
    data: []const u8,
    pos: usize,
    version: u8,

    fn bytes(self: *Reader, len: usize) ![]const u8 {
        if (len > self.data.len - self.pos) return error.InvalidRdbFile;
        defer self.pos += len;
        return self.data[self.pos..][0..len];
    }

    fn int(self: *Reader, comptime T: type) !T {
        const size = @divExact(@typeInfo(T).int.bits, 8);
        return std.mem.readInt(T, (try self.bytes(size))[0..size], .little);
    }

    fn flag(self: *Reader) !bool {
        return try self.int(u8) == 1;
    }

    /// A slice of the snapshot: whoever keeps it has to copy it.
    fn blob(self: *Reader) ![]const u8 {
        return self.bytes(try self.int(u32));
    }

    fn expiry(self: *Reader) !?i64 {
        return if (try self.flag()) try self.int(i64) else null;
    }

    fn streamId(self: *Reader) !Value.StreamId {
        const ms = try self.int(i64);
        return .{ .ms = ms, .seq = try self.int(u64) };
    }
};

fn writeBlob(w: ListWriter, data: []const u8) !void {
    try w.writeInt(u32, @intCast(data.len), .little);
    try w.writeAll(data);
}

fn writeExpiry(w: ListWriter, expires_at: ?i64) !void {
    try w.writeByte(@intFromBool(expires_at != null));
    if (expires_at) |time_ms| try w.writeInt(i64, time_ms, .little);
}

fn writeStreamId(w: ListWriter, id: Value.StreamId) !void {
    try w.writeInt(i64, id.ms, .little);
    try w.writeInt(u64, id.seq, .little);
}

/// Write a length the way Redis does, in 6, 14 or 32 bits.
fn writeLengthEncoded(w: ListWriter, value: u32) !void {
    if (value < 1 << 6) {
        try w.writeByte(@intCast(value));
    } else if (value < 1 << 14) {
        try w.writeInt(u16, @intCast(0x4000 | value), .big);
    } else {
        try w.writeByte(0x80);
        try w.writeInt(u32, value, .little);
    }
}

fn readLengthEncoded(reader: *Reader) !u32 {
    const first = try reader.int(u8);
    return switch (first >> 6) {
        0 => first,
        1 => @as(u32, first & 0x3F) << 8 | try reader.int(u8),
        2 => try reader.int(u32),
        else => error.InvalidRdbFile,
    };
}

/// Write the keys of one database that have not expired, and nothing if there are none.
fn writeDatabase(
    w: ListWriter,
    storage: *Storage,
    index: u32,
    now: i64,
    allocator: Allocator,
) !void {
    storage.mutex.lockUncancelable(storage.io);
    defer storage.mutex.unlock(storage.io);

    var selected = false;
    var it = storage.data.iterator();
    while (it.next()) |entry| {
        const value = entry.value_ptr;
        if (value.isExpired(now)) continue;
        if (!selected) {
            try w.writeByte(database_selector);
            try writeLengthEncoded(w, index);
            selected = true;
        }
        const type_byte: TypeByte = switch (std.meta.activeTag(value.*)) {
            inline else => |tag| @field(TypeByte, @tagName(tag)),
        };
        try w.writeByte(@backingInt(type_byte));
        try writeExpiry(w, value.getExpiration());
        try writeBlob(w, entry.key_ptr.*);
        try writeValue(w, value, allocator);
    }
}

fn writeValue(w: ListWriter, value: *const Value, allocator: Allocator) !void {
    switch (value.*) {
        .string => |s| try writeBlob(w, s.data),
        .list => |l| {
            try w.writeInt(u32, @intCast(l.data.items.len), .little);
            for (l.data.items) |element| try writeBlob(w, element);
        },
        .set => |*s| try writeSet(w, s),
        .hash => |h| {
            try w.writeInt(u32, @intCast(h.data.count()), .little);
            var it = h.data.iterator();
            while (it.next()) |field| {
                try writeBlob(w, field.key_ptr.*);
                try writeBlob(w, field.value_ptr.data);
                try writeExpiry(w, field.value_ptr.expires_at);
            }
        },
        .sorted_set => |z| {
            try w.writeInt(u32, @intCast(z.sorted_list.items.len), .little);
            for (z.sorted_list.items) |scored| {
                try w.writeInt(u64, @bitCast(scored.score), .little);
                try writeBlob(w, scored.member);
            }
        },
        .stream => |*s| {
            try writeStreamEntries(w, s);
            try writeStreamGroups(w, s);
            try writeStreamProducers(w, s);
        },
        .hyperloglog => |*hll| try writeBlob(w, &hll.registers),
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
    try w.writeInt(u32, @intCast(set.count()), .little);
    switch (set.encoding) {
        .intset => for (0..set.data.intset.length) |i| {
            var buf: [20]u8 = undefined;
            const number = try set.data.intset.getAt(i);
            try writeBlob(w, try std.fmt.bufPrint(&buf, "{d}", .{number}));
        },
        .hashmap => {
            var it = set.data.hashmap.keyIterator();
            while (it.next()) |member| try writeBlob(w, member.*);
        },
    }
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

/// Read the payload of one value and store it in `storage` under `key`.
fn readValue(
    reader: *Reader,
    type_byte: TypeByte,
    storage: *Storage,
    key: []const u8,
    expires_at: ?i64,
    allocator: Allocator,
) !void {
    const gpa = storage.allocator;
    const value: Value = switch (type_byte) {
        .string => return storage.set(key, try reader.blob(), expires_at),
        .list => {
            const elements = try allocator.alloc([]const u8, try reader.int(u32));
            defer allocator.free(elements);
            for (elements) |*element| element.* = try reader.blob();
            _ = try storage.rpush(key, elements, expires_at);
            return;
        },
        .set => {
            for (0..try reader.int(u32)) |_| {
                _ = try storage.sadd(key, &.{try reader.blob()}, expires_at);
            }
            return;
        },
        .hash => return readHash(reader, storage, key, expires_at),
        .sorted_set => {
            for (0..try reader.int(u32)) |_| {
                const score: f64 = @bitCast(try reader.int(u64));
                _ = try storage.zadd(key, &.{score}, &.{try reader.blob()}, 0, expires_at);
            }
            return;
        },
        .stream => .{ .stream = try readStream(reader, gpa, expires_at) },
        .hyperloglog => blk: {
            const registers = try reader.blob();
            var hll = Value.HyperLogLogValue.init();
            if (registers.len != hll.registers.len) return error.InvalidRdbFile;
            @memcpy(&hll.registers, registers);
            hll.expires_at = expires_at;
            break :blk .{ .hyperloglog = hll };
        },
        .json => .{ .json = .{
            .root = try json_value.JsonNode.parse(gpa, try reader.blob()),
            .expires_at = expires_at,
            .allocator = gpa,
        } },
        inline .count_min_sketch, .t_digest, .vector_set => |tag| blk: {
            const T = @FieldType(Value, @tagName(tag));
            const other = try T.rdbDeserialize(gpa, try reader.blob());
            break :blk @unionInit(Value, @tagName(tag), other);
        },
        inline .bloom, .cuckoo, .top_k, .timeseries => |tag| blk: {
            const T = @FieldType(Value, @tagName(tag));
            const other = try T.rdbDeserialize(gpa, try reader.blob(), expires_at);
            break :blk @unionInit(Value, @tagName(tag), other);
        },
    };
    try putValue(storage, key, value);
}

/// Store `value`, which was allocated with the allocator of `storage`, under `key`.
fn putValue(storage: *Storage, key: []const u8, value: Value) !void {
    const gpa = storage.allocator;
    var value_owned = value;
    errdefer value_owned.deinit(gpa);
    storage.mutex.lockUncancelable(storage.io);
    defer storage.mutex.unlock(storage.io);
    const key_owned = try gpa.dupe(u8, key);
    errdefer gpa.free(key_owned);
    try storage.data.putNoClobber(key_owned, value_owned);
}

fn readHash(reader: *Reader, storage: *Storage, key: []const u8, expires_at: ?i64) !void {
    for (0..try reader.int(u32)) |_| {
        const field = try reader.blob();
        // The key itself expires only after this, so that it is there until all is read
        _ = try storage.hset(key, &.{field}, &.{try reader.blob()}, null);
        if (reader.version < version_groups) continue;
        const field_expires_at = try reader.expiry() orelse continue;

        storage.mutex.lockUncancelable(storage.io);
        defer storage.mutex.unlock(storage.io);
        const hash = &storage.data.getPtr(key).?.hash;
        hash.data.getPtr(field).?.expires_at = field_expires_at;
    }
    storage.mutex.lockUncancelable(storage.io);
    defer storage.mutex.unlock(storage.io);
    if (storage.data.getPtr(key)) |value| value.hash.expires_at = expires_at;
}

fn readStream(reader: *Reader, gpa: Allocator, expires_at: ?i64) !Value.StreamValue {
    var stream = Value.StreamValue{
        .entries = .empty,
        .last_id = null,
        .expires_at = expires_at,
        .consumer_groups = .init(gpa),
        .entries_added = try reader.int(u64),
        .max_deleted_entry_id = try reader.streamId(),
    };
    errdefer stream.deinit(gpa);

    if (try reader.flag()) stream.last_id = try reader.streamId();
    for (0..try reader.int(u32)) |_| {
        const entry = try stream.entries.addOne(gpa);
        entry.* = .{ .id = undefined, .fields = .empty };
        entry.id = try reader.streamId();
        for (0..try reader.int(u32)) |_| try appendCopy(&entry.fields, gpa, try reader.blob());
    }
    if (reader.version >= version_groups) {
        for (0..try reader.int(u32)) |_| try readStreamGroup(reader, gpa, &stream);
        try readStreamProducers(reader, gpa, &stream);
    }
    return stream;
}

fn appendCopy(list: *std.ArrayList([]const u8), gpa: Allocator, bytes: []const u8) !void {
    const copy = try gpa.dupe(u8, bytes);
    errdefer gpa.free(copy);
    try list.append(gpa, copy);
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
    group.entries_read = try reader.int(u64);
    group.creation_time = try reader.int(i64);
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
        consumer.creation_time = try reader.int(i64);
        consumer.last_attempted_time = try reader.int(i64);
        consumer.last_successful_time = try reader.int(i64);
        for (0..try reader.int(u32)) |_| {
            try consumer.pending.append(gpa, try reader.streamId());
        }
        // The map's key is the name in its value
        try group.consumers.putNoClobber(consumer.name, consumer);
    }
    for (0..try reader.int(u32)) |_| {
        const id = try reader.streamId();
        try group.pending.ensureUnusedCapacity(gpa, 1);
        const consumer = try gpa.dupe(u8, try reader.blob());
        const pending = group.pending.addOneAssumeCapacity();
        pending.* = .{ .id = id, .consumer = consumer, .delivery_time = 0, .delivery_count = 0 };
        pending.delivery_time = try reader.int(i64);
        pending.delivery_count = try reader.int(u64);
    }
    try stream.consumer_groups.putNoClobber(group.name, group);
}

fn readStreamProducers(reader: *Reader, gpa: Allocator, stream: *Value.StreamValue) !void {
    stream.idmp_duration_sec = try reader.int(u32);
    stream.idmp_maxsize = try reader.int(u32);
    stream.idmp_iids_added = try reader.int(u64);
    stream.idmp_iids_duplicates = try reader.int(u64);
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
            const added_at = try reader.int(i64);
            const iid = try gpa.dupe(u8, iid_read);
            producer.iids.putAssumeCapacityNoClobber(
                iid,
                .{ .entry_id = entry_id, .added_at = added_at },
            );
            producer.order.appendAssumeCapacity(iid);
        }
        try stream.idmp_producers.putNoClobber(gpa, name, producer);
    }
}
