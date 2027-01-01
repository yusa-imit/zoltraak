//! Values in the format of Redis (RDB), which DUMP and `dump.rdb` have there. It is written as
//! version 10, that of Redis 7.0, or 12 (7.4) for a hash with fields that expire. What Redis writes
//! is read from version 2.6 on, but for the values of modules and the types that are new in 8.8.
//!
//! A number is its length in 1, 2, 5 or 9 bytes, the highest first. A string is its length and its
//! bytes, but Redis may write a short integer, or a string that LZF has made smaller. Small
//! collections come as one string with all of it (`redis_packs.zig`).
//!
//! What it reads may come from anyone. It takes nothing that the commands could not make.
//!
//! Allocation: `read` makes the value with one allocator, and needs an arena for what it unpacks.

const std = @import("std");
const memory = @import("memory.zig");
const redis_packs = @import("redis_packs.zig");
const redis_registers = @import("redis_registers.zig");
const redis_streams = @import("redis_streams.zig");
const Entry = @import("sorted_members.zig").Entry;
const HashFields = @import("hash_fields.zig").HashFields;
const Item = redis_packs.Item;
const Items = redis_packs.Items;
const ListElements = @import("list_elements.zig").ListElements;
const ListWriter = @import("../utils/list_writer.zig").ListWriter;
const ReadOptions = @import("value_codec.zig").ReadOptions;
const SetMembers = @import("set_members.zig").SetMembers;
const SortedMembers = @import("sorted_members.zig").SortedMembers;

const Allocator = std.mem.Allocator;
const Value = memory.Value;

/// The byte that stands for each type and form.
pub const Type = enum(u8) {
    string = 0,
    list = 1,
    set = 2,
    /// The scores are texts.
    zset = 3,
    hash = 4,
    zset_2 = 5,
    list_ziplist = 10,
    set_intset = 11,
    zset_ziplist = 12,
    hash_ziplist = 13,
    list_ziplists = 14,
    stream = 15,
    hash_listpack = 16,
    zset_listpack = 17,
    list_listpacks = 18,
    stream_2 = 19,
    set_listpack = 20,
    stream_3 = 21,
    /// Its fields may expire.
    hash_expiring = 24,
    hash_listpack_expiring = 25,
    stream_4 = 26,
    stream_5 = 27,

    /// How `write` writes a value. Null if Redis has no such type.
    pub fn of(value: *const Value, now_ms: i64) ?Type {
        return switch (value.*) {
            .string, .hyperloglog => .string,
            .list => .list,
            .set => .set,
            .sorted_set => .zset_2,
            .hash => |*hash| if (firstExpiry(&hash.data, now_ms) == null) .hash else .hash_expiring,
            .stream => .stream_2,
            else => null,
        };
    }

    /// The first version that has it.
    pub fn version(self: Type) u8 {
        return switch (self) {
            .hash_expiring, .hash_listpack_expiring => 12,
            else => 10,
        };
    }
};

fn firstExpiry(fields: *const HashFields, now_ms: i64) ?i64 {
    if (fields.expiresFrom() == null) return null;
    var first: ?i64 = null;
    var it = fields.iterator(now_ms);
    while (it.next()) |entry| {
        const expires_at = entry.field.expires_at orelse continue;
        first = @min(first orelse expires_at, expires_at);
    }
    return first;
}

/// Whether all of a value is in what `write` makes of it. Redis has no producers of a stream, and
/// says of a HyperLogLog only that it has its own hash.
pub fn isWhole(value: *const Value) bool {
    return switch (value.*) {
        .string => |string| !redis_registers.isOne(string.data),
        .list, .set, .sorted_set, .hash => true,
        .stream => |*stream| !stream.data.producers.isUsed(),
        .hyperloglog => |hll| hll.data.hash == .redis,
        else => false,
    };
}

pub fn writeLen(w: ListWriter, len: u64) Allocator.Error!void {
    if (len < 1 << 6) {
        try w.writeByte(@intCast(len));
    } else if (len < 1 << 14) {
        try w.writeInt(u16, @intCast(0x4000 | len), .big);
    } else if (len <= std.math.maxInt(u32)) {
        try w.writeByte(0x80);
        try w.writeInt(u32, @intCast(len), .big);
    } else {
        try w.writeByte(0x81);
        try w.writeInt(u64, len, .big);
    }
}

pub fn writeString(w: ListWriter, bytes: []const u8) Allocator.Error!void {
    try writeLen(w, bytes.len);
    try w.writeAll(bytes);
}

/// Write a value, whose type `Type.of` has told. Fields that have expired are left out.
pub fn write(w: ListWriter, value: *const Value, now_ms: i64, scratch: Allocator) !void {
    switch (value.*) {
        .string => |string| try writeString(w, string.data),
        .hyperloglog => |hll| {
            var bytes: std.ArrayList(u8) = .empty;
            defer bytes.deinit(scratch);
            try redis_registers.write(.init(&bytes, scratch), hll.data);
            try writeString(w, bytes.items);
        },
        .list => |list| {
            try writeLen(w, list.data.count());
            var it = list.data.iterator(.head, 0);
            while (it.next()) |element| try writeString(w, element);
        },
        .set => |*set| {
            try writeLen(w, set.data.count());
            var it = set.data.iterator();
            while (it.next()) |member| try writeString(w, member);
        },
        .sorted_set => |*set| {
            // Redis is fastest when the highest comes first
            const len = set.data.count();
            try writeLen(w, len);
            var it = set.data.reverseIterator(.{ .start = 0, .end = len });
            while (it.next()) |entry| {
                try writeString(w, entry.member);
                try w.writeInt(u64, @bitCast(entry.score), .little);
            }
        },
        .hash => |*hash| try writeFields(w, &hash.data, now_ms),
        .stream => |*stream| try redis_streams.write(w, stream.data, scratch),
        .json => {
            unreachable; // `Type.of` is null
        },
    }
}

fn writeFields(w: ListWriter, fields: *const HashFields, now_ms: i64) !void {
    const first = firstExpiry(fields, now_ms);
    if (first) |time_ms| try w.writeInt(i64, time_ms, .little);
    try writeLen(w, fields.count(now_ms));
    var it = fields.iterator(now_ms);
    while (it.next()) |entry| {
        if (first) |time_ms| {
            // 0 is for a field that does not expire
            const expires_at = entry.field.expires_at orelse time_ms - 1;
            try writeLen(w, @intCast(expires_at - time_ms + 1));
        }
        try writeString(w, entry.name);
        try writeString(w, entry.field.data);
    }
}

/// Reads the parts of a value or a file. Every read checks that there is that much.
pub const Source = struct {
    data: []const u8,
    pos: usize = 0,
    /// Has the strings that are not in `data` as they are.
    arena: Allocator,

    pub fn bytes(self: *Source, size: usize) error{InvalidData}![]const u8 {
        if (size > self.data.len - self.pos) return error.InvalidData;
        defer self.pos += size;
        return self.data[self.pos..][0..size];
    }

    pub fn int(self: *Source, comptime T: type, endian: std.builtin.Endian) !T {
        const size = @divExact(@bitSizeOf(T), 8);
        return std.mem.readInt(T, (try self.bytes(size))[0..size], endian);
    }

    /// When something is or was, in Unix milliseconds, so that times can be subtracted.
    pub fn time(self: *Source) !i64 {
        return std.math.clamp(try self.int(i64, .little), 0, 1 << 62);
    }

    pub fn len(self: *Source) !u64 {
        return switch (try self.lenOrForm()) {
            .len => |value| value,
            .form => error.InvalidData,
        };
    }

    /// How many things follow, each of which has at least one byte.
    pub fn count(self: *Source) !usize {
        const value = try self.len();
        if (value > self.data.len - self.pos) return error.InvalidData;
        return @intCast(value);
    }

    fn lenOrForm(self: *Source) !union(enum) { len: u64, form: u6 } {
        const first = try self.int(u8, .little);
        const low: u6 = @truncate(first);
        return switch (first >> 6) {
            0 => .{ .len = low },
            1 => .{ .len = @as(u64, low) << 8 | try self.int(u8, .little) },
            2 => switch (low) {
                0 => .{ .len = try self.int(u32, .big) },
                1 => .{ .len = try self.int(u64, .big) },
                else => error.InvalidData,
            },
            else => .{ .form = low },
        };
    }

    /// Whoever keeps it has to copy it.
    pub fn string(self: *Source) ![]const u8 {
        const form = switch (try self.lenOrForm()) {
            .len => |value| {
                const size = std.math.cast(usize, value) orelse return error.InvalidData;
                return self.bytes(size);
            },
            .form => |form| form,
        };
        const number: i64 = switch (form) {
            0 => try self.int(i8, .little),
            1 => try self.int(i16, .little),
            2 => try self.int(i32, .little),
            3 => {
                const packed_len = std.math.cast(usize, try self.len()) orelse
                    return error.InvalidData;
                const size = std.math.cast(usize, try self.len()) orelse return error.InvalidData;
                return redis_packs.unpackLzf(self.arena, try self.bytes(packed_len), size);
            },
            else => return error.InvalidData,
        };
        return std.fmt.allocPrint(self.arena, "{d}", .{number});
    }

    pub fn items(self: *Source, form: Items.Form) !Items {
        return .init(try self.string(), form);
    }
};

/// Read a value of a type. `source` may have more after it. A collection without anything in it is
/// `error.EmptyValue`, as there is no such key.
pub fn read(source: *Source, value_type: Type, gpa: Allocator, options: ReadOptions) !Value {
    const expires_at = options.expires_at;
    var value: Value = switch (value_type) {
        .string => try readString(source, gpa, expires_at),
        .list, .list_ziplist, .list_ziplists, .list_listpacks => .{
            .list = .{
                .data = try readList(source, value_type, gpa),
                .expires_at = expires_at,
            },
        },
        .set, .set_intset, .set_listpack => .{ .set = .{
            .data = try readSet(source, value_type, gpa, options.integers_max),
            .expires_at = expires_at,
        } },
        .zset, .zset_2, .zset_ziplist, .zset_listpack => .{
            .sorted_set = .{
                .data = try readSortedSet(source, value_type, gpa),
                .expires_at = expires_at,
            },
        },
        .hash,
        .hash_ziplist,
        .hash_listpack,
        .hash_expiring,
        .hash_listpack_expiring,
        => .{ .hash = .{
            .data = try readFields(source, value_type, gpa),
            .expires_at = expires_at,
        } },
        .stream, .stream_2, .stream_3, .stream_4, .stream_5 => .{
            .stream = try .init(gpa, try redis_streams.read(source, value_type, gpa), expires_at),
        },
    };
    const is_empty = switch (value) {
        .list => |list| list.data.count() == 0,
        .set => |*set| set.data.count() == 0,
        .hash => |*hash| hash.data.storedCount() == 0,
        .sorted_set => |*set| set.data.count() == 0,
        else => false,
    };
    if (!is_empty) return value;
    value.deinit(gpa);
    return error.EmptyValue;
}

fn readString(source: *Source, gpa: Allocator, expires_at: ?i64) !Value {
    const bytes = try source.string();
    if (try redis_registers.read(gpa, bytes)) |set| {
        return .{ .hyperloglog = .{ .data = set, .expires_at = expires_at } };
    }
    return .{ .string = .{ .data = try gpa.dupe(u8, bytes), .expires_at = expires_at } };
}

fn readList(source: *Source, value_type: Type, gpa: Allocator) !ListElements {
    var list: ListElements = .empty;
    errdefer list.deinit(gpa);
    switch (value_type) {
        .list => for (0..try source.count()) |_| {
            try list.push(gpa, .tail, try source.string());
        },
        .list_ziplist => try pushItems(&list, gpa, try source.items(.ziplist)),
        .list_ziplists => for (0..try source.count()) |_| {
            try pushItems(&list, gpa, try source.items(.ziplist));
        },
        .list_listpacks => for (0..try source.count()) |_| switch (try source.len()) {
            // A long element is on its own
            1 => try list.push(gpa, .tail, try source.string()),
            2 => try pushItems(&list, gpa, try source.items(.listpack)),
            else => return error.InvalidData,
        },
        else => return error.InvalidData, // `read` asks for none of them
    }
    return list;
}

fn pushItems(list: *ListElements, gpa: Allocator, packed_items: Items) !void {
    var items = packed_items;
    var digits: Item.Digits = undefined;
    while (try items.next()) |item| try list.push(gpa, .tail, item.asText(&digits));
}

fn readSet(
    source: *Source,
    value_type: Type,
    gpa: Allocator,
    integers_max: usize,
) !SetMembers {
    var set: SetMembers = .empty;
    errdefer set.deinit(gpa);
    var digits: Item.Digits = undefined;
    switch (value_type) {
        .set => for (0..try source.count()) |_| {
            if (!try set.add(gpa, try source.string(), integers_max)) return error.InvalidData;
        },
        .set_listpack => {
            var items = try source.items(.listpack);
            while (try items.next()) |item| {
                const is_new = try set.add(gpa, item.asText(&digits), integers_max);
                if (!is_new) return error.InvalidData;
            }
        },
        .set_intset => {
            var integers: Source = .{ .data = try source.string(), .arena = source.arena };
            const size = try integers.int(u32, .little);
            const count = try integers.int(u32, .little);
            if (integers.data.len != 8 + @as(u64, size) * count) return error.InvalidData;
            for (0..count) |_| {
                const number: i64 = switch (size) {
                    2 => try integers.int(i16, .little),
                    4 => try integers.int(i32, .little),
                    8 => try integers.int(i64, .little),
                    else => return error.InvalidData,
                };
                const member = (Item{ .integer = number }).asText(&digits);
                if (!try set.add(gpa, member, integers_max)) return error.InvalidData;
            }
        },
        else => return error.InvalidData, // `read` asks for none of them
    }
    return set;
}

fn readSortedSet(source: *Source, value_type: Type, gpa: Allocator) !SortedMembers {
    const arena = source.arena;
    var entries: std.ArrayList(Entry) = .empty;
    defer entries.deinit(arena);
    switch (value_type) {
        .zset, .zset_2 => for (0..try source.count()) |_| {
            const member = try source.string();
            const score: f64 = if (value_type == .zset_2)
                @bitCast(try source.int(u64, .little))
            else
                try readScore(source);
            try entries.append(arena, .{ .member = member, .score = score });
        },
        .zset_ziplist, .zset_listpack => {
            const form: Items.Form = if (value_type == .zset_ziplist) .ziplist else .listpack;
            var items = try source.items(form);
            var digits: Item.Digits = undefined;
            while (try items.next()) |item| {
                const member = try arena.dupe(u8, item.asText(&digits));
                const score = try items.next() orelse return error.InvalidData;
                try entries.append(arena, .{ .member = member, .score = switch (score) {
                    .integer => |number| @floatFromInt(number),
                    .text => |text| std.fmt.parseFloat(f64, text) catch return error.InvalidData,
                } });
            }
        },
        else => return error.InvalidData, // `read` asks for none of them
    }
    for (entries.items) |entry| if (std.math.isNan(entry.score)) return error.InvalidData;
    // A sorted set that is large has the highest one first
    std.mem.reverse(Entry, entries.items);
    if (!std.sort.isSorted(Entry, entries.items, {}, Entry.isBefore)) {
        SortedMembers.sort(entries.items);
    }
    var known: std.StringHashMapUnmanaged(void) = .empty;
    defer known.deinit(arena);
    try known.ensureTotalCapacity(arena, std.math.cast(u32, entries.items.len) orelse
        return error.InvalidData);
    for (entries.items) |entry| {
        if (known.getOrPutAssumeCapacity(entry.member).found_existing) return error.InvalidData;
    }
    return .fromSorted(gpa, entries.items);
}

/// A score as a text, which is what versions before 4.0 have.
fn readScore(source: *Source) !f64 {
    return switch (try source.int(u8, .little)) {
        253 => error.InvalidData, // no number
        254 => std.math.inf(f64),
        255 => -std.math.inf(f64),
        else => |len| std.fmt.parseFloat(f64, try source.bytes(len)) catch error.InvalidData,
    };
}

fn readFields(source: *Source, value_type: Type, gpa: Allocator) !HashFields {
    var fields: HashFields = .empty;
    errdefer fields.deinit(gpa);
    switch (value_type) {
        .hash => for (0..try source.count()) |_| {
            const name = try source.string();
            try putField(gpa, &fields, name, try source.string(), null);
        },
        .hash_expiring => {
            const first_ms = try source.time();
            for (0..try source.count()) |_| {
                const distance = @min(try source.len(), 1 << 62);
                const expires_at: ?i64 = if (distance == 0)
                    null
                else
                    first_ms +| @as(i64, @intCast(distance - 1));
                const name = try source.string();
                try putField(gpa, &fields, name, try source.string(), expires_at);
            }
        },
        .hash_ziplist, .hash_listpack, .hash_listpack_expiring => {
            const has_times = value_type == .hash_listpack_expiring;
            if (has_times) _ = try source.time();
            var items = try source.items(if (value_type == .hash_ziplist) .ziplist else .listpack);
            var digits: [2]Item.Digits = undefined;
            while (try items.next()) |item| {
                const name = item.asText(&digits[0]);
                const data = try items.next() orelse return error.InvalidData;
                const time = if (has_times)
                    try (try items.next() orelse return error.InvalidData).asInteger()
                else
                    0;
                const expires_at = if (time == 0) null else std.math.clamp(time, 0, 1 << 62);
                try putField(gpa, &fields, name, data.asText(&digits[1]), expires_at);
            }
        },
        else => return error.InvalidData, // `read` asks for none of them
    }
    return fields;
}

/// A field that has expired since goes when someone looks for the hash.
fn putField(
    gpa: Allocator,
    fields: *HashFields,
    name: []const u8,
    data: []const u8,
    expires_at: ?i64,
) !void {
    const is_new = try fields.put(gpa, name, data, .{ .at_ms = expires_at }, 0);
    if (!is_new) return error.InvalidData;
}
