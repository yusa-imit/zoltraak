//! A value on its own, as DUMP gives it to a client and RESTORE and MIGRATE take it: TYPE[1], what
//! the type has, VERSION[2], CRC64[8]. That is the frame of Redis, and what is in it as well
//! (`redis_values.zig`), so values can go from one to the other and back.
//!
//! Redis has no JSON values, filters and so on of its own, and nothing for some of what a stream
//! can have here. Such a value comes in Zoltraak's own format (`value_codec.zig`), with a version
//! that Redis does not know. The versions of Redis are below 256.

const std = @import("std");
const redis_values = @import("redis_values.zig");
const removed_types = @import("removed_types.zig");
const value_codec = @import("value_codec.zig");
const Crc64 = @import("../utils/checksums.zig").Crc64;
const ListWriter = @import("../utils/list_writer.zig").ListWriter;
const ReadOptions = value_codec.ReadOptions;
const Value = @import("memory.zig").Value;

const Allocator = std.mem.Allocator;

const own_version_base: u16 = 'Z' << 8;
const end_size = 2 + 8;

/// The caller owns the bytes. Fields of a hash that have expired are left out.
pub fn write(gpa: Allocator, value: *const Value, now_ms: i64) ![]u8 {
    var bytes: std.ArrayList(u8) = .empty;
    errdefer bytes.deinit(gpa);
    const w: ListWriter = .init(&bytes, gpa);
    if (redis_values.isWhole(value)) {
        const value_type = redis_values.Type.of(value, now_ms).?;
        try w.writeByte(@backingInt(value_type));
        try redis_values.write(w, value, now_ms, gpa);
        try w.writeInt(u16, value_type.version(), .little);
    } else {
        try w.writeByte(@backingInt(value_codec.TypeByte.of(value)));
        try value_codec.write(w, value, now_ms, gpa);
        try w.writeInt(u16, own_version_base | value_codec.version_current, .little);
    }
    try w.writeInt(u64, Crc64.hash(bytes.items), .little);
    return bytes.toOwnedSlice(gpa);
}

/// `error.InvalidDump` if the bytes have changed since they were made, or come from a version that
/// is not known, `error.RemovedType` if this version has no such type any more, and
/// `error.InvalidData` if they mean nothing.
pub fn read(gpa: Allocator, bytes: []const u8, options: ReadOptions) !Value {
    if (bytes.len <= end_size) return error.InvalidDump;
    const checked = bytes[0 .. bytes.len - 8];
    const checksum = std.mem.readInt(u64, bytes[checked.len..][0..8], .little);
    if (checksum != Crc64.hash(checked)) return error.InvalidDump;
    const data = checked[0 .. checked.len - 2];
    const version = std.mem.readInt(u16, checked[data.len..][0..2], .little);
    if (version < 1 << 8) return readRedis(gpa, data, options);
    const own_version: u8 = @truncate(version);
    if (version & 0xFF00 != own_version_base or own_version == 0 or
        own_version > value_codec.version_current) return error.InvalidDump;
    if (removed_types.nameOf(data[0]) != null) return error.RemovedType;
    const type_byte = std.enums.fromInt(value_codec.TypeByte, data[0]) orelse
        return error.InvalidDump;
    var reader: value_codec.Reader = .{ .data = data, .pos = 1, .version = own_version };
    return try value_codec.read(&reader, type_byte, gpa, options) orelse error.InvalidData;
}

fn readRedis(gpa: Allocator, data: []const u8, options: ReadOptions) !Value {
    const value_type = std.enums.fromInt(redis_values.Type, data[0]) orelse
        return error.InvalidData;
    var arena_state: std.heap.ArenaAllocator = .init(gpa);
    defer arena_state.deinit();
    var source: redis_values.Source = .{ .data = data[1..], .arena = arena_state.allocator() };
    var value = try redis_values.read(&source, value_type, gpa, options);
    if (source.pos == source.data.len) return value;
    value.deinit(gpa);
    return error.InvalidData;
}
