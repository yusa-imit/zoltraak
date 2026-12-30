//! A HyperLogLog as the string that Redis has instead: "HYLL", the form, 3 bytes that mean nothing,
//! the count that was asked for last in 8 bytes, and the registers. These take 6 bits each in the
//! dense form. In the sparse one, which only small ones have, a byte or two stand for a number of
//! registers with the same rank:
//!
//!   00nnnnnn            n + 1 registers with 0
//!   01nnnnnn nnnnnnnn   the same with a larger number, the high bits first
//!   1rrrrrnn            n + 1 registers with the rank r + 1

const std = @import("std");
const HyperLogLog = @import("hyper_log_log.zig").HyperLogLog;
const Value = @import("memory.zig").Value;
const ListWriter = @import("../utils/list_writer.zig").ListWriter;

const Allocator = std.mem.Allocator;
const Registers = HyperLogLog.Registers;
const registers_count = HyperLogLog.registers_count;

const magic = "HYLL";
const header_len = 16;
const Form = enum(u8) { dense = 0, sparse = 1 };
const dense_len = registers_count * 6 / 8;

/// Longest that the sparse form is by default in Redis (`hll-sparse-max-bytes`).
const sparse_len_max = 3000;
const sparse_rank_max = 32;

pub fn write(w: ListWriter, set: HyperLogLog) Allocator.Error!void {
    const start = w.list.items.len;
    try writeHeader(w, .sparse);
    if (try writeSparse(w, set.registers)) return;
    w.list.shrinkRetainingCapacity(start);
    try writeHeader(w, .dense);
    var bytes: [dense_len]u8 = @splat(0);
    for (set.registers, 0..) |rank, index| {
        std.mem.writePackedInt(u6, &bytes, index * 6, @intCast(rank), .little);
    }
    try w.writeAll(&bytes);
}

fn writeHeader(w: ListWriter, form: Form) Allocator.Error!void {
    try w.writeAll(magic);
    try w.writeByte(@backingInt(form));
    try w.writeByteNTimes(0, 3);
    // Nobody has counted yet, as the highest bit says
    try w.writeInt(u64, 1 << 63, .little);
}

/// Returns false if that is not possible, or too long. Then a part of it is there.
fn writeSparse(w: ListWriter, registers: *const Registers) Allocator.Error!bool {
    const start = w.list.items.len;
    var index: usize = 0;
    while (index < registers.len) {
        const rank = registers[index];
        const same = std.mem.findNonePos(u8, registers, index, &.{rank}) orelse registers.len;
        const len = @min(same - index, @as(usize, if (rank == 0) registers_count else 4));
        if (rank > sparse_rank_max) return false;
        if (rank > 0) {
            try w.writeByte(@intCast(0x80 | @as(usize, rank - 1) << 2 | len - 1));
        } else if (len <= 64) {
            try w.writeByte(@intCast(len - 1));
        } else {
            try w.writeInt(u16, @intCast(0x4000 | len - 1), .big);
        }
        if (w.list.items.len - start > sparse_len_max) return false;
        index += len;
    }
    return true;
}

/// Whether a string is meant to be one.
pub fn isOne(bytes: []const u8) bool {
    return bytes.len > header_len and std.mem.startsWith(u8, bytes, magic) and
        std.enums.fromInt(Form, bytes[magic.len]) != null;
}

/// Returns null if the registers are not all there.
pub fn read(gpa: Allocator, bytes: []const u8) Allocator.Error!?HyperLogLog {
    if (!isOne(bytes)) return null;
    var set: HyperLogLog = try .init(gpa);
    const form: Form = @fromBackingInt(bytes[magic.len]);
    const packed_bytes = bytes[header_len..];
    const is_whole = switch (form) {
        .dense => readDense(set.registers, packed_bytes),
        .sparse => readSparse(set.registers, packed_bytes),
    };
    if (is_whole) return set;
    set.deinit(gpa);
    return null;
}

/// Give a HyperLogLog the form of a string, for a command that takes one. With the hash of an older
/// version it would count wrong in Redis, so such a one stays what it is.
pub fn toString(gpa: Allocator, value: *Value) Allocator.Error!void {
    if (value.* != .hyperloglog) return;
    const old = &value.hyperloglog;
    if (old.data.hash != .redis) return;
    var bytes: std.ArrayList(u8) = .empty;
    errdefer bytes.deinit(gpa);
    try write(.init(&bytes, gpa), old.data);
    const string = try bytes.toOwnedSlice(gpa);
    const expires_at = old.expires_at;
    old.deinit(gpa);
    value.* = .{ .string = .{ .data = string, .expires_at = expires_at } };
}

/// The way back. A string that is none stays what it is.
pub fn fromString(gpa: Allocator, value: *Value) Allocator.Error!void {
    if (value.* != .string) return;
    const old = &value.string;
    const set = try read(gpa, old.data) orelse return;
    const expires_at = old.expires_at;
    old.deinit(gpa);
    value.* = .{ .hyperloglog = .{ .data = set, .expires_at = expires_at } };
}

fn readDense(registers: *Registers, bytes: []const u8) bool {
    if (bytes.len != dense_len) return false;
    for (registers, 0..) |*rank, index| {
        rank.* = std.mem.readPackedInt(u6, bytes, index * 6, .little);
        if (rank.* > HyperLogLog.rank_max) return false;
    }
    return true;
}

fn readSparse(registers: *Registers, bytes: []const u8) bool {
    var index: usize = 0;
    var at: usize = 0;
    while (at < bytes.len) : (at += 1) {
        const first = bytes[at];
        var rank: u8 = 0;
        var len: usize = @as(usize, first & 0x3F) + 1;
        if (first & 0x80 != 0) {
            rank = (first >> 2 & 0x1F) + 1;
            len = @as(usize, first & 0x03) + 1;
        } else if (first & 0x40 != 0) {
            at += 1;
            if (at == bytes.len) return false;
            len = (@as(usize, first & 0x3F) << 8 | bytes[at]) + 1;
        }
        if (len > registers.len - index) return false;
        @memset(registers[index..][0..len], rank);
        index += len;
    }
    return index == registers.len;
}

const testing = std.testing;

test "the registers are the same after they were a string of Redis" {
    const gpa = testing.allocator;
    var random_state: std.Random.DefaultPrng = .init(testing.random_seed);
    const random = random_state.random();
    var list: std.ArrayList(u8) = .empty;
    defer list.deinit(gpa);
    for ([_]usize{ 0, 1, 10, 500, 1500, 10_000, 1_000_000 }) |count| {
        var set: HyperLogLog = try .init(gpa);
        defer set.deinit(gpa);
        for (0..count) |_| _ = set.add(&std.mem.toBytes(random.int(u64)));
        list.clearRetainingCapacity();
        try write(.init(&list, gpa), set);
        try testing.expectEqual(count > 1500, list.items.len == header_len + dense_len);
        var copy = (try read(gpa, list.items)).?;
        defer copy.deinit(gpa);
        try testing.expectEqualSlices(u8, set.registers, copy.registers);
        for ([_]usize{ 0, 4, header_len, list.items.len - 1 }) |len| {
            try testing.expectEqual(null, try read(gpa, list.items[0..len]));
        }
    }
}

test "what PFADD k a makes in Redis 7.0" {
    const gpa = testing.allocator;
    var set = (try read(gpa, "HYLL\x01\x00\x00\x00" ++ "\x00\x00\x00\x00\x00\x00\x00\x80" ++
        "q\xa6\x84NW")).?;
    defer set.deinit(gpa);
    try testing.expect(!set.add("a"));
    try testing.expect(set.add("b"));
}
