//! When fields of a hash expire: HEXPIRE, HPERSIST, HTTL and their relatives.
//!
//! Each of them names its fields in the same way and answers with one integer per field, so there
//! is one function for those that set an expiry and one for those that tell it.
//!
//! Allocation: a reply is made with the allocator that the caller gives, and is for it to free.

const std = @import("std");
const numbers = @import("../utils/numbers.zig");
const hashes = @import("hashes.zig");
const PubSub = @import("../storage/pubsub.zig").PubSub;
const RespValue = @import("../protocol/parser.zig").RespValue;
const Storage = @import("../storage/memory.zig").Storage;
const Writer = @import("../protocol/writer.zig").Writer;

const Allocator = std.mem.Allocator;

/// The latest time that a field may expire at, as in Redis: more than 2000 years from now.
const expires_at_max_ms: i64 = 0xffff_ffff_fffe >> 2;

const wrong_type_message =
    "WRONGTYPE Operation against a key holding the wrong kind of value";

const Unit = enum(i64) { ms = 1, s = 1000 };

/// What a time counts from.
const Base = enum { now, epoch };

/// HEXPIRE key seconds [NX | XX | GT | LT] FIELDS numfields field [field ...]
/// For each field: 1 if it is set, 0 if the option forbids it, 2 if the time has passed and the
/// field is deleted, -2 if there is no such field.
pub fn cmdHexpire(
    allocator: Allocator,
    storage: *Storage,
    args: []const RespValue,
    ps: *PubSub,
    db_index: u32,
) ![]const u8 {
    return setExpiry(allocator, storage, args, ps, db_index, "hexpire", .s, .now);
}

/// HPEXPIRE: as HEXPIRE, in milliseconds.
pub fn cmdHpexpire(
    allocator: Allocator,
    storage: *Storage,
    args: []const RespValue,
    ps: *PubSub,
    db_index: u32,
) ![]const u8 {
    return setExpiry(allocator, storage, args, ps, db_index, "hpexpire", .ms, .now);
}

/// HEXPIREAT: as HEXPIRE, with the Unix time in seconds.
pub fn cmdHexpireat(
    allocator: Allocator,
    storage: *Storage,
    args: []const RespValue,
    ps: *PubSub,
    db_index: u32,
) ![]const u8 {
    return setExpiry(allocator, storage, args, ps, db_index, "hexpireat", .s, .epoch);
}

/// HPEXPIREAT: as HEXPIRE, with the Unix time in milliseconds.
pub fn cmdHpexpireat(
    allocator: Allocator,
    storage: *Storage,
    args: []const RespValue,
    ps: *PubSub,
    db_index: u32,
) ![]const u8 {
    return setExpiry(allocator, storage, args, ps, db_index, "hpexpireat", .ms, .epoch);
}

fn setExpiry(
    allocator: Allocator,
    storage: *Storage,
    args: []const RespValue,
    ps: *PubSub,
    db_index: u32,
    comptime name: []const u8,
    unit: Unit,
    base: Base,
) ![]const u8 {
    var w = Writer.init(allocator);
    defer w.deinit();
    if (args.len < 6) return w.writeError(wrongArity(name));

    const key = args[1].bulk_string;
    const time = numbers.parseInt(i64, args[2].bulk_string) catch {
        return w.writeError("ERR value is not an integer or out of range");
    };
    if (time < 0) return w.writeError("ERR invalid expire time, must be >= 0");
    const time_ms = std.math.mul(i64, time, @backingInt(unit)) catch std.math.maxInt(i64);
    const base_ms = if (base == .now) storage.nowMs() else 0;
    if (time_ms > expires_at_max_ms - base_ms) {
        return w.writeError("ERR invalid expire time in '" ++ name ++ "' command");
    }

    const condition = parseCondition(args[3].bulk_string);
    const fields_at: usize = if (condition == null) 3 else 4;
    const fields = parseFields(allocator, args[fields_at..]) catch |err| {
        return w.writeError(describe(err) orelse return err);
    };
    defer allocator.free(fields);

    const results = try allocator.alloc(i64, fields.len);
    defer allocator.free(results);
    const options: u8 = if (condition) |found| @backingInt(found) else 0;
    storage.hexpire(key, fields, base_ms + time_ms, options, results) catch |err| switch (err) {
        error.WrongType => return w.writeError(wrong_type_message),
    };
    // Redis names the event after HEXPIRE, whichever of the commands it was
    if (std.mem.findScalar(i64, results, 1) != null) {
        hashes.notifyHashEvent(allocator, storage, ps, db_index, key, "hexpire");
    }
    if (std.mem.findScalar(i64, results, 2) != null) {
        hashes.notifyHashEvent(allocator, storage, ps, db_index, key, "hdel");
    }
    return writeIntegers(&w, allocator, results);
}

/// The options of `Storage.hexpire`.
const Condition = enum(u8) { NX = 1, XX = 2, GT = 4, LT = 8 };

fn parseCondition(word: []const u8) ?Condition {
    for (std.enums.values(Condition)) |condition| {
        if (std.ascii.eqlIgnoreCase(word, @tagName(condition))) return condition;
    }
    return null;
}

/// HPERSIST key FIELDS numfields field [field ...]
/// For each field: 1 if it does not expire any more, -1 if it did not before, -2 if there is no
/// such field.
pub fn cmdHpersist(
    allocator: Allocator,
    storage: *Storage,
    args: []const RespValue,
    ps: *PubSub,
    db_index: u32,
) ![]const u8 {
    var w = Writer.init(allocator);
    defer w.deinit();
    if (args.len < 5) return w.writeError(wrongArity("hpersist"));

    const fields = parseFields(allocator, args[2..]) catch |err| {
        return w.writeError(describe(err) orelse return err);
    };
    defer allocator.free(fields);
    const results = try allocator.alloc(i64, fields.len);
    defer allocator.free(results);
    const key = args[1].bulk_string;
    storage.hpersist(key, fields, results) catch |err| switch (err) {
        error.WrongType => return w.writeError(wrong_type_message),
    };
    if (std.mem.findScalar(i64, results, 1) != null) {
        hashes.notifyHashEvent(allocator, storage, ps, db_index, key, "hpersist");
    }
    return writeIntegers(&w, allocator, results);
}

/// HTTL key FIELDS numfields field [field ...]
/// For each field: how many seconds it has left, -1 if it does not expire, -2 if there is no such
/// field. A second that has begun counts.
pub fn cmdHttpl(allocator: Allocator, storage: *Storage, args: []const RespValue) ![]const u8 {
    return tellExpiry(allocator, storage, args, "httl", .s, .now);
}

/// HPTTL: as HTTL, in milliseconds.
pub fn cmdHpttl(allocator: Allocator, storage: *Storage, args: []const RespValue) ![]const u8 {
    return tellExpiry(allocator, storage, args, "hpttl", .ms, .now);
}

/// HEXPIRETIME: as HTTL, with the Unix time in seconds.
pub fn cmdHexpiretime(
    allocator: Allocator,
    storage: *Storage,
    args: []const RespValue,
) ![]const u8 {
    return tellExpiry(allocator, storage, args, "hexpiretime", .s, .epoch);
}

/// HPEXPIRETIME: as HTTL, with the Unix time in milliseconds.
pub fn cmdHpexpiretime(
    allocator: Allocator,
    storage: *Storage,
    args: []const RespValue,
) ![]const u8 {
    return tellExpiry(allocator, storage, args, "hpexpiretime", .ms, .epoch);
}

fn tellExpiry(
    allocator: Allocator,
    storage: *Storage,
    args: []const RespValue,
    comptime name: []const u8,
    unit: Unit,
    base: Base,
) ![]const u8 {
    var w = Writer.init(allocator);
    defer w.deinit();
    if (args.len < 5) return w.writeError(wrongArity(name));

    const fields = parseFields(allocator, args[2..]) catch |err| {
        return w.writeError(describe(err) orelse return err);
    };
    defer allocator.free(fields);
    const times = storage.hpexpiretime(allocator, args[1].bulk_string, fields) catch |err| {
        if (err == error.WrongType) return w.writeError(wrong_type_message);
        return err;
    };
    defer allocator.free(times);
    const base_ms = if (base == .now) storage.nowMs() else 0;
    for (times) |*time| {
        if (time.* < 0) continue;
        const time_ms = time.* - base_ms;
        time.* = if (unit == .ms) time_ms else @divFloor(time_ms + 999, 1000);
    }
    return writeIntegers(&w, allocator, times);
}

const FieldsError = error{ FieldsMissing, InvalidCount, WrongCount };

/// The names after `FIELDS numfields`, which have to be all the rest of the command.
fn parseFields(
    allocator: Allocator,
    args: []const RespValue,
) (FieldsError || Allocator.Error)![]const []const u8 {
    if (args.len < 2) return error.FieldsMissing;
    if (!std.ascii.eqlIgnoreCase(args[0].bulk_string, "FIELDS")) return error.FieldsMissing;
    const count = numbers.parseCount(args[1].bulk_string) catch return error.InvalidCount;
    if (count == 0) return error.InvalidCount;
    if (count != args.len - 2) return error.WrongCount;
    const names = try allocator.alloc([]const u8, count);
    for (names, args[2..]) |*name, arg| name.* = arg.bulk_string;
    return names;
}

/// Null for an error that is not the fault of the client.
fn describe(err: anyerror) ?[]const u8 {
    return switch (err) {
        error.FieldsMissing => "ERR Mandatory argument FIELDS is missing or not at the right " ++
            "position",
        error.InvalidCount => "ERR Number of fields must be a positive integer",
        error.WrongCount => "ERR The `numfields` parameter must match the number of arguments",
        else => null,
    };
}

fn wrongArity(comptime name: []const u8) []const u8 {
    return "ERR wrong number of arguments for '" ++ name ++ "' command";
}

fn writeIntegers(w: *Writer, allocator: Allocator, integers: []const i64) ![]const u8 {
    const values = try allocator.alloc(RespValue, integers.len);
    defer allocator.free(values);
    for (values, integers) |*value, integer| value.* = .{ .integer = integer };
    return w.writeArray(values);
}
