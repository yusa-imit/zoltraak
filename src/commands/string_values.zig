//! The commands for strings, which hold any bytes. A string of decimal digits is a number too.
//!
//! A new value takes the place of a key of any type, and takes away its expiry. To change a value
//! or a part of it leaves the expiry as it is.

const std = @import("std");
const longest_common = @import("../utils/longest_common.zig");
const memory = @import("../storage/memory.zig");
const numbers = @import("../utils/numbers.zig");
const Call = @import("call.zig").Call;
const Command = @import("call.zig").Command;

const String = memory.Value.StringValue;

pub const commands = [_]struct { []const u8, Command }{
    .{ "SET", set },
    .{ "SETNX", setnx },
    .{ "SETEX", setex },
    .{ "PSETEX", psetex },
    .{ "GETSET", getset },
    .{ "GET", get },
    .{ "GETDEL", getdel },
    .{ "GETEX", getex },
    .{ "MGET", mget },
    .{ "MSET", mset },
    .{ "MSETNX", msetnx },
    .{ "MSETEX", msetex },
    .{ "INCR", incr },
    .{ "DECR", decr },
    .{ "INCRBY", incrby },
    .{ "DECRBY", decrby },
    .{ "INCRBYFLOAT", incrbyfloat },
    .{ "APPEND", append },
    .{ "STRLEN", strlen },
    .{ "GETRANGE", getrange },
    .{ "SUBSTR", getrange },
    .{ "SETRANGE", setrange },
    .{ "LCS", lcs },
    .{ "DIGEST", digest },
    .{ "DELEX", delex },
};

const Options = struct {
    condition: enum { none, missing, exists } = .none,
    returns_old: bool = false,
    expiry: union(enum) {
        none,
        keep,
        persist,
        time: struct { unit: Call.TimeUnit, index: usize },
    } = .none,

    /// Whether the condition lets the command change a key.
    fn allow(self: *const Options, has_key: bool) bool {
        return switch (self.condition) {
            .none => true,
            .missing => !has_key,
            .exists => has_key,
        };
    }

    fn setCondition(
        self: *Options,
        call: *Call,
        condition: @FieldType(Options, "condition"),
    ) !void {
        if (self.condition != .none and self.condition != condition) return call.failSyntax();
        self.condition = condition;
    }

    /// Only the same option may come twice. Then the last one counts.
    fn setExpiry(self: *Options, call: *Call, expiry: @FieldType(Options, "expiry")) !void {
        const is_same = switch (self.expiry) {
            .none => true,
            .keep, .persist => self.expiry == std.meta.activeTag(expiry),
            .time => |time| expiry == .time and expiry.time.unit == time.unit,
        };
        if (!is_same) return call.failSyntax();
        self.expiry = expiry;
    }

    fn expiresAt(self: *const Options, call: *Call) !?i64 {
        if (self.expiry != .time) return null;
        return try call.expiry(self.expiry.time.index, self.expiry.time.unit);
    }
};

/// The options from the word `start` on. What only one of the commands has is an error for the
/// others.
fn parseOptions(call: *Call, start: usize, kind: enum { set, msetex, getex }) !Options {
    var options: Options = .{};
    var index = start;
    while (index < call.words.len) : (index += 1) {
        if (kind != .getex and call.is(index, "NX")) {
            try options.setCondition(call, .missing);
        } else if (kind != .getex and call.is(index, "XX")) {
            try options.setCondition(call, .exists);
        } else if (kind == .set and call.is(index, "GET")) {
            options.returns_old = true;
        } else if (kind != .getex and call.is(index, "KEEPTTL")) {
            try options.setExpiry(call, .keep);
        } else if (kind == .getex and call.is(index, "PERSIST")) {
            try options.setExpiry(call, .persist);
        } else {
            const unit = parseUnit(call, index) orelse return call.failSyntax();
            index += 1;
            if (index == call.words.len) return call.failSyntax();
            try options.setExpiry(call, .{ .time = .{ .unit = unit, .index = index } });
        }
    }
    return options;
}

fn parseUnit(call: *const Call, index: usize) ?Call.TimeUnit {
    inline for (.{ "EX", "PX", "EXAT", "PXAT" }, std.enums.values(Call.TimeUnit)) |name, unit| {
        if (call.is(index, name)) return unit;
    }
    return null;
}

/// SET key value [NX | XX] [GET] [KEEPTTL | EX seconds | PX milliseconds | EXAT time | PXAT time]
fn set(call: *Call) !void {
    const options = try parseOptions(call, 3, .set);
    const expires_at = try options.expiresAt(call);
    if (options.returns_old) try replyWithValue(call);
    if (options.allow(call.storage.data.contains(call.key()))) {
        try store(call, call.key(), call.words[2], expires_at, options.expiry == .keep);
        if (!options.returns_old) try call.reply.ok();
    } else if (!options.returns_old) {
        try call.reply.nothing();
    }
}

fn replyWithValue(call: *Call) !void {
    const string = try call.storage.read(call.key(), .string) orelse return call.reply.nothing();
    try call.reply.text(string.data);
}

/// Give a key a new string, whatever it has now.
fn store(
    call: *Call,
    key: []const u8,
    text: []const u8,
    expires_at: ?i64,
    keeps_expiry: bool,
) !void {
    const storage = call.storage;
    const kept = if (storage.data.getPtr(key)) |value| value.getExpiration() else null;
    const data = try storage.allocator.dupe(u8, text);
    errdefer storage.allocator.free(data);
    try storage.put(key, .{ .string = .{
        .data = data,
        .expires_at = if (keeps_expiry) kept else expires_at,
    } });
    call.noteChange(.string, "set", key);
    if (expires_at != null) storage.notify(.generic, "expire", key);
}

/// SETNX key value
fn setnx(call: *Call) !void {
    const has_key = call.storage.data.contains(call.key());
    if (!has_key) try store(call, call.key(), call.words[2], null, false);
    try call.reply.yes(!has_key);
}

/// SETEX key seconds value
fn setex(call: *Call) !void {
    try storeFor(call, .ex);
}

/// PSETEX key milliseconds value
fn psetex(call: *Call) !void {
    try storeFor(call, .px);
}

fn storeFor(call: *Call, unit: Call.TimeUnit) !void {
    const expires_at = try call.expiry(2, unit);
    try store(call, call.key(), call.words[3], expires_at, false);
    try call.reply.ok();
}

/// GETSET key value
fn getset(call: *Call) !void {
    try replyWithValue(call);
    try store(call, call.key(), call.words[2], null, false);
}

/// GET key
fn get(call: *Call) !void {
    try replyWithValue(call);
}

/// GETDEL key
fn getdel(call: *Call) !void {
    const string = try call.storage.read(call.key(), .string) orelse return call.reply.nothing();
    try call.reply.text(string.data);
    call.removeKey(call.key());
}

/// GETEX key [PERSIST | EX seconds | PX milliseconds | EXAT time | PXAT time]
fn getex(call: *Call) !void {
    const options = try parseOptions(call, 2, .getex);
    const string = try call.storage.read(call.key(), .string) orelse return call.reply.nothing();
    const expires_at = try options.expiresAt(call);
    try call.reply.text(string.data);
    if (expires_at) |time| {
        if (time <= call.storage.nowMs()) return call.removeKey(call.key());
        string.expires_at = time;
        call.noteChange(.generic, "expire", call.key());
    } else if (options.expiry == .persist and string.expires_at != null) {
        string.expires_at = null;
        call.noteChange(.generic, "persist", call.key());
    }
}

/// MGET key [key ...]
fn mget(call: *Call) !void {
    const keys = call.words[1..];
    try call.reply.array(keys.len);
    for (keys) |key| {
        const string = call.storage.read(key, .string) catch |err| switch (err) {
            error.WrongType => null,
        };
        if (string) |found| try call.reply.text(found.data) else try call.reply.nothing();
    }
}

/// MSET key value [key value ...]
fn mset(call: *Call) !void {
    const pairs = call.words[1..];
    if (pairs.len % 2 != 0) return failPairs(call, "mset");
    try storePairs(call, pairs, null, false);
    try call.reply.ok();
}

/// MSETNX key value [key value ...]
fn msetnx(call: *Call) !void {
    const pairs = call.words[1..];
    if (pairs.len % 2 != 0) return failPairs(call, "msetnx");
    const is_new = countKeys(call, pairs) == 0;
    if (is_new) try storePairs(call, pairs, null, false);
    try call.reply.yes(is_new);
}

fn failPairs(call: *Call, comptime name: []const u8) Call.Error {
    return call.fail("ERR wrong number of arguments for '" ++ name ++ "' command", .{});
}

/// How many of the pairs have a key that is there already.
fn countKeys(call: *Call, pairs: []const []const u8) usize {
    var count: usize = 0;
    for (0..pairs.len / 2) |index| {
        if (call.storage.data.contains(pairs[2 * index])) count += 1;
    }
    return count;
}

fn storePairs(
    call: *Call,
    pairs: []const []const u8,
    expires_at: ?i64,
    keeps_expiry: bool,
) !void {
    for (0..pairs.len / 2) |index| {
        try store(call, pairs[2 * index], pairs[2 * index + 1], expires_at, keeps_expiry);
    }
}

/// MSETEX numkeys key value [key value ...] [NX | XX] [KEEPTTL | EX seconds | PX milliseconds |
/// EXAT time | PXAT time]
fn msetex(call: *Call) !void {
    const count = try call.integerFrom(1, 1, "invalid numkeys value");
    if (count > (call.words.len - 2) / 2) {
        return call.fail("ERR wrong number of key-value pairs", .{});
    }
    const end = 2 + 2 * count;
    const pairs = call.words[2..end];
    const options = try parseOptions(call, end, .msetex);
    const expires_at = try options.expiresAt(call);
    const is_allowed = switch (options.condition) {
        .none => true,
        .missing => countKeys(call, pairs) == 0,
        .exists => countKeys(call, pairs) == count,
    };
    if (is_allowed) try storePairs(call, pairs, expires_at, options.expiry == .keep);
    try call.reply.yes(is_allowed);
}

/// INCR key
fn incr(call: *Call) !void {
    try addInteger(call, 1);
}

/// DECR key
fn decr(call: *Call) !void {
    try addInteger(call, -1);
}

/// INCRBY key increment
fn incrby(call: *Call) !void {
    try addInteger(call, try call.integer(2));
}

/// DECRBY key decrement
fn decrby(call: *Call) !void {
    const decrement = try call.integer(2);
    if (decrement == std.math.minInt(i64)) return call.fail("ERR decrement would overflow", .{});
    try addInteger(call, -decrement);
}

fn addInteger(call: *Call, increment: i64) !void {
    const string = try call.storage.find(call.key(), .string);
    const before = numbers.parseInt(i64, if (string) |found| found.data else "0") catch
        return call.fail("ERR value is not an integer or out of range", .{});
    const after = std.math.add(i64, before, increment) catch
        return call.fail("ERR increment or decrement would overflow", .{});
    try replace(call, string, try std.fmt.allocPrint(call.arena, "{d}", .{after}));
    call.noteChange(.string, "incrby", call.key());
    try call.reply.integer(after);
}

/// INCRBYFLOAT key increment
fn incrbyfloat(call: *Call) !void {
    const string = try call.storage.find(call.key(), .string);
    const before = numbers.parseFloat(numbers.LongFloat, if (string) |found| found.data else "0");
    const increment = numbers.parseFloat(numbers.LongFloat, call.words[2]);
    const after = (before catch return call.fail("ERR value is not a valid float", .{})) +
        (increment catch return call.fail("ERR value is not a valid float", .{}));
    if (!std.math.isFinite(after)) {
        return call.fail("ERR increment would produce NaN or Infinity", .{});
    }
    var buffer: [numbers.long_text_max]u8 = undefined;
    const text = numbers.formatLong(&buffer, after);
    try replace(call, string, text);
    call.noteChange(.string, "incrbyfloat", call.key());
    try call.reply.text(text);
}

/// Change the value of the key of a command. `string` is what it has now.
fn replace(call: *Call, string: ?*String, text: []const u8) !void {
    const gpa = call.storage.allocator;
    const data = try gpa.dupe(u8, text);
    errdefer gpa.free(data);
    if (string) |found| {
        gpa.free(found.data);
        found.data = data;
    } else {
        try call.storage.put(call.key(), .{ .string = .{ .data = data, .expires_at = null } });
    }
}

/// APPEND key value
fn append(call: *Call) !void {
    const text = call.words[2];
    const start = if (try call.storage.find(call.key(), .string)) |string| string.data.len else 0;
    try checkLength(call, start, text.len);
    const string = try call.storage.findOrMakeString(call.key());
    try string.resize(call.storage.allocator, start + text.len);
    @memcpy(string.data[start..], text);
    call.noteChange(.string, "append", call.key());
    try call.reply.integer(string.data.len);
}

fn checkLength(call: *Call, start: usize, len: usize) !void {
    const len_max = call.storage.stringLengthMax();
    if (start > len_max or len > len_max - start) {
        const message = "ERR string exceeds maximum allowed size (proto-max-bulk-len)";
        return call.fail(message, .{});
    }
}

/// STRLEN key
fn strlen(call: *Call) !void {
    const string = try call.storage.read(call.key(), .string);
    try call.reply.integer(if (string) |found| found.data.len else 0);
}

/// GETRANGE key start end
fn getrange(call: *Call) !void {
    const first = try call.integer(2);
    const last = try call.integer(3);
    const string = try call.storage.read(call.key(), .string) orelse return call.reply.text("");
    if (first < 0 and last < first) return call.reply.text("");
    const range = numbers.stringRange(first, last, string.data.len);
    try call.reply.text(string.data[range.start..range.end]);
}

/// SETRANGE key offset value
fn setrange(call: *Call) !void {
    const start = std.math.cast(usize, try call.integer(2)) orelse
        return call.fail("ERR offset is out of range", .{});
    const text = call.words[3];
    const len = if (try call.storage.find(call.key(), .string)) |string| string.data.len else 0;
    // Nothing to write: not even zeros up to the offset
    if (text.len == 0) return call.reply.integer(len);
    try checkLength(call, start, text.len);
    const string = try call.storage.findOrMakeString(call.key());
    if (start + text.len > len) try string.resize(call.storage.allocator, start + text.len);
    @memcpy(string.data[start..][0..text.len], text);
    call.noteChange(.string, "setrange", call.key());
    try call.reply.integer(string.data.len);
}

/// LCS key key [LEN] [IDX] [MINMATCHLEN length] [WITHMATCHLEN]
fn lcs(call: *Call) !void {
    var texts: [2][]const u8 = undefined;
    for (&texts, call.words[1..3]) |*text, key| {
        const string = call.storage.read(key, .string) catch
            return call.fail("ERR The specified keys must contain string values", .{});
        text.* = if (string) |found| found.data else "";
    }
    var is_len = false;
    var is_idx = false;
    var has_lengths = false;
    var length_min: usize = 0;
    var index: usize = 3;
    while (index < call.words.len) : (index += 1) {
        if (call.is(index, "LEN")) {
            is_len = true;
        } else if (call.is(index, "IDX")) {
            is_idx = true;
        } else if (call.is(index, "WITHMATCHLEN")) {
            has_lengths = true;
        } else if (call.is(index, "MINMATCHLEN") and index + 1 < call.words.len) {
            index += 1;
            length_min = std.math.cast(usize, try call.integer(index)) orelse 0;
        } else return call.failSyntax();
    }
    if (is_len and is_idx) {
        return call.fail("ERR If you want both the length and indexes, please just use IDX.", .{});
    }
    const cells_max = call.storage.stringLengthMax() / longest_common.cell_size;
    const runs = longest_common.find(call.arena, texts, cells_max) catch |err| switch (err) {
        error.TooLong => return call.fail("ERR Insufficient memory, transient memory for LCS " ++
            "exceeds proto-max-bulk-len", .{}),
        else => return err,
    };
    if (is_len) return call.reply.integer(longest_common.totalLength(runs));
    if (is_idx) return replyWithRuns(call, runs, length_min, has_lengths);
    try call.reply.text(try longest_common.join(call.arena, texts[0], runs));
}

fn replyWithRuns(
    call: *Call,
    runs: []const longest_common.Run,
    length_min: usize,
    has_lengths: bool,
) !void {
    var count: usize = 0;
    for (runs) |run| count += @intFromBool(run.length >= length_min);
    try call.reply.map(2);
    try call.reply.text("matches");
    try call.reply.array(count);
    // The last one in the texts is the first in the reply
    var reversed = std.mem.reverseIterator(runs);
    while (reversed.next()) |run| {
        if (run.length < length_min) continue;
        try call.reply.array(@as(u64, 2) + @intFromBool(has_lengths));
        for (run.starts) |start| {
            try call.reply.array(2);
            try call.reply.integer(start);
            try call.reply.integer(start + run.length - 1);
        }
        if (has_lengths) try call.reply.integer(run.length);
    }
    try call.reply.text("len");
    try call.reply.integer(longest_common.totalLength(runs));
}

/// DIGEST key
fn digest(call: *Call) !void {
    const string = try call.storage.read(call.key(), .string) orelse return call.reply.nothing();
    try call.reply.text(&digestOf(string.data));
}

/// What a client compares in place of a long value.
fn digestOf(text: []const u8) [16]u8 {
    return std.fmt.bytesToHex(std.mem.toBytes(
        std.mem.nativeToBig(u64, std.hash.XxHash3.hash(0, text)),
    ), .lower);
}

/// DELEX key [IFEQ value | IFNE value | IFDEQ digest | IFDNE digest]
fn delex(call: *Call) !void {
    if (call.words.len == 2) {
        const has_key = call.storage.data.contains(call.key());
        if (has_key) call.removeKey(call.key());
        return call.reply.yes(has_key);
    }
    if (call.words.len != 4) return failPairs(call, "delex");
    const is_digest = call.is(2, "IFDEQ") or call.is(2, "IFDNE");
    const wants_equal = call.is(2, "IFEQ") or call.is(2, "IFDEQ");
    if (!is_digest and !wants_equal and !call.is(2, "IFNE")) {
        return call.fail("ERR Invalid condition. Use IFEQ, IFNE, IFDEQ, or IFDNE", .{});
    }
    const string = try call.storage.find(call.key(), .string) orelse return call.reply.yes(false);
    const is_equal = if (is_digest)
        std.ascii.eqlIgnoreCase(&digestOf(string.data), call.words[3])
    else
        std.mem.eql(u8, string.data, call.words[3]);
    if (is_equal == wants_equal) call.removeKey(call.key());
    try call.reply.yes(is_equal == wants_equal);
}
