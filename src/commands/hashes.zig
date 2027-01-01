//! The commands for hashes, and for the fields in them that expire.
//!
//! A hash that is a value of a database has a field: a command that takes the last one away
//! removes the key. A field with a new value does not expire any more, unless HSETEX says so.

const std = @import("std");
const assert = std.debug.assert;
const numbers = @import("../utils/numbers.zig");
const Call = @import("call.zig").Call;
const Command = @import("call.zig").Command;
const HashFields = @import("../storage/hash_fields.zig").HashFields;
const Storage = @import("../storage/memory.zig").Storage;

pub const commands = [_]struct { []const u8, Command }{
    .{ "HSET", hset },
    .{ "HMSET", hmset },
    .{ "HSETNX", hsetnx },
    .{ "HGET", hget },
    .{ "HMGET", hmget },
    .{ "HGETALL", hgetall },
    .{ "HKEYS", hkeys },
    .{ "HVALS", hvals },
    .{ "HLEN", hlen },
    .{ "HSTRLEN", hstrlen },
    .{ "HEXISTS", hexists },
    .{ "HRANDFIELD", hrandfield },
    .{ "HDEL", hdel },
    .{ "HINCRBY", hincrby },
    .{ "HINCRBYFLOAT", hincrbyfloat },
    .{ "HEXPIRE", hexpire },
    .{ "HPEXPIRE", hpexpire },
    .{ "HEXPIREAT", hexpireat },
    .{ "HPEXPIREAT", hpexpireat },
    .{ "HPERSIST", hpersist },
    .{ "HTTL", httl },
    .{ "HPTTL", hpttl },
    .{ "HEXPIRETIME", hexpiretime },
    .{ "HPEXPIRETIME", hpexpiretime },
    .{ "HGETDEL", hgetdel },
    .{ "HGETEX", hgetex },
    .{ "HSETEX", hsetex },
};

/// The latest time that a field may expire at, as in Redis: more than 2000 years from now.
const expires_at_max_ms: i64 = 0xffff_ffff_fffe >> 2;

/// The fields of the key, for a command that reads them.
fn read(call: *Call) !?*const HashFields {
    const hash = try call.storage.read(call.key(), .hash) orelse return null;
    return &hash.data;
}

/// The same for a command that may change some of them.
fn find(call: *Call) !?*HashFields {
    const hash = try call.storage.find(call.key(), .hash) orelse return null;
    return &hash.data;
}

fn get(call: *Call, hash: ?*const HashFields, name: []const u8) ?HashFields.Field {
    const fields = hash orelse return null;
    return fields.get(name, call.storage.expiryMs());
}

fn replyWithValue(call: *Call, field: ?HashFields.Field) !void {
    if (field) |found| try call.reply.text(found.data) else try call.reply.nothing();
}

fn noteChange(call: *Call, event: []const u8) void {
    call.noteChange(.hash, event, call.key());
}

/// Say that a command has taken fields away, and remove the key with the last one.
fn noteRemoval(call: *Call, hash: *const HashFields) void {
    noteChange(call, "hdel");
    if (hash.storedCount() == 0) call.removeKey(call.key());
}

/// HSET key field value [field value ...]
fn hset(call: *Call) !void {
    const added = try putPairs(call, call.words[2..], .{ .at_ms = null });
    noteChange(call, "hset");
    try call.reply.integer(added);
}

/// HMSET key field value [field value ...]
fn hmset(call: *Call) !void {
    _ = try putPairs(call, call.words[2..], .{ .at_ms = null });
    noteChange(call, "hset");
    try call.reply.ok();
}

/// Put fields into the hash of the key, and return how many are new.
fn putPairs(call: *Call, pairs: []const []const u8, expiry: HashFields.Expiry) !usize {
    if (pairs.len % 2 != 0) {
        return call.failWordCount();
    }
    const hash = try call.storage.findOrMakeHash(call.key());
    errdefer if (hash.data.storedCount() == 0) call.storage.destroyKey(call.key());
    const now_ms = call.storage.expiryMs();
    var added: usize = 0;
    for (0..pairs.len / 2) |index| {
        const name, const data = pairs[2 * index ..][0..2].*;
        if (try hash.data.put(call.storage.allocator, name, data, expiry, now_ms)) added += 1;
    }
    return added;
}

/// HSETNX key field value
fn hsetnx(call: *Call) !void {
    if (get(call, try find(call), call.words[2]) != null) return call.reply.yes(false);
    try hset(call);
}

/// HGET key field
fn hget(call: *Call) !void {
    try replyWithValue(call, get(call, try read(call), call.words[2]));
}

/// HMGET key field [field ...]
fn hmget(call: *Call) !void {
    const hash = try read(call);
    const names = call.words[2..];
    try call.reply.array(names.len);
    for (names) |name| try replyWithValue(call, get(call, hash, name));
}

/// HGETALL key
fn hgetall(call: *Call) !void {
    const hash = try read(call) orelse return call.reply.map(0);
    const now_ms = call.storage.expiryMs();
    try call.reply.map(hash.count(now_ms));
    var it = hash.iterator(now_ms);
    while (it.next()) |entry| try call.reply.texts(&.{ entry.name, entry.field.data });
}

/// HKEYS key
fn hkeys(call: *Call) !void {
    const hash = try read(call) orelse return call.reply.array(0);
    const now_ms = call.storage.expiryMs();
    try call.reply.array(hash.count(now_ms));
    var it = hash.iterator(now_ms);
    while (it.next()) |entry| try call.reply.text(entry.name);
}

/// HVALS key
fn hvals(call: *Call) !void {
    const hash = try read(call) orelse return call.reply.array(0);
    const now_ms = call.storage.expiryMs();
    try call.reply.array(hash.count(now_ms));
    var it = hash.iterator(now_ms);
    while (it.next()) |entry| try call.reply.text(entry.field.data);
}

/// HLEN key
fn hlen(call: *Call) !void {
    const hash = try read(call) orelse return call.reply.integer(0);
    try call.reply.integer(hash.count(call.storage.expiryMs()));
}

/// HSTRLEN key field
fn hstrlen(call: *Call) !void {
    const field = get(call, try read(call), call.words[2]);
    try call.reply.integer(if (field) |found| found.data.len else 0);
}

/// HEXISTS key field
fn hexists(call: *Call) !void {
    try call.reply.yes(get(call, try read(call), call.words[2]) != null);
}

/// HRANDFIELD key [count [WITHVALUES]]
fn hrandfield(call: *Call) !void {
    const has_count = call.words.len > 2;
    const count = if (has_count) try call.choiceCount(2) else 1;
    const with_values = call.is(3, "WITHVALUES");
    if (call.words.len > 4 or (call.words.len == 4 and !with_values)) return call.failSyntax();
    if (with_values) try call.refuseManyPairs(count);
    const hash = try read(call) orelse
        return if (has_count) call.reply.array(0) else call.reply.nothing();
    // Only a replica can find some that have expired, and has to leave them out
    const now_ms = call.storage.expiryMs();
    const present: ?[]const HashFields.Entry =
        if (hash.mayHaveExpired(now_ms)) try hash.list(call.arena, now_ms) else null;
    const end = if (present) |entries| entries.len else hash.storedCount();
    const places = try call.choosePlaces(end, count);
    // In RESP3 each field and its value are an array of two
    const is_paired = with_values and call.reply.is_resp3;
    const is_flat = with_values and !is_paired;
    if (has_count) try call.reply.array(if (is_flat) 2 * places.len else places.len);
    for (places) |place| {
        const entry = if (present) |entries| entries[place] else hash.at(place);
        if (is_paired) try call.reply.array(2);
        try call.reply.text(entry.name);
        if (with_values) try call.reply.text(entry.field.data);
    }
}

/// HDEL key field [field ...]
fn hdel(call: *Call) !void {
    const hash = try find(call) orelse return call.reply.integer(0);
    var removed: usize = 0;
    for (call.words[2..]) |name| {
        if (hash.remove(call.storage.allocator, name, call.storage.expiryMs())) removed += 1;
    }
    if (removed > 0) noteRemoval(call, hash);
    try call.reply.integer(removed);
}

/// HINCRBY key field increment
fn hincrby(call: *Call) !void {
    const increment = try call.integer(3);
    const field = get(call, try find(call), call.words[2]);
    const before = numbers.parseInt(i64, if (field) |found| found.data else "0") catch
        return call.fail("ERR hash value is not an integer", .{});
    const after = std.math.add(i64, before, increment) catch
        return call.fail("ERR increment or decrement would overflow", .{});
    const text = try std.fmt.allocPrint(call.arena, "{d}", .{after});
    _ = try putPairs(call, &.{ call.words[2], text }, .keep);
    noteChange(call, "hincrby");
    try call.reply.integer(after);
}

/// HINCRBYFLOAT key field increment
fn hincrbyfloat(call: *Call) !void {
    const increment = numbers.parseFloat(numbers.LongFloat, call.words[3]) catch
        return call.fail("ERR value is not a valid float", .{});
    if (!std.math.isFinite(increment)) return call.fail("ERR value is NaN or Infinity", .{});
    const field = get(call, try find(call), call.words[2]);
    const text_before = if (field) |found| found.data else "0";
    const before = numbers.parseFloat(numbers.LongFloat, text_before) catch
        return call.fail("ERR hash value is not a float", .{});
    const after = before + increment;
    if (!std.math.isFinite(after)) {
        return call.fail("ERR increment would produce NaN or Infinity", .{});
    }
    var buffer: [numbers.long_text_max]u8 = undefined;
    const text = numbers.formatLong(&buffer, after);
    _ = try putPairs(call, &.{ call.words[2], text }, .keep);
    noteChange(call, "hincrbyfloat");
    try call.reply.text(text);
}

/// HEXPIRE key seconds [NX | XX | GT | LT] FIELDS numfields field [field ...]
///
/// The reply says for each field: 1 if it will expire then, 0 if the option forbids it, 2 if the
/// time is over and the field is gone, and -2 if there is no such field.
fn hexpire(call: *Call) !void {
    try expireFields(call, .ex);
}

/// HPEXPIRE key milliseconds [NX | XX | GT | LT] FIELDS numfields field [field ...]
fn hpexpire(call: *Call) !void {
    try expireFields(call, .px);
}

/// HEXPIREAT key time [NX | XX | GT | LT] FIELDS numfields field [field ...]
fn hexpireat(call: *Call) !void {
    try expireFields(call, .exat);
}

/// HPEXPIREAT key time [NX | XX | GT | LT] FIELDS numfields field [field ...]
fn hpexpireat(call: *Call) !void {
    try expireFields(call, .pxat);
}

/// The options of `Storage.mayExpireAt`.
const Condition = enum(u8) { none = 0, nx = 1, xx = 2, gt = 4, lt = 8 };

fn expireFields(call: *Call, unit: Call.TimeUnit) !void {
    const expires_at = try parseExpiry(call, 2, unit);
    const condition: Condition = for ([_]Condition{ .nx, .xx, .gt, .lt }) |condition| {
        if (call.is(3, @tagName(condition))) break condition;
    } else .none;
    const names = try parseNames(call, if (condition == .none) 3 else 4);
    const hash = try find(call) orelse return replyWithSame(call, names.len, -2);
    const now_ms = call.storage.expiryMs();
    var expiring: usize = 0;
    var gone: usize = 0;
    try call.reply.array(names.len);
    for (names) |name| {
        const field = hash.get(name, now_ms) orelse {
            try call.reply.integer(-2);
            continue;
        };
        if (!Storage.mayExpireAt(field.expires_at, expires_at, @backingInt(condition))) {
            try call.reply.integer(0);
        } else if (expires_at <= now_ms) {
            assert(hash.remove(call.storage.allocator, name, now_ms));
            gone += 1;
            try call.reply.integer(2);
        } else {
            assert(try hash.expire(call.storage.allocator, name, expires_at, now_ms));
            expiring += 1;
            try call.reply.integer(1);
        }
    }
    // Redis names the events after HEXPIRE and HDEL, whichever of the commands it was
    if (expiring > 0) noteChange(call, "hexpire");
    if (gone > 0) noteRemoval(call, hash);
}

fn parseExpiry(call: *Call, index: usize, unit: Call.TimeUnit) !i64 {
    const value = try call.integer(index);
    if (value < 0) return call.fail("ERR invalid expire time, must be >= 0", .{});
    // Now is a time too, at which the fields are gone
    const expires_at = if (value > 0) try call.expiry(index, unit) else switch (unit) {
        .ex, .px => call.storage.nowMs(),
        .exat, .pxat => 0,
    };
    if (expires_at <= expires_at_max_ms) return expires_at;
    const name = try std.ascii.allocLowerString(call.arena, call.words[0]);
    return call.fail("ERR invalid expire time in '{s}' command", .{name});
}

/// The names after `FIELDS numfields`, which have to be all the rest of the command.
fn parseNames(call: *Call, index: usize) ![]const []const u8 {
    return parseFields(call, index, 1);
}

/// The same if each field has so many words.
fn parseFields(call: *Call, index: usize, words_count: usize) ![]const []const u8 {
    if (!call.is(index, "FIELDS") or index + 1 >= call.words.len) {
        const message = "ERR Mandatory argument FIELDS is missing or not at the right position";
        return call.fail(message, .{});
    }
    const count = try call.integerFrom(index + 1, 1, "Number of fields must be a positive integer");
    const words = call.words[index + 2 ..];
    if (words.len % words_count != 0 or words.len / words_count != count) {
        const message = "ERR The `numfields` parameter must match the number of arguments";
        return call.fail(message, .{});
    }
    return words;
}

fn replyWithSame(call: *Call, count: usize, value: i64) !void {
    try call.reply.array(count);
    for (0..count) |_| try call.reply.integer(value);
}

/// HPERSIST key FIELDS numfields field [field ...]
///
/// The reply says for each field: 1 if it does not expire any more, -1 if it did not before, and
/// -2 if there is no such field.
fn hpersist(call: *Call) !void {
    const names = try parseNames(call, 2);
    const hash = try find(call) orelse return replyWithSame(call, names.len, -2);
    try call.reply.array(names.len);
    var has_changed = false;
    // A name may come twice, so each one counts before the next is looked at
    for (names) |name| {
        const is_there = get(call, hash, name) != null;
        const is_persisted = try persist(call, hash, name);
        has_changed = has_changed or is_persisted;
        const answer: i64 = if (is_persisted) 1 else if (is_there) -1 else -2;
        try call.reply.integer(answer);
    }
    if (has_changed) noteChange(call, "hpersist");
}

/// Returns whether there is such a field that would have expired.
fn persist(call: *Call, hash: *HashFields, name: []const u8) !bool {
    const field = get(call, hash, name) orelse return false;
    if (field.expires_at == null) return false;
    return hash.expire(call.storage.allocator, name, null, call.storage.expiryMs());
}

/// HTTL key FIELDS numfields field [field ...]
///
/// The reply says for each field how many seconds it has left, where one that has begun counts, or
/// -1 if it does not expire, and -2 if there is no such field.
fn httl(call: *Call) !void {
    try replyWithExpiries(call, .ex);
}

/// HPTTL key FIELDS numfields field [field ...]
fn hpttl(call: *Call) !void {
    try replyWithExpiries(call, .px);
}

/// HEXPIRETIME key FIELDS numfields field [field ...]
fn hexpiretime(call: *Call) !void {
    try replyWithExpiries(call, .exat);
}

/// HPEXPIRETIME key FIELDS numfields field [field ...]
fn hpexpiretime(call: *Call) !void {
    try replyWithExpiries(call, .pxat);
}

fn replyWithExpiries(call: *Call, unit: Call.TimeUnit) !void {
    const names = try parseNames(call, 2);
    const hash = try read(call);
    const base_ms = switch (unit) {
        .ex, .px => call.storage.nowMs(),
        .exat, .pxat => 0,
    };
    try call.reply.array(names.len);
    for (names) |name| {
        const field = get(call, hash, name) orelse {
            try call.reply.integer(-2);
            continue;
        };
        const time_ms = if (field.expires_at) |expires_at| expires_at - base_ms else {
            try call.reply.integer(-1);
            continue;
        };
        try call.reply.integer(switch (unit) {
            .ex, .exat => @divFloor(time_ms + 999, 1000),
            .px, .pxat => time_ms,
        });
    }
}

/// HGETDEL key FIELDS numfields field [field ...]
fn hgetdel(call: *Call) !void {
    const names = try parseNames(call, 2);
    const hash = try find(call);
    try call.reply.array(names.len);
    var removed: usize = 0;
    for (names) |name| {
        try replyWithValue(call, get(call, hash, name));
        const fields = hash orelse continue;
        if (fields.remove(call.storage.allocator, name, call.storage.expiryMs())) removed += 1;
    }
    if (removed > 0) noteRemoval(call, hash.?);
}

const Options = struct {
    condition: enum { none, missing, exists } = .none,
    expiry: union(enum) { none, keep, persist, at_ms: i64 } = .none,
    /// Where FIELDS stands.
    end: usize,
};

/// The options in front of FIELDS.
fn parseOptions(call: *Call, kind: enum { get, set }) !Options {
    var options: Options = .{ .end = 2 };
    while (options.end < call.words.len and !call.is(options.end, "FIELDS")) : (options.end += 1) {
        const index = options.end;
        if (kind == .set and (call.is(index, "FNX") or call.is(index, "FXX"))) {
            if (options.condition != .none) {
                return call.fail("ERR Only one of FXX or FNX arguments can be specified", .{});
            }
            options.condition = if (call.is(index, "FNX")) .missing else .exists;
            continue;
        }
        const is_word = call.is(index, if (kind == .set) "KEEPTTL" else "PERSIST");
        const unit = Call.TimeUnit.parse(call.words[index]);
        if (!is_word and unit == null) return call.failSyntax();
        if (options.expiry != .none) {
            return call.fail("ERR Only one of EX, PX, EXAT, PXAT or {s} arguments can be " ++
                "specified", .{if (kind == .set) "KEEPTTL" else "PERSIST"});
        }
        if (unit) |found| {
            if (index + 1 == call.words.len) return call.failSyntax();
            options.expiry = .{ .at_ms = try parseExpiry(call, index + 1, found) };
            options.end += 1;
        } else {
            options.expiry = if (kind == .set) .keep else .persist;
        }
    }
    return options;
}

/// HGETEX key [EX seconds | PX milliseconds | EXAT time | PXAT time | PERSIST] FIELDS numfields
/// field [field ...]
fn hgetex(call: *Call) !void {
    const options = try parseOptions(call, .get);
    const names = try parseNames(call, options.end);
    const hash = try find(call) orelse {
        try call.reply.array(names.len);
        for (names) |_| try call.reply.nothing();
        return;
    };
    try call.reply.array(names.len);
    for (names) |name| try replyWithValue(call, get(call, hash, name));
    switch (options.expiry) {
        .none, .keep => {},
        .persist => {
            var has_changed = false;
            for (names) |name| has_changed = try persist(call, hash, name) or has_changed;
            if (has_changed) noteChange(call, "hpersist");
        },
        .at_ms => |expires_at| {
            const now_ms = call.storage.expiryMs();
            const is_over = expires_at <= now_ms;
            var changed: usize = 0;
            for (names) |name| changed += @intFromBool(if (is_over)
                hash.remove(call.storage.allocator, name, now_ms)
            else
                try hash.expire(call.storage.allocator, name, expires_at, now_ms));
            if (changed == 0) return;
            if (is_over) noteRemoval(call, hash) else noteChange(call, "hexpire");
        },
    }
}

/// HSETEX key [FNX | FXX] [EX seconds | PX milliseconds | EXAT time | PXAT time | KEEPTTL] FIELDS
/// numfields field value [field value ...]
fn hsetex(call: *Call) !void {
    const options = try parseOptions(call, .set);
    const pairs = try parseFields(call, options.end, 2);
    const hash = try find(call);
    if (options.condition != .none) {
        const is_wanted = options.condition == .exists;
        for (0..pairs.len / 2) |index| {
            const is_there = get(call, hash, pairs[2 * index]) != null;
            if (is_there != is_wanted) return call.reply.yes(false);
        }
    }
    switch (options.expiry) {
        .none, .persist => _ = try putPairs(call, pairs, .{ .at_ms = null }),
        .keep => _ = try putPairs(call, pairs, .keep),
        .at_ms => |expires_at| {
            if (expires_at <= call.storage.expiryMs()) {
                if (hash) |found| removeNames(call, found, pairs);
                return call.reply.yes(true);
            }
            _ = try putPairs(call, pairs, .{ .at_ms = expires_at });
        },
    }
    noteChange(call, "hset");
    if (options.expiry == .at_ms) noteChange(call, "hexpire");
    try call.reply.yes(true);
}

/// The fields of the pairs would be gone at once, so take away those that are there.
fn removeNames(call: *Call, hash: *HashFields, pairs: []const []const u8) void {
    var removed: usize = 0;
    for (0..pairs.len / 2) |index| {
        const name = pairs[2 * index];
        if (hash.remove(call.storage.allocator, name, call.storage.expiryMs())) removed += 1;
    }
    if (removed > 0) noteRemoval(call, hash);
}
