//! The commands for keys whose values may be of any type.

const std = @import("std");
const glob = @import("../utils/glob.zig");
const memory = @import("../storage/memory.zig");
const numbers = @import("../utils/numbers.zig");
const system_heap = @import("../utils/system_heap.zig");
const value_codec = @import("../storage/value_codec.zig");
const Call = @import("call.zig").Call;
const Command = @import("call.zig").Command;

const Storage = memory.Storage;
const Value = memory.Value;

pub const commands = [_]struct { []const u8, Command }{
    .{ "DEL", del },
    .{ "UNLINK", unlink },
    .{ "EXISTS", countKeys },
    .{ "TOUCH", countKeys },
    .{ "TYPE", typeOf },
    .{ "KEYS", keys },
    .{ "RANDOMKEY", randomkey },
    .{ "DBSIZE", dbsize },
    .{ "FLUSHDB", flushdb },
    .{ "FLUSHALL", flushall },
    .{ "RENAME", rename },
    .{ "RENAMENX", renamenx },
    .{ "MOVE", move },
    .{ "COPY", copy },
    .{ "DUMP", dump },
    .{ "RESTORE", restore },
    .{ "TTL", ttl },
    .{ "PTTL", pttl },
    .{ "EXPIRETIME", expiretime },
    .{ "PEXPIRETIME", pexpiretime },
    .{ "EXPIRE", expire },
    .{ "PEXPIRE", pexpire },
    .{ "EXPIREAT", expireat },
    .{ "PEXPIREAT", pexpireat },
    .{ "PERSIST", persist },
};

/// DEL key [key ...]
fn del(call: *Call) !void {
    try delete(call, call.storage.config.isOn("lazyfree-lazy-user-del"));
}

/// UNLINK key [key ...]
fn unlink(call: *Call) !void {
    try delete(call, true);
}

fn delete(call: *Call, is_lazy: bool) !void {
    var deleted: usize = 0;
    for (call.words[1..]) |key| {
        if (!call.storage.data.contains(key)) continue;
        if (is_lazy) call.storage.destroyKeyLater(key) else call.storage.destroyKey(key);
        call.noteChange(.generic, "del", key);
        deleted += 1;
    }
    try call.reply.integer(deleted);
}

/// EXISTS key [key ...]
/// TOUCH key [key ...]
///
/// A key counts as often as it is there.
fn countKeys(call: *Call) !void {
    var count: usize = 0;
    for (call.words[1..]) |key| count += @intFromBool(call.storage.readAny(key) != null);
    try call.reply.integer(count);
}

/// TYPE key
fn typeOf(call: *Call) !void {
    const value = call.storage.readAny(call.key());
    try call.reply.word(if (value) |found| typeName(found) else "none");
}

pub fn typeName(value: *const Value) []const u8 {
    return switch (value.*) {
        .string, .hyperloglog => "string",
        .list => "list",
        .set => "set",
        .hash => "hash",
        .sorted_set => "zset",
        .stream => "stream",
        .json => "ReJSON-RL",
        .timeseries => "TSDB-TYPE",
        .bloom => "BloomFilter",
        .cuckoo => "CuckooFilter",
        .count_min_sketch => "CMSSketch",
        .top_k => "TopK",
        .t_digest => "TDigest",
        .vector_set => "VectorSet",
    };
}

/// KEYS pattern
fn keys(call: *Call) !void {
    const now_ms = call.storage.nowMs();
    var found = std.ArrayList([]const u8).empty;
    var it = call.storage.data.iterator();
    while (it.next()) |entry| {
        const key = entry.key_ptr.*;
        if (entry.value_ptr.isExpired(now_ms)) continue;
        if (glob.matchGlob(call.words[1], key)) try found.append(call.arena, key);
    }
    try call.reply.array(found.items.len);
    for (found.items) |key| try call.reply.text(key);
}

/// RANDOMKEY
fn randomkey(call: *Call) !void {
    if (try chooseKey(call)) |key| try call.reply.text(key) else try call.reply.nothing();
}

/// Any key that has not expired, or null if there is none.
fn chooseKey(call: *Call) !?[]const u8 {
    const now_ms = call.storage.nowMs();
    const places = &call.storage.data.map.places;
    if (places.count() == 0) return null;
    var source: std.Random.IoSource = .{ .io = call.storage.io };
    const random = source.interface();
    var it = places.iterator();
    // Look at any place until one has a key, so that all are as likely
    for (0..100) |_| {
        const index = random.uintLessThan(u32, places.capacity());
        it.index = index;
        const place = it.next() orelse continue;
        const has_expired = place.value_ptr.slot.value.isExpired(now_ms);
        if (it.index == index + 1 and !has_expired) return place.key_ptr.*;
    }
    // There are few. Take the next one behind any place
    it.index = random.uintLessThan(u32, places.capacity());
    for (0..2) |_| {
        while (it.next()) |place| {
            if (!place.value_ptr.slot.value.isExpired(now_ms)) return place.key_ptr.*;
        }
        it.index = 0;
    }
    return null;
}

/// DBSIZE
fn dbsize(call: *Call) !void {
    try call.reply.integer(call.storage.dbSize());
}

/// FLUSHDB [ASYNC | SYNC]
fn flushdb(call: *Call) !void {
    const is_lazy = try parseFlush(call);
    call.storage.destroyAll(if (is_lazy) .later else .now);
    if (!is_lazy) system_heap.giveBack();
    call.has_changed = true;
    try call.reply.ok();
}

/// FLUSHALL [ASYNC | SYNC]
fn flushall(call: *Call) !void {
    const is_lazy = try parseFlush(call);
    for (call.databases) |*storage| storage.destroyAll(if (is_lazy) .later else .now);
    if (!is_lazy) system_heap.giveBack();
    call.has_changed = true;
    try call.reply.ok();
}

/// Returns whether the memory is freed by another thread.
fn parseFlush(call: *Call) !bool {
    if (call.words.len == 1) return call.storage.config.isOn("lazyfree-lazy-user-flush");
    if (call.words.len > 2) return call.failSyntax();
    if (call.is(1, "SYNC")) return false;
    return if (call.is(1, "ASYNC")) true else call.failSyntax();
}

/// RENAME key newkey
fn rename(call: *Call) !void {
    if (!call.storage.data.contains(call.key())) return call.fail("ERR no such key", .{});
    if (!std.mem.eql(u8, call.key(), call.words[2])) try give(call, call.words[2]);
    try call.reply.ok();
}

/// RENAMENX key newkey
fn renamenx(call: *Call) !void {
    if (!call.storage.data.contains(call.key())) return call.fail("ERR no such key", .{});
    const is_free = !call.storage.data.contains(call.words[2]);
    if (is_free) try give(call, call.words[2]);
    try call.reply.yes(is_free);
}

fn give(call: *Call, new_key: []const u8) !void {
    try call.storage.moveKey(call.key(), call.storage, new_key);
    call.noteChange(.generic, "rename_from", call.key());
    call.noteChange(.generic, "rename_to", new_key);
}

/// MOVE key db
fn move(call: *Call) !void {
    const target = try call.database(2);
    if (target == call.storage) return call.fail(same_object_message, .{});
    const key = call.key();
    const is_possible = call.storage.data.contains(key) and !target.data.contains(key);
    if (is_possible) {
        try call.storage.moveKey(key, target, key);
        call.noteChange(.generic, "move_from", key);
        target.noteChange(key);
        target.notify(.generic, "move_to", key);
    }
    try call.reply.yes(is_possible);
}

const same_object_message = "ERR source and destination objects are the same";

/// COPY source destination [DB destination-db] [REPLACE]
fn copy(call: *Call) !void {
    var target = call.storage;
    var may_replace = false;
    var index: usize = 3;
    while (index < call.words.len) : (index += 1) {
        if (call.is(index, "REPLACE")) {
            may_replace = true;
        } else if (call.is(index, "DB") and index + 1 < call.words.len) {
            index += 1;
            target = try call.database(index);
        } else return call.failSyntax();
    }
    const new_key = call.words[2];
    if (target == call.storage and std.mem.eql(u8, call.key(), new_key)) {
        return call.fail(same_object_message, .{});
    }
    const value = call.storage.readAny(call.key()) orelse return call.reply.integer(0);
    if (!may_replace and target.data.contains(new_key)) return call.reply.integer(0);
    var new_value = try value_codec.copy(target.allocator, value, call.storage.nowMs(), .{
        .expires_at = value.getExpiration(),
        .integers_max = target.setIntegersMax(),
    });
    errdefer new_value.deinit(target.allocator);
    target.destroyKey(new_key);
    try target.put(new_key, new_value);
    call.has_changed = true;
    target.noteChange(new_key);
    target.notify(.generic, "copy_to", new_key);
    try call.reply.integer(1);
}

/// DUMP key
fn dump(call: *Call) !void {
    const value = call.storage.readAny(call.key()) orelse return call.reply.nothing();
    try call.reply.text(try value_codec.dump(call.arena, value, call.storage.nowMs()));
}

/// RESTORE key ttl serialized-value [REPLACE] [ABSTTL] [IDLETIME seconds] [FREQ frequency]
fn restore(call: *Call) !void {
    const options = try parseRestore(call);
    const key = call.key();
    const has_key = call.storage.data.contains(key);
    if (has_key and !options.may_replace) {
        return call.fail("BUSYKEY Target key name already exists.", .{});
    }
    const time = try call.integer(2);
    if (time < 0) return call.fail("ERR Invalid TTL value, must be >= 0", .{});
    var opened = value_codec.openDump(call.words[3]) orelse
        return call.fail("ERR DUMP payload version or checksum are wrong", .{});
    const now_ms = call.storage.nowMs();
    const expires_at = if (options.is_absolute) time else time +| now_ms;
    const gpa = call.storage.allocator;
    var value = value_codec.read(&opened.reader, opened.type, gpa, .{
        .expires_at = if (time == 0) null else expires_at,
        .integers_max = call.storage.setIntegersMax(),
    }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return call.fail("ERR Bad data format", .{}),
    } orelse return call.fail("ERR Bad data format", .{});
    errdefer value.deinit(gpa);
    if (value.isExpired(now_ms)) {
        value.deinit(gpa);
        if (has_key) call.removeKey(key);
        return call.reply.ok();
    }
    call.storage.destroyKey(key);
    try call.storage.put(key, value);
    const use = call.storage.data.map.useOf(key).?;
    const limits = &call.storage.config.limits;
    if (limits.policy.countsUses()) {
        use.frequency = options.frequency orelse use.frequency;
    } else if (options.idle_s) |idle_s| {
        use.setIdleTime(idle_s *| 1000, now_ms);
    }
    call.noteChange(.generic, "restore", key);
    try call.reply.ok();
}

const RestoreOptions = struct {
    may_replace: bool = false,
    is_absolute: bool = false,
    idle_s: ?i64 = null,
    frequency: ?u8 = null,
};

fn parseRestore(call: *Call) !RestoreOptions {
    var options: RestoreOptions = .{};
    var index: usize = 4;
    while (index < call.words.len) : (index += 1) {
        if (call.is(index, "REPLACE")) {
            options.may_replace = true;
        } else if (call.is(index, "ABSTTL")) {
            options.is_absolute = true;
        } else if (call.is(index, "IDLETIME") and index + 1 < call.words.len) {
            index += 1;
            const message = "ERR Invalid IDLETIME value, must be >= 0";
            options.idle_s = try call.integer(index);
            if (options.idle_s.? < 0) return call.fail(message, .{});
        } else if (call.is(index, "FREQ") and index + 1 < call.words.len) {
            index += 1;
            const frequency = try call.integer(index);
            const message = "ERR Invalid FREQ value, must be >= 0 and <= 255";
            if (frequency < 0 or frequency > 255) return call.fail(message, .{});
            options.frequency = @intCast(frequency);
        } else return call.failSyntax();
    }
    return options;
}

/// TTL key
///
/// Half a second counts as a whole one. -1 is for a key that does not expire, -2 for none.
fn ttl(call: *Call) !void {
    try replyWithExpiry(call, .ex);
}

/// PTTL key
fn pttl(call: *Call) !void {
    try replyWithExpiry(call, .px);
}

/// EXPIRETIME key
fn expiretime(call: *Call) !void {
    try replyWithExpiry(call, .exat);
}

/// PEXPIRETIME key
fn pexpiretime(call: *Call) !void {
    try replyWithExpiry(call, .pxat);
}

fn replyWithExpiry(call: *Call, unit: Call.TimeUnit) !void {
    const value = call.storage.readAny(call.key()) orelse return call.reply.integer(-2);
    const expires_at = value.getExpiration() orelse return call.reply.integer(-1);
    const now_ms = call.storage.nowMs();
    const time_ms = switch (unit) {
        // A replica keeps what has expired until its primary says so
        .ex, .px => @max(expires_at - now_ms, 0),
        .exat, .pxat => expires_at,
    };
    try call.reply.integer(switch (unit) {
        .ex, .exat => @divFloor(time_ms +| 500, 1000),
        .px, .pxat => time_ms,
    });
}

/// EXPIRE key seconds [NX | XX] [GT | LT]
fn expire(call: *Call) !void {
    try setExpiry(call, .ex);
}

/// PEXPIRE key milliseconds [NX | XX] [GT | LT]
fn pexpire(call: *Call) !void {
    try setExpiry(call, .px);
}

/// EXPIREAT key unix-time-seconds [NX | XX] [GT | LT]
fn expireat(call: *Call) !void {
    try setExpiry(call, .exat);
}

/// PEXPIREAT key unix-time-milliseconds [NX | XX] [GT | LT]
fn pexpireat(call: *Call) !void {
    try setExpiry(call, .pxat);
}

fn setExpiry(call: *Call, unit: Call.TimeUnit) !void {
    const options = try parseExpireOptions(call);
    const time = try call.integer(2);
    const now_ms = call.storage.nowMs();
    const base_ms = if (unit == .ex or unit == .px) now_ms else 0;
    const unit_ms: i64 = if (unit == .ex or unit == .exat) 1000 else 1;
    const expires_at = numbers.expiryMs(base_ms, time, unit_ms) catch {
        const name = try std.ascii.allocLowerString(call.arena, call.words[0]);
        return call.fail("ERR invalid expire time in '{s}' command", .{name});
    };
    const key = call.key();
    const value = call.storage.data.getPtr(key) orelse return call.reply.integer(0);
    if (!Storage.mayExpireAt(value.getExpiration(), expires_at, options)) {
        return call.reply.integer(0);
    }
    if (expires_at > now_ms) {
        value.setExpiration(expires_at);
        call.noteChange(.generic, "expire", key);
    } else call.removeKey(key);
    try call.reply.integer(1);
}

/// The bits that `Storage.mayExpireAt` takes.
fn parseExpireOptions(call: *Call) !u8 {
    var options: u8 = 0;
    for (3..call.words.len) |index| {
        options |= for ([_][]const u8{ "NX", "XX", "GT", "LT" }, 0..) |option, bit| {
            if (call.is(index, option)) break @as(u8, 1) << @intCast(bit);
        } else return call.fail("ERR Unsupported option {s}", .{call.words[index]});
    }
    const suffix = "options at the same time are not compatible";
    if (options & 1 != 0 and options != 1) {
        return call.fail("ERR NX and XX, GT or LT " ++ suffix, .{});
    }
    if (options & 12 == 12) return call.fail("ERR GT and LT " ++ suffix, .{});
    return options;
}

/// PERSIST key
fn persist(call: *Call) !void {
    const value = call.storage.data.getPtr(call.key()) orelse return call.reply.integer(0);
    const is_expiring = value.getExpiration() != null;
    if (is_expiring) {
        value.setExpiration(null);
        call.noteChange(.generic, "persist", call.key());
    }
    try call.reply.yes(is_expiring);
}
