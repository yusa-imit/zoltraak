//! The commands for lists.
//!
//! A list that is a value of a database has an element: a command that takes the last one away
//! removes the key. Every key that a command names has to be a list or not there. Only a command
//! that has waited goes on waiting for a key that became something else.

const std = @import("std");
const command_turn = @import("../storage/command_turn.zig");
const memory = @import("../storage/memory.zig");
const numbers = @import("../utils/numbers.zig");
const Call = @import("call.zig").Call;
const Command = @import("call.zig").Command;
const End = @import("../storage/list_elements.zig").End;

const Value = memory.Value;
const Wait = command_turn.Wait;

pub const commands = [_]struct { []const u8, Command }{
    .{ "LPUSH", lpush },
    .{ "RPUSH", rpush },
    .{ "LPUSHX", lpushx },
    .{ "RPUSHX", rpushx },
    .{ "LINSERT", linsert },
    .{ "LSET", lset },
    .{ "LLEN", llen },
    .{ "LINDEX", lindex },
    .{ "LRANGE", lrange },
    .{ "LPOS", lpos },
    .{ "LTRIM", ltrim },
    .{ "LREM", lrem },
    .{ "LPOP", lpop },
    .{ "RPOP", rpop },
    .{ "LMOVE", lmove },
    .{ "RPOPLPUSH", rpoplpush },
    .{ "LMPOP", lmpop },
    .{ "BLPOP", blpop },
    .{ "BRPOP", brpop },
    .{ "BLMOVE", blmove },
    .{ "BRPOPLPUSH", brpoplpush },
    .{ "BLMPOP", blmpop },
};

/// LPUSH key element [element ...]
fn lpush(call: *Call) !void {
    try pushAll(call, .head);
}

/// RPUSH key element [element ...]
fn rpush(call: *Call) !void {
    try pushAll(call, .tail);
}

fn pushAll(call: *Call, end: End) !void {
    const list = try call.storage.findOrMakeList(call.key());
    errdefer if (list.data.count() == 0) call.storage.destroyKey(call.key());
    for (call.words[2..]) |element| {
        try list.data.push(call.storage.allocator, end, element);
    }
    notePush(call, call.key(), end);
    try call.reply.integer(list.data.count());
}

fn notePush(call: *Call, key: []const u8, end: End) void {
    call.noteChange(.list, if (end == .head) "lpush" else "rpush", key);
}

/// LPUSHX key element [element ...]
fn lpushx(call: *Call) !void {
    if (try call.storage.find(call.key(), .list) == null) return call.reply.integer(0);
    try pushAll(call, .head);
}

/// RPUSHX key element [element ...]
fn rpushx(call: *Call) !void {
    if (try call.storage.find(call.key(), .list) == null) return call.reply.integer(0);
    try pushAll(call, .tail);
}

/// LINSERT key BEFORE|AFTER pivot element
fn linsert(call: *Call) !void {
    const is_after = call.is(2, "AFTER");
    if (!is_after and !call.is(2, "BEFORE")) return call.failSyntax();
    const list = try call.storage.find(call.key(), .list) orelse return call.reply.integer(0);
    const pivot, const element = call.words[3..5].*;
    const place = for (0..list.data.count()) |index| {
        if (std.mem.eql(u8, list.data.at(index), pivot)) break index;
    } else return call.reply.integer(-1);
    try list.data.insert(call.storage.allocator, place + @intFromBool(is_after), element);
    call.noteChange(.list, "linsert", call.key());
    try call.reply.integer(list.data.count());
}

/// LSET key index element
fn lset(call: *Call) !void {
    const list = try call.storage.find(call.key(), .list) orelse
        return call.fail("ERR no such key", .{});
    const place = list.data.place(try call.integer(2)) orelse
        return call.fail("ERR index out of range", .{});
    try list.data.replace(call.storage.allocator, place, call.words[3]);
    call.noteChange(.list, "lset", call.key());
    try call.reply.ok();
}

/// LLEN key
fn llen(call: *Call) !void {
    const list = try call.storage.find(call.key(), .list) orelse return call.reply.integer(0);
    try call.reply.integer(list.data.count());
}

/// LINDEX key index
fn lindex(call: *Call) !void {
    const list = try call.storage.find(call.key(), .list) orelse return call.reply.nothing();
    const place = list.data.place(try call.integer(2)) orelse return call.reply.nothing();
    try call.reply.text(list.data.at(place));
}

/// LRANGE key start stop
fn lrange(call: *Call) !void {
    const first = try call.integer(2);
    const last = try call.integer(3);
    const list = try call.storage.find(call.key(), .list) orelse return call.reply.array(0);
    const range = numbers.indexRange(first, last, list.data.count());
    try call.reply.array(range.end - range.start);
    for (range.start..range.end) |index| try call.reply.text(list.data.at(index));
}

/// LTRIM key start stop
fn ltrim(call: *Call) !void {
    const first = try call.integer(2);
    const last = try call.integer(3);
    const list = try call.storage.find(call.key(), .list) orelse return call.reply.ok();
    const range = numbers.indexRange(first, last, list.data.count());
    list.data.trim(call.storage.allocator, range.start, range.end);
    call.noteChange(.list, "ltrim", call.key());
    removeIfEmpty(call, call.key(), list);
    try call.reply.ok();
}

fn removeIfEmpty(call: *Call, key: []const u8, list: *const Value.ListValue) void {
    if (list.data.count() == 0) call.removeKey(key);
}

/// LREM key count element
fn lrem(call: *Call) !void {
    const count = try call.integer(2);
    const list = try call.storage.find(call.key(), .list) orelse return call.reply.integer(0);
    const from: End = if (count < 0) .tail else .head;
    const count_max = if (count == 0) std.math.maxInt(usize) else @abs(count);
    const gpa = call.storage.allocator;
    const removed = list.data.removeEqual(gpa, call.words[3], from, count_max);
    if (removed > 0) {
        call.noteChange(.list, "lrem", call.key());
        removeIfEmpty(call, call.key(), list);
    }
    try call.reply.integer(removed);
}

/// LPOS key element [RANK rank] [COUNT num-matches] [MAXLEN len]
fn lpos(call: *Call) !void {
    var rank: i64 = 1;
    var count: ?usize = null;
    var compared_max: usize = 0;
    var index: usize = 3;
    while (index < call.words.len) : (index += 2) {
        if (index + 1 == call.words.len) return call.failSyntax();
        if (call.is(index, "RANK")) {
            rank = try call.integer(index + 1);
            if (rank == 0) return call.fail("ERR RANK can't be zero: use 1 to start from " ++
                "the first match, 2 from the second ... or use negative to start from the " ++
                "end of the list", .{});
            if (rank == std.math.minInt(i64)) return call.fail("ERR value is out of range", .{});
        } else if (call.is(index, "COUNT")) {
            count = try call.count(index + 1, "COUNT can't be negative");
        } else if (call.is(index, "MAXLEN")) {
            compared_max = try call.count(index + 1, "MAXLEN can't be negative");
        } else return call.failSyntax();
    }
    const list = try call.storage.find(call.key(), .list) orelse
        return if (count == null) call.reply.nothing() else call.reply.array(0);

    // Zero stands for all
    const count_max = if (count == 0) std.math.maxInt(usize) else count orelse 1;
    const len = list.data.count();
    const steps = if (compared_max == 0) len else @min(len, compared_max);
    var skipped = @abs(rank) - 1;
    var places: std.ArrayList(usize) = .empty;
    for (0..steps) |step| {
        const place = if (rank > 0) step else len - 1 - step;
        if (!std.mem.eql(u8, list.data.at(place), call.words[2])) continue;
        if (skipped > 0) {
            skipped -= 1;
            continue;
        }
        try places.append(call.arena, place);
        if (places.items.len == count_max) break;
    }
    if (count != null) {
        try call.reply.array(places.items.len);
        for (places.items) |place| try call.reply.integer(place);
    } else if (places.items.len > 0) {
        try call.reply.integer(places.items[0]);
    } else try call.reply.nothing();
}

/// LPOP key [count]
fn lpop(call: *Call) !void {
    try popSome(call, .head);
}

/// RPOP key [count]
fn rpop(call: *Call) !void {
    try popSome(call, .tail);
}

fn popSome(call: *Call, end: End) !void {
    if (call.words.len > 3) {
        const name = if (end == .head) "lpop" else "rpop";
        return call.fail("ERR wrong number of arguments for '{s}' command", .{name});
    }
    const with_count = call.words.len == 3;
    const count = if (with_count)
        try call.count(2, "value is out of range, must be positive")
    else
        1;
    const list = try call.storage.find(call.key(), .list) orelse
        return if (with_count) call.reply.noArray() else call.reply.nothing();
    if (with_count) try call.reply.array(@min(count, list.data.count()));
    if (count > 0) try pop(call, call.key(), list, end, count);
}

/// Move up to `count` elements into the reply.
fn pop(
    call: *Call,
    key: []const u8,
    list: *Value.ListValue,
    end: End,
    count: usize,
) !void {
    const gpa = call.storage.allocator;
    for (0..@min(count, list.data.count())) |_| {
        const element = list.data.pop(end).?;
        defer gpa.free(element);
        try call.reply.text(element);
    }
    notePop(call, key, list, end);
}

fn notePop(call: *Call, key: []const u8, list: *const Value.ListValue, end: End) void {
    call.noteChange(.list, if (end == .head) "lpop" else "rpop", key);
    removeIfEmpty(call, key, list);
}

/// LMOVE source destination LEFT|RIGHT LEFT|RIGHT
fn lmove(call: *Call) !void {
    const from = try parseEnd(call, 3);
    const to = try parseEnd(call, 4);
    if (!try move(call, from, to)) try call.reply.nothing();
}

/// RPOPLPUSH source destination
fn rpoplpush(call: *Call) !void {
    if (!try move(call, .tail, .head)) try call.reply.nothing();
}

fn parseEnd(call: *Call, index: usize) !End {
    if (call.is(index, "LEFT")) return .head;
    if (call.is(index, "RIGHT")) return .tail;
    return call.failSyntax();
}

/// Move an element from the first key to the second one, and into the reply. Returns false if
/// there is none.
fn move(call: *Call, from: End, to: End) !bool {
    const source_key, const target_key = call.words[1..3].*;
    const source = try call.storage.find(source_key, .list) orelse return false;
    _ = try call.storage.find(target_key, .list);
    const place = if (from == .head) 0 else source.data.count() - 1;
    const element = try call.arena.dupe(u8, source.data.at(place));
    try call.reply.text(element);

    // First into the other list, because without memory for that the element has to stay
    if (std.mem.eql(u8, source_key, target_key)) {
        call.storage.allocator.free(source.data.pop(from).?);
        try source.data.push(call.storage.allocator, to, element);
        notePush(call, target_key, to);
        notePop(call, source_key, source, from);
        return true;
    }
    const target = try call.storage.findOrMakeList(target_key);
    errdefer if (target.data.count() == 0) call.storage.destroyKey(target_key);
    try target.data.push(call.storage.allocator, to, element);
    notePush(call, target_key, to);
    // A new key may have moved the other values
    const source_now = (try call.storage.find(source_key, .list)).?;
    call.storage.allocator.free(source_now.data.pop(from).?);
    notePop(call, source_key, source_now, from);
    return true;
}

/// LMPOP numkeys key [key ...] LEFT|RIGHT [COUNT count]
fn lmpop(call: *Call) !void {
    const options = try parsePopOptions(call, 1);
    if (!try popFirst(call, options, false)) try call.reply.noArray();
}

const PopOptions = struct { keys: []const []const u8, end: End, count: usize };

/// `start` is where the number of keys is.
fn parsePopOptions(call: *Call, start: usize) !PopOptions {
    const keys_count = try call.integerFrom(start, 1, "numkeys should be greater than 0");
    const first = start + 1;
    if (keys_count >= call.words.len - first) return call.failSyntax();
    const end_index = first + keys_count;
    const end = try parseEnd(call, end_index);
    const option = end_index + 1;
    var count: usize = 1;
    if (option < call.words.len) {
        if (!call.is(option, "COUNT") or option + 1 == call.words.len) return call.failSyntax();
        count = try call.integerFrom(option + 1, 1, "count should be greater than 0");
        if (option + 2 < call.words.len) return call.failSyntax();
    }
    return .{ .keys = call.words[first..end_index], .end = end, .count = count };
}

/// Pop from the first list that is there. Returns false if there is none.
fn popFirst(call: *Call, options: PopOptions, has_waited: bool) !bool {
    for (options.keys) |key| {
        const list = try findToPop(call, key, has_waited) orelse continue;
        try call.reply.array(2);
        try call.reply.text(key);
        try call.reply.array(@min(options.count, list.data.count()));
        try pop(call, key, list, options.end, options.count);
        return true;
    }
    return false;
}

fn findToPop(call: *Call, key: []const u8, has_waited: bool) !?*Value.ListValue {
    return call.storage.find(key, .list) catch |err| if (has_waited) null else err;
}

/// BLPOP key [key ...] timeout
fn blpop(call: *Call) !void {
    try waitToPop(call, .head);
}

/// BRPOP key [key ...] timeout
fn brpop(call: *Call) !void {
    try waitToPop(call, .tail);
}

fn waitToPop(call: *Call, end: End) !void {
    const last = call.words.len - 1;
    const timeout_ms = try call.timeout(last);
    const keys = call.words[1..last];
    var wait = Wait.init(call.storage, keys, timeout_ms);
    defer wait.deinit();
    while (true) {
        for (keys) |key| {
            const list = try findToPop(call, key, wait.hasWaited()) orelse continue;
            try call.reply.array(2);
            try call.reply.text(key);
            return pop(call, key, list, end, 1);
        }
        if (!try waitAgain(call, &wait)) return call.reply.noArray();
    }
}

/// Wait until it is worth to look again. Returns false if the time is over.
fn waitAgain(call: *Call, wait: *Wait) !bool {
    return switch (try wait.next()) {
        .changed => true,
        .timed_out => false,
        .unblocked => call.fail("{s}", .{command_turn.unblocked_message}),
    };
}

/// BLMOVE source destination LEFT|RIGHT LEFT|RIGHT timeout
fn blmove(call: *Call) !void {
    const from = try parseEnd(call, 3);
    const to = try parseEnd(call, 4);
    try waitToMove(call, from, to, try call.timeout(5));
}

/// BRPOPLPUSH source destination timeout
fn brpoplpush(call: *Call) !void {
    try waitToMove(call, .tail, .head, try call.timeout(3));
}

fn waitToMove(call: *Call, from: End, to: End, timeout_ms: u64) !void {
    var wait = Wait.init(call.storage, call.words[1..2], timeout_ms);
    defer wait.deinit();
    while (true) {
        const is_there = try findToPop(call, call.key(), wait.hasWaited()) != null;
        if (is_there and try move(call, from, to)) return;
        if (!try waitAgain(call, &wait)) return call.reply.nothing();
    }
}

/// BLMPOP timeout numkeys key [key ...] LEFT|RIGHT [COUNT count]
fn blmpop(call: *Call) !void {
    const options = try parsePopOptions(call, 2);
    const timeout_ms = try call.timeout(1);
    var wait = Wait.init(call.storage, options.keys, timeout_ms);
    defer wait.deinit();
    while (true) {
        if (try popFirst(call, options, wait.hasWaited())) return;
        if (!try waitAgain(call, &wait)) return call.reply.noArray();
    }
}
