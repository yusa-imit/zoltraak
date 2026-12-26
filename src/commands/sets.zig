//! The commands for sets.
//!
//! A set that is a value of a database has a member: a command that takes the last one away
//! removes the key. Every key that a command names has to be a set or not there.

const std = @import("std");
const assert = std.debug.assert;
const memory = @import("../storage/memory.zig");
const Call = @import("call.zig").Call;
const Command = @import("call.zig").Command;
const SetMembers = @import("../storage/set_members.zig").SetMembers;

const Value = memory.Value;

/// A client that asks for more members than that, each as often as it likes, would only use up
/// the memory of the server.
const repeats_max = 1 << 24;

pub const commands = [_]struct { []const u8, Command }{
    .{ "SADD", sadd },
    .{ "SREM", srem },
    .{ "SMOVE", smove },
    .{ "SCARD", scard },
    .{ "SISMEMBER", sismember },
    .{ "SMISMEMBER", smismember },
    .{ "SMEMBERS", smembers },
    .{ "SPOP", spop },
    .{ "SRANDMEMBER", srandmember },
    .{ "SINTER", sinter },
    .{ "SUNION", sunion },
    .{ "SDIFF", sdiff },
    .{ "SINTERSTORE", sinterstore },
    .{ "SUNIONSTORE", sunionstore },
    .{ "SDIFFSTORE", sdiffstore },
    .{ "SINTERCARD", sintercard },
};

/// SADD key member [member ...]
fn sadd(call: *Call) !void {
    const gpa = call.storage.allocator;
    const set = try call.storage.findOrMakeSet(call.key());
    errdefer if (set.data.count() == 0) call.storage.destroyKey(call.key());
    const integers_max = call.storage.setIntegersMax();
    var added: usize = 0;
    for (call.words[2..]) |member| {
        if (try set.data.add(gpa, member, integers_max)) added += 1;
    }
    if (added > 0) call.noteChange(.set, "sadd", call.key());
    try call.reply.integer(added);
}

/// SREM key member [member ...]
fn srem(call: *Call) !void {
    const set = try call.storage.find(call.key(), .set) orelse return call.reply.integer(0);
    var removed: usize = 0;
    for (call.words[2..]) |member| {
        if (set.data.remove(call.storage.allocator, member)) removed += 1;
    }
    if (removed > 0) {
        call.noteChange(.set, "srem", call.key());
        removeIfEmpty(call, call.key(), set);
    }
    try call.reply.integer(removed);
}

fn removeIfEmpty(call: *Call, key: []const u8, set: *const Value.SetValue) void {
    if (set.data.count() == 0) call.removeKey(key);
}

/// SMOVE source destination member
fn smove(call: *Call) !void {
    const gpa = call.storage.allocator;
    const source_key, const target_key, const member = call.words[1..4].*;
    const source = try call.storage.find(source_key, .set) orelse return call.reply.integer(0);
    _ = try call.storage.find(target_key, .set);
    if (!source.data.contains(member)) return call.reply.integer(0);
    // Into the same set: nothing changes
    if (std.mem.eql(u8, source_key, target_key)) return call.reply.integer(1);

    // The new set first, because without memory for it the member has to stay where it is
    const target = try call.storage.findOrMakeSet(target_key);
    errdefer if (target.data.count() == 0) call.storage.destroyKey(target_key);
    const is_new = try target.data.add(gpa, member, call.storage.setIntegersMax());
    // A new key may have moved the other values
    const source_now = (try call.storage.find(source_key, .set)).?;
    const is_removed = source_now.data.remove(gpa, member);
    assert(is_removed);
    call.noteChange(.set, "srem", source_key);
    removeIfEmpty(call, source_key, source_now);
    if (is_new) call.noteChange(.set, "sadd", target_key);
    try call.reply.integer(1);
}

/// SCARD key
fn scard(call: *Call) !void {
    const set = try call.storage.find(call.key(), .set) orelse return call.reply.integer(0);
    try call.reply.integer(set.data.count());
}

/// SISMEMBER key member
fn sismember(call: *Call) !void {
    const set = try call.storage.find(call.key(), .set) orelse return call.reply.integer(0);
    try call.reply.yes(set.data.contains(call.words[2]));
}

/// SMISMEMBER key member [member ...]
fn smismember(call: *Call) !void {
    const set = try call.storage.find(call.key(), .set);
    const members = call.words[2..];
    try call.reply.array(members.len);
    for (members) |member| {
        try call.reply.yes(if (set) |present| present.data.contains(member) else false);
    }
}

/// SMEMBERS key
fn smembers(call: *Call) !void {
    const set = try call.storage.find(call.key(), .set) orelse return call.reply.set(0);
    try replyMembers(call, &set.data);
}

fn replyMembers(call: *Call, members: *const SetMembers) !void {
    try call.reply.set(members.count());
    var it = members.iterator();
    while (it.next()) |member| try call.reply.text(member);
}

/// SPOP key [count]
fn spop(call: *Call) !void {
    if (call.words.len > 3) return call.failSyntax();
    if (call.words.len == 2) {
        const set = try call.storage.find(call.key(), .set) orelse return call.reply.nothing();
        const places = try randomPlaces(call, set.data.count(), 1);
        const members = try set.data.copyAt(call.arena, places);
        take(call, set, members);
        return call.reply.text(members[0]);
    }
    const count = try call.count(2, "value is out of range, must be positive");
    const set = try call.storage.find(call.key(), .set) orelse return call.reply.set(0);
    if (count == 0) return call.reply.set(0);
    const members = if (count >= set.data.count())
        try set.data.copyAll(call.arena)
    else
        try set.data.copyAt(call.arena, try randomPlaces(call, set.data.count(), count));
    take(call, set, members);
    try call.reply.set(members.len);
    try call.reply.texts(members);
}

fn take(call: *Call, set: *Value.SetValue, members: []const []const u8) void {
    for (members) |member| {
        const is_removed = set.data.remove(call.storage.allocator, member);
        assert(is_removed);
    }
    call.noteChange(.set, "spop", call.key());
    removeIfEmpty(call, call.key(), set);
}

/// `count` different numbers below `end`.
fn randomPlaces(call: *Call, end: usize, count: usize) ![]const usize {
    assert(count <= end);
    var source: std.Random.IoSource = .{ .io = call.storage.io };
    const random = source.interface();
    // Every choice is as likely as any other, and takes one random number for each place
    var places: std.AutoArrayHashMapUnmanaged(usize, void) = .empty;
    try places.ensureTotalCapacity(call.arena, count);
    for (end - count..end) |last| {
        const place = random.uintAtMost(usize, last);
        const is_taken = places.contains(place);
        places.putAssumeCapacityNoClobber(if (is_taken) last else place, {});
    }
    return places.keys();
}

/// SRANDMEMBER key [count]
fn srandmember(call: *Call) !void {
    if (call.words.len > 3) return call.failSyntax();
    if (call.words.len == 2) {
        const set = try call.storage.find(call.key(), .set) orelse return call.reply.nothing();
        const places = try randomPlaces(call, set.data.count(), 1);
        var digits: SetMembers.Digits = undefined;
        return call.reply.text(set.data.at(places[0], &digits));
    }
    const count = try call.integer(2);
    if (count < -repeats_max) return call.fail("ERR value is out of range", .{});
    const set = try call.storage.find(call.key(), .set) orelse return call.reply.array(0);
    // This is an array in RESP3 too, because a member can be there more than once
    if (count < 0) return replyWithRepeats(call, &set.data, @intCast(-count));
    const count_max: usize = @min(@as(usize, @intCast(count)), set.data.count());
    try call.reply.array(count_max);
    var digits: SetMembers.Digits = undefined;
    for (try randomPlaces(call, set.data.count(), count_max)) |place| {
        try call.reply.text(set.data.at(place, &digits));
    }
}

fn replyWithRepeats(call: *Call, members: *const SetMembers, count: usize) !void {
    var source: std.Random.IoSource = .{ .io = call.storage.io };
    const random = source.interface();
    var digits: SetMembers.Digits = undefined;
    try call.reply.array(count);
    for (0..count) |_| {
        const place = random.uintLessThan(usize, members.count());
        try call.reply.text(members.at(place, &digits));
    }
}

const Operation = enum { inter, @"union", diff };

/// SINTER key [key ...]
fn sinter(call: *Call) !void {
    try replyMembers(call, &(try combine(call, .inter, call.words[1..])));
}

/// SUNION key [key ...]
fn sunion(call: *Call) !void {
    try replyMembers(call, &(try combine(call, .@"union", call.words[1..])));
}

/// SDIFF key [key ...]
fn sdiff(call: *Call) !void {
    try replyMembers(call, &(try combine(call, .diff, call.words[1..])));
}

/// SINTERSTORE destination key [key ...]
fn sinterstore(call: *Call) !void {
    try store(call, .inter, "sinterstore");
}

/// SUNIONSTORE destination key [key ...]
fn sunionstore(call: *Call) !void {
    try store(call, .@"union", "sunionstore");
}

/// SDIFFSTORE destination key [key ...]
fn sdiffstore(call: *Call) !void {
    try store(call, .diff, "sdiffstore");
}

/// The result takes the place of whatever the destination was, also if it is empty.
fn store(call: *Call, operation: Operation, event: []const u8) !void {
    const result = try combine(call, operation, call.words[2..]);
    if (result.count() > 0) {
        const gpa = call.storage.allocator;
        var members = try result.clone(gpa);
        errdefer members.deinit(gpa);
        try call.storage.put(call.key(), .{ .set = .{ .data = members, .expires_at = null } });
        call.noteChange(.set, event, call.key());
    } else if (call.storage.exists(call.key())) {
        call.removeKey(call.key());
    }
    try call.reply.integer(result.count());
}

/// SINTERCARD numkeys key [key ...] [LIMIT limit]
fn sintercard(call: *Call) !void {
    const count = try call.integerFrom(1, 1, "numkeys should be greater than 0");
    const rest = call.words[2..];
    if (count > rest.len) {
        return call.fail("ERR Number of keys can't be greater than number of args", .{});
    }
    var limit: usize = 0;
    var index = 2 + count;
    while (index < call.words.len) : (index += 2) {
        if (!call.is(index, "LIMIT") or index + 1 == call.words.len) return call.failSyntax();
        limit = try call.count(index + 1, "LIMIT can't be negative");
    }
    const result = try combine(call, .inter, rest[0..count]);
    try call.reply.integer(if (limit == 0) result.count() else @min(limit, result.count()));
}

/// The result of an operation on sets, allocated with the arena. A key that is not there is a set
/// without members.
fn combine(call: *Call, operation: Operation, keys: []const []const u8) !SetMembers {
    const sets = try call.arena.alloc(?*const SetMembers, keys.len);
    for (sets, keys) |*set, key| {
        const value = try call.storage.find(key, .set);
        set.* = if (value) |present| &present.data else null;
    }
    // Looking for a key can have removed one that had expired, and moved nothing
    const integers_max = call.storage.setIntegersMax();
    var result: SetMembers = .init(call.arena);
    switch (operation) {
        .@"union" => for (sets) |set| {
            var it = (set orelse continue).iterator();
            while (it.next()) |member| _ = try result.add(call.arena, member, integers_max);
        },
        .diff => {
            var it = (sets[0] orelse return result).iterator();
            while (it.next()) |member| {
                const is_elsewhere = for (sets[1..]) |set| {
                    if (set) |other| if (other.contains(member)) break true;
                } else false;
                if (!is_elsewhere) _ = try result.add(call.arena, member, integers_max);
            }
        },
        .inter => {
            var smallest = sets[0] orelse return result;
            for (sets[1..]) |set| {
                const other = set orelse return result;
                if (other.count() < smallest.count()) smallest = other;
            }
            var it = smallest.iterator();
            while (it.next()) |member| {
                const is_in_all = for (sets) |set| {
                    if (!set.?.contains(member)) break false;
                } else true;
                if (is_in_all) _ = try result.add(call.arena, member, integers_max);
            }
        },
    }
    return result;
}
