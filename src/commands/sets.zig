//! The commands for sets.
//!
//! A set that is a value of a database has a member: a command that takes the last one away
//! removes the key. Every key that a command names has to be a set or not there.

const std = @import("std");
const assert = std.debug.assert;
const memory = @import("../storage/memory.zig");
const Allocator = std.mem.Allocator;
const Call = @import("call.zig").Call;
const Command = @import("call.zig").Command;
const SetMembers = @import("../storage/set_members.zig").SetMembers;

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
    const set = try call.storage.findOrMake(call.key(), .set);
    errdefer if (set.count() == 0) call.storage.destroyKey(call.key());
    const integers_max = call.storage.setIntegersMax();
    var added: usize = 0;
    for (call.words[2..]) |member| {
        if (try set.add(gpa, member, integers_max)) added += 1;
    }
    if (added > 0) call.noteChange(.set, "sadd", call.key());
    try call.reply.integer(added);
}

/// SREM key member [member ...]
fn srem(call: *Call) !void {
    const set = try call.storage.find(call.key(), .set) orelse return call.reply.integer(0);
    var removed: usize = 0;
    for (call.words[2..]) |member| {
        if (set.remove(call.storage.allocator, member)) removed += 1;
    }
    if (removed > 0) {
        call.noteChange(.set, "srem", call.key());
        removeIfEmpty(call, call.key(), set);
    }
    try call.reply.integer(removed);
}

fn removeIfEmpty(call: *Call, key: []const u8, set: *const SetMembers) void {
    if (set.count() == 0) call.removeKey(key);
}

/// SMOVE source destination member
fn smove(call: *Call) !void {
    const gpa = call.storage.allocator;
    const source_key, const target_key, const member = call.words[1..4].*;
    const source = try call.storage.find(source_key, .set) orelse return call.reply.integer(0);
    _ = try call.storage.find(target_key, .set);
    if (!source.contains(member)) return call.reply.integer(0);
    // Into the same set: nothing changes
    if (std.mem.eql(u8, source_key, target_key)) return call.reply.integer(1);

    // The new set first, because without memory for it the member has to stay where it is
    const target = try call.storage.findOrMake(target_key, .set);
    errdefer if (target.count() == 0) call.storage.destroyKey(target_key);
    const is_new = try target.add(gpa, member, call.storage.setIntegersMax());
    const is_removed = source.remove(gpa, member);
    assert(is_removed);
    call.noteChange(.set, "srem", source_key);
    removeIfEmpty(call, source_key, source);
    if (is_new) call.noteChange(.set, "sadd", target_key);
    try call.reply.integer(1);
}

/// SCARD key
fn scard(call: *Call) !void {
    const set = try call.storage.read(call.key(), .set) orelse return call.reply.integer(0);
    try call.reply.integer(set.count());
}

/// SISMEMBER key member
fn sismember(call: *Call) !void {
    const set = try call.storage.read(call.key(), .set) orelse return call.reply.integer(0);
    try call.reply.yes(set.contains(call.words[2]));
}

/// SMISMEMBER key member [member ...]
fn smismember(call: *Call) !void {
    const set = try call.storage.read(call.key(), .set);
    const members = call.words[2..];
    try call.reply.array(members.len);
    for (members) |member| {
        try call.reply.yes(if (set) |present| present.contains(member) else false);
    }
}

/// SMEMBERS key
fn smembers(call: *Call) !void {
    const set = try call.storage.read(call.key(), .set) orelse return call.reply.set(0);
    try replyMembers(call, set);
}

fn replyMembers(call: *Call, members: *const SetMembers) !void {
    try call.reply.set(members.count());
    var it = members.iterator();
    while (it.next()) |member| try call.reply.text(member);
}

fn replyTexts(call: *Call, members: []const []const u8) !void {
    try call.reply.set(members.len);
    for (members) |member| try call.reply.text(member);
}

/// SPOP key [count]
fn spop(call: *Call) !void {
    if (call.words.len > 3) return call.failSyntax();
    if (call.words.len == 2) {
        const set = try call.storage.find(call.key(), .set) orelse return call.reply.nothing();
        const places = try call.randomPlaces(set.count(), 1);
        const members = try set.copyAt(call.arena, places);
        try take(call, set, members);
        return call.reply.text(members[0]);
    }
    const count = try call.count(2, "value is out of range, must be positive");
    const set = try call.storage.find(call.key(), .set) orelse return call.reply.set(0);
    if (count == 0) return call.reply.set(0);
    const members = if (count >= set.count())
        try set.copyAll(call.arena)
    else
        try set.copyAt(call.arena, try call.randomPlaces(set.count(), count));
    try take(call, set, members);
    try call.reply.set(members.len);
    try call.reply.texts(members);
}

/// Another server would choose others, and is told which ones they were.
fn take(call: *Call, set: *SetMembers, members: []const []const u8) !void {
    const removal = &.{ "SREM", call.key() };
    call.passOn(try std.mem.concat(call.arena, []const u8, &.{ removal, members }));
    for (members) |member| {
        const is_removed = set.remove(call.storage.allocator, member);
        assert(is_removed);
    }
    call.noteChange(.set, "spop", call.key());
    removeIfEmpty(call, call.key(), set);
}

/// SRANDMEMBER key [count]
fn srandmember(call: *Call) !void {
    if (call.words.len > 3) return call.failSyntax();
    if (call.words.len == 2) {
        const set = try call.storage.read(call.key(), .set) orelse return call.reply.nothing();
        const places = try call.randomPlaces(set.count(), 1);
        var digits: SetMembers.Digits = undefined;
        return call.reply.text(set.at(places[0], &digits));
    }
    const count = try call.choiceCount(2);
    const set = try call.storage.read(call.key(), .set) orelse return call.reply.array(0);
    const places = try call.choosePlaces(set.count(), count);
    // This is an array in RESP3 too, because a member can be there more than once
    try call.reply.array(places.len);
    var digits: SetMembers.Digits = undefined;
    for (places) |place| try call.reply.text(set.at(place, &digits));
}

const Operation = enum { inter, @"union", diff };

/// SINTER key [key ...]
fn sinter(call: *Call) !void {
    const sets = try readSets(call, call.words[1..]);
    try replyTexts(call, try collect(call, .ofInter(sets)));
}

/// SUNION key [key ...]
fn sunion(call: *Call) !void {
    const sets = try readSets(call, call.words[1..]);
    try replyMembers(call, &(try unite(call, call.arena, sets)));
}

/// SDIFF key [key ...]
fn sdiff(call: *Call) !void {
    const sets = try readSets(call, call.words[1..]);
    try replyTexts(call, try collect(call, .ofDiff(sets)));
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
    const gpa = call.storage.allocator;
    const sets = try readSets(call, call.words[2..]);
    var result = switch (operation) {
        .inter => try keep(call, gpa, .ofInter(sets)),
        .@"union" => try unite(call, gpa, sets),
        .diff => try keep(call, gpa, .ofDiff(sets)),
    };
    const count = result.count();
    if (count > 0) {
        // The destination may be one of the sets, so this comes last
        try call.storage.put(call.key(), .{ .data = .{ .set = result } });
        call.noteChange(.set, event, call.key());
    } else {
        result.deinit(gpa);
        if (call.storage.data.contains(call.key())) call.removeKey(call.key());
    }
    try call.reply.integer(count);
}

/// SINTERCARD numkeys key [key ...] [LIMIT limit]
fn sintercard(call: *Call) !void {
    const keys_count = try call.integerFrom(1, 1, "numkeys should be greater than 0");
    const rest = call.words[2..];
    if (keys_count > rest.len) {
        return call.fail("ERR Number of keys can't be greater than number of args", .{});
    }
    var limit: usize = 0;
    var index = 2 + keys_count;
    while (index < call.words.len) : (index += 2) {
        if (!call.is(index, "LIMIT") or index + 1 == call.words.len) return call.failSyntax();
        limit = try call.count(index + 1, "LIMIT can't be negative");
    }
    var selection: Selection = .ofInter(try readSets(call, rest[0..keys_count]));
    var count: usize = 0;
    while (selection.next() != null) {
        count += 1;
        if (count == limit) break;
    }
    try call.reply.integer(count);
}

/// A key that is not there is a set without members.
fn readSets(call: *Call, keys: []const []const u8) ![]const *const SetMembers {
    const sets = try call.arena.alloc(*const SetMembers, keys.len);
    // Looking for a key can remove one that has expired, and moves nothing
    for (sets, keys) |*set, key| set.* = try call.storage.read(key, .set) orelse &.empty;
    return sets;
}

/// Those members of a set that are in all sets of a group, or in none of them.
const Selection = struct {
    members: SetMembers.Iterator,
    others: []const *const SetMembers,
    is_in_others: bool,

    fn ofInter(sets: []const *const SetMembers) Selection {
        var smallest = sets[0];
        for (sets[1..]) |set| if (set.count() < smallest.count()) {
            smallest = set;
        };
        return .{ .members = smallest.iterator(), .others = sets, .is_in_others = true };
    }

    fn ofDiff(sets: []const *const SetMembers) Selection {
        return .{ .members = sets[0].iterator(), .others = sets[1..], .is_in_others = false };
    }

    /// Each of them comes once, and is good until the next one.
    fn next(self: *Selection) ?[]const u8 {
        next_member: while (self.members.next()) |member| {
            for (self.others) |set| {
                if (self.is_in_others and set == self.members.members) continue;
                if (set.contains(member) != self.is_in_others) continue :next_member;
            }
            return member;
        }
        return null;
    }
};

fn collect(call: *Call, selection_all: Selection) ![]const []const u8 {
    var selection = selection_all;
    var texts: std.ArrayList([]const u8) = .empty;
    while (selection.next()) |member| {
        try texts.append(call.arena, try call.arena.dupe(u8, member));
    }
    return texts.items;
}

fn keep(call: *Call, gpa: Allocator, selection_all: Selection) !SetMembers {
    var selection = selection_all;
    var result: SetMembers = .empty;
    errdefer result.deinit(gpa);
    const integers_max = call.storage.setIntegersMax();
    while (selection.next()) |member| _ = try result.add(gpa, member, integers_max);
    return result;
}

fn unite(call: *Call, gpa: Allocator, sets: []const *const SetMembers) !SetMembers {
    var result: SetMembers = .empty;
    errdefer result.deinit(gpa);
    const integers_max = call.storage.setIntegersMax();
    for (sets) |set| {
        var it = set.iterator();
        while (it.next()) |member| _ = try result.add(gpa, member, integers_max);
    }
    return result;
}
