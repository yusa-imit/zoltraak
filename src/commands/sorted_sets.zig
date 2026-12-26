//! The commands for sorted sets.
//!
//! A sorted set that is a value of a database has a member: a command that takes the last one
//! away removes the key. Where a command reads several keys to combine them, a set will do too:
//! each of its members has the score 1.

const std = @import("std");
const assert = std.debug.assert;
const command_turn = @import("../storage/command_turn.zig");
const memory = @import("../storage/memory.zig");
const numbers = @import("../utils/numbers.zig");
const sorted_members = @import("../storage/sorted_members.zig");
const Call = @import("call.zig").Call;
const Command = @import("call.zig").Command;
const PopOptions = @import("call.zig").PopOptions;
const SetMembers = @import("../storage/set_members.zig").SetMembers;

const Entry = sorted_members.Entry;
const Places = sorted_members.Places;
const SortedMembers = sorted_members.SortedMembers;
const Value = memory.Value;
const Wait = command_turn.Wait;

/// The most members that ZRANDMEMBER returns when they may repeat.
const repeats_max = 1 << 24;

pub const commands = [_]struct { []const u8, Command }{
    .{ "ZADD", zadd },
    .{ "ZINCRBY", zincrby },
    .{ "ZREM", zrem },
    .{ "ZCARD", zcard },
    .{ "ZSCORE", zscore },
    .{ "ZMSCORE", zmscore },
    .{ "ZRANK", zrank },
    .{ "ZREVRANK", zrevrank },
    .{ "ZCOUNT", zcount },
    .{ "ZLEXCOUNT", zlexcount },
    .{ "ZRANGE", zrange },
    .{ "ZREVRANGE", zrevrange },
    .{ "ZRANGEBYSCORE", zrangebyscore },
    .{ "ZREVRANGEBYSCORE", zrevrangebyscore },
    .{ "ZRANGEBYLEX", zrangebylex },
    .{ "ZREVRANGEBYLEX", zrevrangebylex },
    .{ "ZRANGESTORE", zrangestore },
    .{ "ZREMRANGEBYRANK", zremrangebyrank },
    .{ "ZREMRANGEBYSCORE", zremrangebyscore },
    .{ "ZREMRANGEBYLEX", zremrangebylex },
    .{ "ZPOPMIN", zpopmin },
    .{ "ZPOPMAX", zpopmax },
    .{ "BZPOPMIN", bzpopmin },
    .{ "BZPOPMAX", bzpopmax },
    .{ "ZMPOP", zmpop },
    .{ "BZMPOP", bzmpop },
    .{ "ZRANDMEMBER", zrandmember },
    .{ "ZUNION", zunion },
    .{ "ZINTER", zinter },
    .{ "ZDIFF", zdiff },
    .{ "ZUNIONSTORE", zunionstore },
    .{ "ZINTERSTORE", zinterstore },
    .{ "ZDIFFSTORE", zdiffstore },
    .{ "ZINTERCARD", zintercard },
};

pub const AddOptions = struct {
    /// NX: leave members alone that are there.
    only_new: bool = false,
    /// XX: add none.
    only_old: bool = false,
    /// GT and LT: a member that is there only gets a score that is greater or less.
    only_greater: bool = false,
    only_less: bool = false,
    /// CH: count the members with another score too.
    counts_changed: bool = false,
    /// INCR: add to the score, and answer with the sum.
    is_increment: bool = false,
};

/// ZADD key [NX|XX] [GT|LT] [CH] [INCR] score member [score member ...]
fn zadd(call: *Call) !void {
    try add(call, .{});
}

/// ZINCRBY key increment member
fn zincrby(call: *Call) !void {
    try add(call, .{ .is_increment = true });
}

fn add(call: *Call, defaults: AddOptions) !void {
    var options = defaults;
    const start = parseAddOptions(call, &options);
    const pairs = call.words[start..];
    if (pairs.len == 0 or pairs.len % 2 != 0) return call.failSyntax();
    if (options.only_new and options.only_old) {
        return call.fail("ERR XX and NX options at the same time are not compatible", .{});
    }
    const only_new = options.only_new;
    if ((options.only_greater and (only_new or options.only_less)) or
        (options.only_less and only_new))
    {
        return call.fail("ERR GT, LT, and/or NX options at the same time are not compatible", .{});
    }
    if (options.is_increment and pairs.len > 2) {
        return call.fail("ERR INCR option supports a single increment-element pair", .{});
    }
    const entries = try call.arena.alloc(Entry, pairs.len / 2);
    for (entries, 0..) |*entry, i| {
        entry.* = .{ .score = try parseScore(call, pairs[2 * i]), .member = pairs[2 * i + 1] };
    }
    try addEntries(call, options, entries);
}

/// Put entries into the first key of a command, in their order.
pub fn addEntries(call: *Call, options: AddOptions, entries: []const Entry) !void {
    const is_there = try call.storage.find(call.key(), .sorted_set) != null;
    if (!is_there and options.only_old) return replyUnchanged(call, options);
    const set = try call.storage.findOrMakeSortedSet(call.key());
    errdefer removeIfEmpty(call, set);
    var added: usize = 0;
    var changed: usize = 0;
    var last_score: ?f64 = null;
    for (entries) |entry| {
        const old_score = set.data.scoreOf(entry.member);
        last_score = try nextScore(call, options, old_score, entry.score) orelse continue;
        if (old_score == last_score) continue;
        try set.data.put(call.storage.allocator, entry.member, last_score.?);
        if (old_score == null) added += 1 else changed += 1;
    }
    if (added + changed > 0) {
        call.noteChange(.sorted_set, if (options.is_increment) "zincr" else "zadd", call.key());
    }
    if (options.is_increment) {
        return if (last_score) |sum| call.reply.double(sum) else call.reply.nothing();
    }
    try call.reply.integer(if (options.counts_changed) added + changed else added);
}

/// Returns the index of the first word that is no option.
fn parseAddOptions(call: *Call, options: *AddOptions) usize {
    for (call.words[2..], 2..) |_, index| {
        if (call.is(index, "NX")) {
            options.only_new = true;
        } else if (call.is(index, "XX")) {
            options.only_old = true;
        } else if (call.is(index, "GT")) {
            options.only_greater = true;
        } else if (call.is(index, "LT")) {
            options.only_less = true;
        } else if (call.is(index, "CH")) {
            options.counts_changed = true;
        } else if (call.is(index, "INCR")) {
            options.is_increment = true;
        } else return index;
    }
    return call.words.len;
}

fn parseScore(call: *Call, word: []const u8) !f64 {
    return numbers.parseFloat(f64, word) catch call.fail("ERR value is not a valid float", .{});
}

fn replyUnchanged(call: *Call, options: AddOptions) !void {
    try if (options.is_increment) call.reply.nothing() else call.reply.integer(0);
}

/// The score that a member gets, or null if it stays as it is.
fn nextScore(call: *Call, options: AddOptions, old_score: ?f64, score: f64) !?f64 {
    const old = old_score orelse return if (options.only_old) null else score;
    if (options.only_new) return null;
    const new = if (options.is_increment) old + score else score;
    if (std.math.isNan(new)) {
        return call.fail("ERR resulting score is not a number (NaN)", .{});
    }
    if (options.only_greater and new <= old) return null;
    if (options.only_less and new >= old) return null;
    return new;
}

/// Only while a command fails: nobody hears of a key that was never there.
fn removeIfEmpty(call: *Call, set: *const Value.SortedSetValue) void {
    if (set.data.count() == 0) call.storage.destroyKey(call.key());
}

fn findSet(call: *Call, key: []const u8) !?*SortedMembers {
    const value = try call.storage.find(key, .sorted_set) orelse return null;
    return &value.data;
}

/// The same for a command that does not change it.
fn readSet(call: *Call, key: []const u8) !?*const SortedMembers {
    const value = try call.storage.read(key, .sorted_set) orelse return null;
    return &value.data;
}

/// Say that a command has taken members away, and remove the key with the last one.
fn noteRemoval(call: *Call, event: []const u8, key: []const u8, set: *const SortedMembers) void {
    call.noteChange(.sorted_set, event, key);
    if (set.count() == 0) call.removeKey(key);
}

/// ZREM key member [member ...]
fn zrem(call: *Call) !void {
    const set = try findSet(call, call.key()) orelse return call.reply.integer(0);
    var removed: usize = 0;
    for (call.words[2..]) |member| {
        if (set.remove(call.storage.allocator, member)) removed += 1;
    }
    if (removed > 0) noteRemoval(call, "zrem", call.key(), set);
    try call.reply.integer(removed);
}

/// ZCARD key
fn zcard(call: *Call) !void {
    const set = try readSet(call, call.key()) orelse return call.reply.integer(0);
    try call.reply.integer(set.count());
}

/// ZSCORE key member
fn zscore(call: *Call) !void {
    const set = try readSet(call, call.key()) orelse return call.reply.nothing();
    try replyScore(call, set.scoreOf(call.words[2]));
}

/// ZMSCORE key member [member ...]
fn zmscore(call: *Call) !void {
    const set = try readSet(call, call.key());
    const members = call.words[2..];
    try call.reply.array(members.len);
    for (members) |member| {
        try replyScore(call, if (set) |present| present.scoreOf(member) else null);
    }
}

fn replyScore(call: *Call, score: ?f64) !void {
    try if (score) |present| call.reply.double(present) else call.reply.nothing();
}

/// ZRANK key member [WITHSCORE]
fn zrank(call: *Call) !void {
    try rank(call, false);
}

/// ZREVRANK key member [WITHSCORE]
fn zrevrank(call: *Call) !void {
    try rank(call, true);
}

fn rank(call: *Call, is_reverse: bool) !void {
    const with_score = call.words.len > 3;
    if (call.words.len > 4) {
        const name = if (is_reverse) "zrevrank" else "zrank";
        return call.fail("ERR wrong number of arguments for '{s}' command", .{name});
    }
    if (with_score and !call.is(3, "WITHSCORE")) return call.failSyntax();
    const set = try readSet(call, call.key());
    const place = (if (set) |present| present.placeOf(call.words[2]) else null) orelse
        return if (with_score) call.reply.noArray() else call.reply.nothing();
    if (with_score) try call.reply.array(2);
    try call.reply.integer(if (is_reverse) set.?.count() - 1 - place else place);
    if (with_score) try call.reply.double(set.?.entries.items[place].score);
}

/// ZCOUNT key min max
fn zcount(call: *Call) !void {
    const limits: Limits = try .parse(call, .score, call.words[2], call.words[3]);
    try replyCount(call, limits);
}

/// ZLEXCOUNT key min max
fn zlexcount(call: *Call) !void {
    const limits: Limits = try .parse(call, .lex, call.words[2], call.words[3]);
    try replyCount(call, limits);
}

fn replyCount(call: *Call, limits: Limits) !void {
    const set = try readSet(call, call.key()) orelse return call.reply.integer(0);
    try call.reply.integer(limits.of(set, false).count());
}

const Unit = enum { rank, score, lex };

/// The words that say where a range begins and where it ends.
const Limits = union(Unit) {
    rank: struct { i64, i64 },
    score: struct { sorted_members.ScoreLimit, sorted_members.ScoreLimit },
    lex: struct { sorted_members.MemberLimit, sorted_members.MemberLimit },

    fn parse(call: *Call, unit: Unit, first: []const u8, last: []const u8) !Limits {
        return switch (unit) {
            .rank => .{ .rank = .{ try parseRank(call, first), try parseRank(call, last) } },
            .score => .{
                .score = .{ try parseScoreLimit(call, first), try parseScoreLimit(call, last) },
            },
            .lex => .{
                .lex = .{ try parseMemberLimit(call, first), try parseMemberLimit(call, last) },
            },
        };
    }

    fn of(self: Limits, set: *const SortedMembers, is_reverse: bool) Places {
        switch (self) {
            .rank => |limits| {
                const places = numbers.indexRange(limits[0], limits[1], set.count());
                return .{ .start = places.start, .end = places.end };
            },
            .score => |limits| return set.betweenScores(limits[0], limits[1]),
            .lex => |limits| return set.betweenMembers(limits[0], limits[1], is_reverse),
        }
    }
};

fn parseRank(call: *Call, word: []const u8) !i64 {
    return numbers.parseInt(i64, word) catch
        call.fail("ERR value is not an integer or out of range", .{});
}

/// 1.5 or, without the limit itself, (1.5
fn parseScoreLimit(call: *Call, word: []const u8) !sorted_members.ScoreLimit {
    const is_included = !std.mem.startsWith(u8, word, "(");
    const digits = if (is_included) word else word[1..];
    // Without any digits it is zero for Redis
    const score = if (digits.len == 0) 0 else numbers.parseFloat(f64, digits) catch
        return call.fail("ERR min or max is not a float", .{});
    return .{ .score = score, .is_included = is_included };
}

/// [text or (text, or - and + for no limit
fn parseMemberLimit(call: *Call, word: []const u8) !sorted_members.MemberLimit {
    if (std.mem.eql(u8, word, "-")) return .least;
    if (std.mem.eql(u8, word, "+")) return .most;
    if (std.mem.startsWith(u8, word, "[")) return .{ .included = word[1..] };
    if (std.mem.startsWith(u8, word, "(")) return .{ .excluded = word[1..] };
    return call.fail("ERR min or max not valid string range item", .{});
}

/// What a command of the ZRANGE family returns or stores.
const Query = struct {
    unit: Unit = .rank,
    is_reverse: bool = false,
    /// Whether BYSCORE, BYLEX and REV may say otherwise.
    is_open: bool = false,
    with_scores: bool = false,
    offset: i64 = 0,
    /// No limit if it is negative.
    limit: i64 = -1,
};

/// ZRANGE key start stop [BYSCORE|BYLEX] [REV] [LIMIT offset count] [WITHSCORES]
fn zrange(call: *Call) !void {
    try range(call, .{ .is_open = true });
}

/// ZREVRANGE key start stop [WITHSCORES]
fn zrevrange(call: *Call) !void {
    try range(call, .{ .is_reverse = true });
}

/// ZRANGEBYSCORE key min max [WITHSCORES] [LIMIT offset count]
fn zrangebyscore(call: *Call) !void {
    try range(call, .{ .unit = .score });
}

/// ZREVRANGEBYSCORE key max min [WITHSCORES] [LIMIT offset count]
fn zrevrangebyscore(call: *Call) !void {
    try range(call, .{ .unit = .score, .is_reverse = true });
}

/// ZRANGEBYLEX key min max [LIMIT offset count]
fn zrangebylex(call: *Call) !void {
    try range(call, .{ .unit = .lex });
}

/// ZREVRANGEBYLEX key max min [LIMIT offset count]
fn zrevrangebylex(call: *Call) !void {
    try range(call, .{ .unit = .lex, .is_reverse = true });
}

fn range(call: *Call, defaults: Query) !void {
    const query, const limits = try parseQuery(call, 2, defaults);
    const set = try readSet(call, call.key()) orelse return call.reply.array(0);
    const entries = select(set, query, limits);
    try replyPairs(call, entries.len, query.with_scores);
    for (0..entries.len) |i| {
        const entry = entries[if (query.is_reverse) entries.len - 1 - i else i];
        try replyEntry(call, entry, query.with_scores);
    }
}

/// In RESP3 a member and its score are an array of their own.
fn replyPairs(call: *Call, count: usize, with_scores: bool) !void {
    try call.reply.array(if (with_scores and !call.reply.is_resp3) 2 * count else count);
}

fn replyEntry(call: *Call, entry: Entry, with_score: bool) !void {
    if (with_score and call.reply.is_resp3) try call.reply.array(2);
    try call.reply.text(entry.member);
    if (with_score) try call.reply.double(entry.score);
}

/// `start` is the index of the first limit. What comes after the two limits are options.
fn parseQuery(call: *Call, start: usize, defaults: Query) !struct { Query, Limits } {
    var query = defaults;
    const is_store = start > 2;
    var is_free = defaults.is_open;
    var index = start + 2;
    while (index < call.words.len) : (index += 1) {
        if (!is_store and call.is(index, "WITHSCORES")) {
            query.with_scores = true;
        } else if (call.is(index, "LIMIT") and index + 2 < call.words.len) {
            query.offset = try call.integer(index + 1);
            query.limit = try call.integer(index + 2);
            index += 2;
        } else if (defaults.is_open and !query.is_reverse and call.is(index, "REV")) {
            query.is_reverse = true;
        } else if (is_free and call.is(index, "BYLEX")) {
            query.unit = .lex;
            is_free = false;
        } else if (is_free and call.is(index, "BYSCORE")) {
            query.unit = .score;
            is_free = false;
        } else return call.failSyntax();
    }
    if (query.limit != -1 and query.unit == .rank) {
        return call.fail("ERR syntax error, LIMIT is only supported in combination with " ++
            "either BYSCORE or BYLEX", .{});
    }
    if (query.with_scores and query.unit == .lex) {
        return call.fail("ERR syntax error, WITHSCORES not supported in combination with " ++
            "BYLEX", .{});
    }
    // The first one is always where the reply begins, so it is the greatest score then
    const is_swapped = query.is_reverse and query.unit != .rank;
    const words = call.words[start..][0..2];
    const least, const most = if (is_swapped) .{ words[1], words[0] } else words.*;
    return .{ query, try .parse(call, query.unit, least, most) };
}

/// The entries that a query is about, in the order of the set.
fn select(set: *const SortedMembers, query: Query, limits: Limits) []const Entry {
    const places = limits.of(set, query.is_reverse);
    const entries = set.entries.items;
    if (query.unit == .rank) {
        if (!query.is_reverse) return entries[places.start..places.end];
        // Ranks count from the other end
        return entries[entries.len - places.end .. entries.len - places.start];
    }
    const found = entries[places.start..places.end];
    const offset = std.math.cast(usize, query.offset) orelse return &.{};
    if (offset >= found.len) return &.{};
    const count = @min(std.math.cast(usize, query.limit) orelse found.len, found.len - offset);
    if (query.is_reverse) return found[found.len - offset - count ..][0..count];
    return found[offset..][0..count];
}

/// ZRANGESTORE destination source start stop [BYSCORE|BYLEX] [REV] [LIMIT offset count]
fn zrangestore(call: *Call) !void {
    const query, const limits = try parseQuery(call, 3, .{ .is_open = true });
    const set = try readSet(call, call.words[2]);
    const entries = if (set) |present| select(present, query, limits) else &.{};
    try store(call, call.key(), entries, "zrangestore");
}

/// The result takes the place of whatever the destination was, also if it is empty. `entries` are
/// in order.
pub fn store(
    call: *Call,
    destination: []const u8,
    entries: []const Entry,
    event: []const u8,
) !void {
    try call.reply.integer(entries.len);
    if (entries.len > 0) {
        const gpa = call.storage.allocator;
        var members: SortedMembers = try .fromSorted(gpa, entries);
        errdefer members.deinit(gpa);
        const value: Value = .{ .sorted_set = .{ .data = members, .expires_at = null } };
        try call.storage.put(destination, value);
        call.noteChange(.sorted_set, event, destination);
    } else if (call.storage.data.contains(destination)) {
        call.removeKey(destination);
    }
}

/// ZREMRANGEBYRANK key start stop
fn zremrangebyrank(call: *Call) !void {
    try removeRange(call, .rank, "zremrangebyrank");
}

/// ZREMRANGEBYSCORE key min max
fn zremrangebyscore(call: *Call) !void {
    try removeRange(call, .score, "zremrangebyscore");
}

/// ZREMRANGEBYLEX key min max
fn zremrangebylex(call: *Call) !void {
    try removeRange(call, .lex, "zremrangebylex");
}

fn removeRange(call: *Call, unit: Unit, event: []const u8) !void {
    const limits: Limits = try .parse(call, unit, call.words[2], call.words[3]);
    const set = try findSet(call, call.key()) orelse return call.reply.integer(0);
    const places = limits.of(set, false);
    set.removePlaces(call.storage.allocator, places);
    if (places.count() > 0) noteRemoval(call, event, call.key(), set);
    try call.reply.integer(places.count());
}

/// ZPOPMIN key [count]
fn zpopmin(call: *Call) !void {
    try popOne(call, false);
}

/// ZPOPMAX key [count]
fn zpopmax(call: *Call) !void {
    try popOne(call, true);
}

fn popOne(call: *Call, is_last: bool) !void {
    if (call.words.len > 3) return call.failSyntax();
    const has_count = call.words.len == 3;
    const count = if (has_count)
        try call.count(2, "value is out of range, must be positive")
    else
        1;
    const set = try findSet(call, call.key()) orelse return call.reply.array(0);
    if (count == 0) return call.reply.array(0);
    // Without a count, a member and its score are not an array of their own in RESP3 either
    const is_nested = has_count and call.reply.is_resp3;
    const popped = @min(count, set.count());
    try call.reply.array(if (is_nested) popped else 2 * popped);
    try pop(call, call.key(), set, is_last, popped, is_nested);
}

/// Move `count` members into the reply, beginning with the first or the last one.
fn pop(
    call: *Call,
    key: []const u8,
    set: *SortedMembers,
    is_last: bool,
    count: usize,
    is_nested: bool,
) !void {
    const len = set.count();
    for (0..count) |i| {
        const entry = set.entries.items[if (is_last) len - 1 - i else i];
        if (is_nested) try call.reply.array(2);
        try call.reply.text(entry.member);
        try call.reply.double(entry.score);
    }
    const start = if (is_last) len - count else 0;
    set.removePlaces(call.storage.allocator, .{ .start = start, .end = start + count });
    noteRemoval(call, if (is_last) "zpopmax" else "zpopmin", key, set);
}

/// ZMPOP numkeys key [key ...] MIN|MAX [COUNT count]
fn zmpop(call: *Call) !void {
    const options = try call.popOptions(1, "MIN", "MAX");
    if (!try popFirst(call, options, false)) try call.reply.noArray();
}

/// Pop from the first key that is there. Returns false if there is none.
fn popFirst(call: *Call, options: PopOptions, has_waited: bool) !bool {
    for (options.keys) |key| {
        const set = try findToPop(call, key, has_waited) orelse continue;
        const count = @min(options.count, set.count());
        try call.reply.array(2);
        try call.reply.text(key);
        try call.reply.array(count);
        try pop(call, key, set, options.is_last, count, true);
        return true;
    }
    return false;
}

fn findToPop(call: *Call, key: []const u8, has_waited: bool) !?*SortedMembers {
    return findSet(call, key) catch |err| if (has_waited) null else err;
}

/// BZMPOP timeout numkeys key [key ...] MIN|MAX [COUNT count]
fn bzmpop(call: *Call) !void {
    const options = try call.popOptions(2, "MIN", "MAX");
    var wait = Wait.init(call.storage, options.keys, try call.timeout(1));
    defer wait.deinit();
    while (true) {
        if (try popFirst(call, options, wait.hasWaited())) return;
        if (!try call.waitAgain(&wait)) return call.reply.noArray();
    }
}

/// BZPOPMIN key [key ...] timeout
fn bzpopmin(call: *Call) !void {
    try waitToPop(call, false);
}

/// BZPOPMAX key [key ...] timeout
fn bzpopmax(call: *Call) !void {
    try waitToPop(call, true);
}

fn waitToPop(call: *Call, is_last: bool) !void {
    const last = call.words.len - 1;
    const keys = call.words[1..last];
    var wait = Wait.init(call.storage, keys, try call.timeout(last));
    defer wait.deinit();
    while (true) {
        for (keys) |key| {
            const set = try findToPop(call, key, wait.hasWaited()) orelse continue;
            try call.reply.array(3);
            try call.reply.text(key);
            return pop(call, key, set, is_last, 1, false);
        }
        if (!try call.waitAgain(&wait)) return call.reply.noArray();
    }
}

/// ZRANDMEMBER key [count [WITHSCORES]]
fn zrandmember(call: *Call) !void {
    if (call.words.len == 2) {
        const set = try readSet(call, call.key()) orelse return call.reply.nothing();
        const places = try call.randomPlaces(set.count(), 1);
        return call.reply.text(set.entries.items[places[0]].member);
    }
    const count = try call.integer(2);
    const with_scores = call.is(3, "WITHSCORES");
    if (call.words.len > 4 or (call.words.len == 4 and !with_scores)) return call.failSyntax();
    if (count < -repeats_max) return call.fail("ERR value is out of range", .{});
    const set = try readSet(call, call.key()) orelse return call.reply.array(0);
    const entries = set.entries.items;
    if (count < 0) {
        var source: std.Random.IoSource = .{ .io = call.storage.io };
        const random = source.interface();
        try replyPairs(call, @intCast(-count), with_scores);
        for (0..@as(usize, @intCast(-count))) |_| {
            try replyEntry(call, entries[random.uintLessThan(usize, entries.len)], with_scores);
        }
        return;
    }
    const amount = @min(std.math.cast(usize, count).?, entries.len);
    const places = try call.randomPlaces(entries.len, amount);
    try replyPairs(call, places.len, with_scores);
    for (places) |place| try replyEntry(call, entries[place], with_scores);
}

const Operation = enum { @"union", inter, diff };

const Aggregate = enum {
    sum,
    min,
    max,

    fn of(self: Aggregate, a: f64, b: f64) f64 {
        switch (self) {
            .sum => {
                const sum = a + b;
                // The infinities cancel each other out
                return if (std.math.isNan(sum)) 0 else sum;
            },
            .min => return if (b < a) b else a,
            .max => return if (b > a) b else a,
        }
    }
};

/// A key that an operation reads.
const Source = struct {
    members: union(enum) { none, set: *const SetMembers, sorted: *const SortedMembers },
    weight: f64 = 1,

    fn count(self: Source) usize {
        return switch (self.members) {
            .none => 0,
            inline else => |members| members.count(),
        };
    }

    fn scoreOf(self: Source, member: []const u8) ?f64 {
        return switch (self.members) {
            .none => null,
            .set => |set| if (set.contains(member)) 1 else null,
            .sorted => |sorted| sorted.scoreOf(member),
        };
    }

    /// The members with their scores, in the arena if they are not in memory like that.
    fn entries(self: Source, arena: std.mem.Allocator) ![]const Entry {
        switch (self.members) {
            .none => return &.{},
            .sorted => |sorted| return sorted.entries.items,
            .set => |set| {
                const all = try arena.alloc(Entry, set.count());
                for (all, try set.copyAll(arena)) |*entry, member| {
                    entry.* = .{ .score = 1, .member = member };
                }
                return all;
            },
        }
    }

    fn isSmaller(_: void, a: Source, b: Source) bool {
        return a.count() < b.count();
    }
};

const Combination = struct {
    operation: Operation,
    sources: []Source,
    aggregate: Aggregate = .sum,
    with_scores: bool = false,
    /// Of ZINTERCARD. Zero stands for no limit.
    limit: usize = 0,
};

/// ZUNION numkeys key [key ...] [WEIGHTS weight [weight ...]] [AGGREGATE SUM|MIN|MAX] [WITHSCORES]
fn zunion(call: *Call) !void {
    try combine(call, .@"union");
}

/// ZINTER numkeys key [key ...] [WEIGHTS weight [weight ...]] [AGGREGATE SUM|MIN|MAX] [WITHSCORES]
fn zinter(call: *Call) !void {
    try combine(call, .inter);
}

/// ZDIFF numkeys key [key ...] [WITHSCORES]
fn zdiff(call: *Call) !void {
    try combine(call, .diff);
}

fn combine(call: *Call, operation: Operation) !void {
    const combination = try parseCombination(call, 1, operation, .reply);
    const entries = try calculate(call, combination);
    try replyPairs(call, entries.len, combination.with_scores);
    for (entries) |entry| try replyEntry(call, entry, combination.with_scores);
}

/// ZUNIONSTORE destination numkeys key [key ...] [WEIGHTS weight [weight ...]]
/// [AGGREGATE SUM|MIN|MAX]
fn zunionstore(call: *Call) !void {
    const combination = try parseCombination(call, 2, .@"union", .store);
    try store(call, call.key(), try calculate(call, combination), "zunionstore");
}

/// ZINTERSTORE destination numkeys key [key ...] [WEIGHTS weight [weight ...]]
/// [AGGREGATE SUM|MIN|MAX]
fn zinterstore(call: *Call) !void {
    const combination = try parseCombination(call, 2, .inter, .store);
    try store(call, call.key(), try calculate(call, combination), "zinterstore");
}

/// ZDIFFSTORE destination numkeys key [key ...]
fn zdiffstore(call: *Call) !void {
    const combination = try parseCombination(call, 2, .diff, .store);
    try store(call, call.key(), try calculate(call, combination), "zdiffstore");
}

/// ZINTERCARD numkeys key [key ...] [LIMIT limit]
fn zintercard(call: *Call) !void {
    const combination = try parseCombination(call, 1, .inter, .count);
    const count = (try calculate(call, combination)).len;
    const limit = combination.limit;
    try call.reply.integer(if (limit == 0) count else @min(limit, count));
}

/// `start` is the index of the number of keys. `purpose` says which options there are.
fn parseCombination(
    call: *Call,
    start: usize,
    operation: Operation,
    purpose: enum { reply, store, count },
) !Combination {
    const keys_count = try call.integer(start);
    if (keys_count < 1) {
        const name = try std.ascii.allocLowerString(call.arena, call.words[0]);
        return call.fail("ERR at least 1 input key is needed for '{s}' command", .{name});
    }
    const rest = call.words[start + 1 ..];
    if (keys_count > rest.len) return call.failSyntax();
    const sources = try call.arena.alloc(Source, @intCast(keys_count));
    for (sources, rest[0..sources.len]) |*source, key| source.* = try findSource(call, key);

    var result: Combination = .{ .operation = operation, .sources = sources };
    const has_scores = operation != .diff and purpose != .count;
    var index = start + 1 + sources.len;
    while (index < call.words.len) {
        const left = call.words.len - index - 1;
        if (has_scores and left >= sources.len and call.is(index, "WEIGHTS")) {
            for (sources, call.words[index + 1 ..][0..sources.len]) |*source, word| {
                source.weight = numbers.parseFloat(f64, word) catch
                    return call.fail("ERR weight value is not a float", .{});
            }
            index += 1 + sources.len;
        } else if (has_scores and left > 0 and call.is(index, "AGGREGATE")) {
            result.aggregate = for (std.enums.values(Aggregate)) |aggregate| {
                if (call.is(index + 1, @tagName(aggregate))) break aggregate;
            } else return call.failSyntax();
            index += 2;
        } else if (purpose == .reply and call.is(index, "WITHSCORES")) {
            result.with_scores = true;
            index += 1;
        } else if (purpose == .count and left > 0 and call.is(index, "LIMIT")) {
            result.limit = try call.count(index + 1, "LIMIT can't be negative");
            index += 2;
        } else return call.failSyntax();
    }
    return result;
}

fn findSource(call: *Call, key: []const u8) !Source {
    if (call.storage.read(key, .set)) |set| {
        const present = set orelse return .{ .members = .none };
        return .{ .members = .{ .set = &present.data } };
    } else |_| {}
    return .{ .members = .{ .sorted = (try findSet(call, key)).? } };
}

/// The entries of the result in their order.
fn calculate(call: *Call, combination: Combination) ![]const Entry {
    const sources = combination.sources;
    var scores: std.StringArrayHashMapUnmanaged(f64) = .empty;
    // The smallest first: that is the least work, and the order in which Redis adds the scores
    if (combination.operation != .diff) {
        std.mem.sort(Source, sources, {}, Source.isSmaller);
    }
    switch (combination.operation) {
        .@"union" => for (sources) |source| {
            for (try source.entries(call.arena)) |entry| {
                const score = weigh(entry.score, source.weight);
                const found = try scores.getOrPut(call.arena, entry.member);
                found.value_ptr.* = if (found.found_existing)
                    combination.aggregate.of(found.value_ptr.*, score)
                else
                    score;
            }
        },
        .inter => for (try sources[0].entries(call.arena)) |entry| {
            var score = weigh(entry.score, sources[0].weight);
            const is_in_all = for (sources[1..]) |source| {
                const other = source.scoreOf(entry.member) orelse break false;
                score = combination.aggregate.of(score, other * source.weight);
            } else true;
            if (is_in_all) try scores.putNoClobber(call.arena, entry.member, score);
        },
        .diff => for (try sources[0].entries(call.arena)) |entry| {
            const is_elsewhere = for (sources[1..]) |source| {
                if (source.scoreOf(entry.member) != null) break true;
            } else false;
            if (!is_elsewhere) try scores.putNoClobber(call.arena, entry.member, entry.score);
        },
    }
    const entries = try call.arena.alloc(Entry, scores.count());
    for (entries, scores.keys(), scores.values()) |*entry, member, score| {
        entry.* = .{ .score = score, .member = member };
    }
    SortedMembers.sort(entries);
    return entries;
}

fn weigh(score: f64, weight: f64) f64 {
    const product = score * weight;
    // Infinity times zero
    return if (std.math.isNan(product)) 0 else product;
}
