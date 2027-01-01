//! SCAN, HSCAN, SSCAN and ZSCAN, which go through the keys or through a collection in steps.
//!
//! What is there from the first step to the last is in the reply to one of them, whatever else
//! changes in between. It may be there twice.

const std = @import("std");
const glob = @import("../utils/glob.zig");
const memory = @import("../storage/memory.zig");
const numbers = @import("../utils/numbers.zig");
const sorted_members = @import("../storage/sorted_members.zig");
const encodingOf = @import("object.zig").encodingOf;
const typeName = @import("keys.zig").typeName;
const Call = @import("call.zig").Call;
const Command = @import("call.zig").Command;

const Entry = sorted_members.Entry;
const Member = sorted_members.Member;
const Pair = @import("../storage/key_map.zig").Pair;
const Value = memory.Value;

pub const commands = [_]struct { []const u8, Command }{
    .{ "SCAN", scan },
    .{ "HSCAN", hscan },
    .{ "SSCAN", sscan },
    .{ "ZSCAN", zscan },
};

const Options = struct {
    pattern: []const u8 = "*",
    count: usize = 10,
    type: ?[]const u8 = null,
    is_without_values: bool = false,

    fn matches(self: *const Options, text: []const u8) bool {
        return std.mem.eql(u8, self.pattern, "*") or glob.matchGlob(self.pattern, text);
    }
};

/// As `strtoul` reads it, which Redis uses: a sign may stand in front, and no word is zero.
fn parseCursor(call: *Call, index: usize) !u64 {
    const word = call.words[index];
    if (word.len == 0) return 0;
    const digits = if (word[0] == '-' or word[0] == '+') word[1..] else word;
    for (digits) |digit| if (!std.ascii.isDigit(digit)) return failCursor(call);
    const cursor = std.fmt.parseInt(u64, digits, 10) catch return failCursor(call);
    return if (word[0] == '-') 0 -% cursor else cursor;
}

fn failCursor(call: *Call) Call.Error {
    return call.fail("ERR invalid cursor", .{});
}

/// The options from the word `start` on. `kind` is the type of the collection, or null for the keys
/// of the database.
fn parseOptions(call: *Call, start: usize, kind: ?memory.ValueType) !Options {
    var options: Options = .{};
    var index = start;
    while (index < call.words.len) : (index += 1) {
        const has_more = index + 1 < call.words.len;
        if (call.is(index, "COUNT") and has_more) {
            index += 1;
            const count = try call.integer(index);
            if (count < 1) return call.failSyntax();
            options.count = @intCast(@min(count, numbers.count_max));
        } else if (call.is(index, "MATCH") and has_more) {
            index += 1;
            options.pattern = call.words[index];
        } else if (call.is(index, "TYPE") and has_more and kind == null) {
            index += 1;
            options.type = call.words[index];
        } else if (call.is(index, "NOVALUES")) {
            const message = "ERR NOVALUES option can only be used in HSCAN";
            if (kind != .hash) return call.fail(message, .{});
            options.is_without_values = true;
        } else return call.failSyntax();
    }
    return options;
}

fn reply(call: *Call, cursor: u64, found: []const []const u8) !void {
    try call.reply.array(2);
    try call.reply.text(try std.fmt.allocPrint(call.arena, "{d}", .{cursor}));
    try call.reply.array(found.len);
    try call.reply.texts(found);
}

/// SCAN cursor [MATCH pattern] [COUNT count] [TYPE type]
fn scan(call: *Call) !void {
    const start = try parseCursor(call, 1);
    const options = try parseOptions(call, 2, null);
    const map = &call.storage.data.map;
    var visitor: KeyVisitor = .{ .arena = call.arena, .now_ms = call.storage.nowMs() };
    var cursor = start;
    // Where there are few keys the steps find nothing for a while
    for (0..options.count *| 10) |_| {
        cursor = try map.places.scan(cursor, &visitor);
        if (cursor == 0 or visitor.count >= options.count) break;
    }
    var found: std.ArrayList([]const u8) = .empty;
    for (visitor.keys.items) |key| {
        if (!options.matches(key)) continue;
        if (options.type) |name| {
            const value = call.storage.data.map.getPtr(key).?;
            if (!std.ascii.eqlIgnoreCase(name, typeName(value))) continue;
        }
        try found.append(call.arena, key);
    }
    try reply(call, cursor, found.items);
    // Who looks for a key that has expired gets rid of it
    for (visitor.expired_keys.items) |key| _ = call.storage.data.contains(key);
}

const KeyVisitor = struct {
    arena: std.mem.Allocator,
    now_ms: i64,
    count: usize = 0,
    keys: std.ArrayList([]const u8) = .empty,
    expired_keys: std.ArrayList([]const u8) = .empty,

    pub fn visit(self: *KeyVisitor, pair: *const Pair, _: *void) !void {
        const key = pair.key();
        self.count += 1;
        const has_expired = pair.value.isExpired(self.now_ms);
        try (if (has_expired) &self.expired_keys else &self.keys).append(self.arena, key);
    }
};

/// What the first words of a scan of a collection say, or null if there is no such key.
fn begin(
    call: *Call,
    comptime kind: memory.ValueType,
) !?struct { u64, Options, *Value.Payload(kind) } {
    const cursor = try parseCursor(call, 2);
    if (call.storage.readAny(call.key()) == null) {
        try reply(call, 0, &.{});
        return null;
    }
    const collection = (try call.storage.find(call.key(), kind)).?;
    return .{ cursor, try parseOptions(call, 3, kind), collection };
}

/// The places in an array of `len` that a step looks at. The first one looks at the end. What is
/// removed later may leave its place to the last one, which has been seen then, and what is new
/// is behind all others. So those that are before the cursor are all that is left.
fn nextPlaces(cursor: u64, len: usize, count: usize) struct { start: usize, end: usize } {
    const end: usize = if (cursor == 0) len else @intCast(@min(cursor, len));
    return .{ .start = end -| count, .end = end };
}

/// HSCAN key cursor [MATCH pattern] [COUNT count] [NOVALUES]
fn hscan(call: *Call) !void {
    const cursor, const options, const fields = try begin(call, .hash) orelse return;
    const is_small = isSmall(call);
    const count = if (is_small) fields.storedCount() else options.count;
    const places = nextPlaces(if (is_small) 0 else cursor, fields.storedCount(), count);
    const now_ms = call.storage.nowMs();
    var found: std.ArrayList([]const u8) = .empty;
    for (places.start..places.end) |place| {
        const entry = fields.at(place);
        if (entry.field.hasExpired(now_ms) or !options.matches(entry.name)) continue;
        try found.append(call.arena, entry.name);
        if (!options.is_without_values) try found.append(call.arena, entry.field.data);
    }
    try reply(call, places.start, found.items);
}

/// SSCAN key cursor [MATCH pattern] [COUNT count]
fn sscan(call: *Call) !void {
    const cursor, const options, const members = try begin(call, .set) orelse return;
    const is_small = isSmall(call);
    const count = if (is_small) members.count() else options.count;
    const places = nextPlaces(if (is_small) 0 else cursor, members.count(), count);
    var found: std.ArrayList([]const u8) = .empty;
    var digits: @TypeOf(members.*).Digits = undefined;
    for (places.start..places.end) |place| {
        const member = members.at(place, &digits);
        if (!options.matches(member)) continue;
        try found.append(call.arena, try call.arena.dupe(u8, member));
    }
    try reply(call, places.start, found.items);
}

/// ZSCAN key cursor [MATCH pattern] [COUNT count]
fn zscan(call: *Call) !void {
    const start, const options, const set = try begin(call, .sorted_set) orelse return;
    var visitor: MemberVisitor = .{ .arena = call.arena, .options = &options };
    if (isSmall(call) or set.* == .few) {
        var it = set.iterator(.{ .start = 0, .end = set.count() });
        while (it.next()) |entry| try visitor.add(entry);
        return reply(call, 0, visitor.found.items);
    }
    var cursor = start;
    for (0..options.count *| 10) |_| {
        // They are no array whose order says what is new
        cursor = try set.many.by_name.scan(cursor, &visitor);
        if (cursor == 0 or visitor.count >= options.count) break;
    }
    try reply(call, cursor, visitor.found.items);
}

const MemberVisitor = struct {
    arena: std.mem.Allocator,
    options: *const Options,
    count: usize = 0,
    found: std.ArrayList([]const u8) = .empty,

    pub fn visit(self: *MemberVisitor, member: *Member, _: *const void) !void {
        try self.add(.{ .score = member.score, .member = member.name() });
    }

    fn add(self: *MemberVisitor, entry: Entry) !void {
        self.count += 1;
        if (!self.options.matches(entry.member)) return;
        try self.found.append(self.arena, entry.member);
        try self.found.append(self.arena, try numbers.allocDouble(self.arena, entry.score));
    }
};

/// Whether one step gives the whole collection, as clients expect it of a small one.
fn isSmall(call: *Call) bool {
    const encoding = encodingOf(call.storage, call.storage.data.getPtr(call.key()).?);
    return std.mem.eql(u8, encoding, "listpack") or std.mem.eql(u8, encoding, "intset");
}
