//! Writes the reply to a command as text, so that two servers that did the same get the same text.
//! What each of them may choose, such as the order in a set, or what time it is, does not show.

const std = @import("std");
const Reply = @import("connection.zig").Reply;

const Allocator = std.mem.Allocator;
const Writer = std.Io.Writer;

/// What the reply to a command leaves open.
const Freedom = enum {
    none,
    /// The order of the elements.
    order,
    /// Which elements come.
    choice,
    /// How long something still takes.
    time,
};

fn freedomOf(words: []const []const u8) Freedom {
    const command = words[0];
    if (isSortWithoutOrder(words)) return if (has(words, "LIMIT")) .choice else .order;
    if (isPartOfScan(words)) return .choice;
    if (isSearchWithoutOrder(words)) return .order;
    const table = .{
        .{ Freedom.order, .{ "KEYS", "SMEMBERS", "SINTER", "SUNION", "SDIFF" } },
        .{ Freedom.order, .{ "SCAN", "SSCAN", "ZSCAN" } },
        .{ Freedom.choice, .{ "SRANDMEMBER", "HRANDFIELD", "ZRANDMEMBER", "RANDOMKEY", "SPOP" } },
        .{ Freedom.time, .{ "TTL", "PTTL", "EXPIRETIME", "PEXPIRETIME" } },
    };
    inline for (table) |line| {
        inline for (line[1]) |name| if (std.ascii.eqlIgnoreCase(command, name)) return line[0];
    }
    return .none;
}

/// Whether SORT is told to leave the elements as they come, which it is by a pattern without `*`.
fn isSortWithoutOrder(words: []const []const u8) bool {
    if (!std.ascii.startsWithIgnoreCase(words[0], "SORT")) return false;
    for (words[0 .. words.len - 1], words[1..]) |word, pattern| {
        if (!std.ascii.eqlIgnoreCase(word, "BY")) continue;
        if (std.mem.findScalar(u8, pattern, '*') == null) return true;
    }
    return false;
}

/// Whether places may come in any order.
fn isSearchWithoutOrder(words: []const []const u8) bool {
    const is_search = std.ascii.startsWithIgnoreCase(words[0], "GEOSEARCH") or
        std.ascii.startsWithIgnoreCase(words[0], "GEORADIUS");
    return is_search and !has(words, "ASC") and !has(words, "DESC") and !has(words, "COUNT");
}

/// Whether SCAN or one like it need not bring all. A cursor that no server has given out may mean
/// anything.
fn isPartOfScan(words: []const []const u8) bool {
    const start = std.ascii.findIgnoreCase(words[0], "SCAN") orelse return false;
    const cursor: usize = if (start == 0) 1 else 2;
    if (cursor >= words.len) return false;
    if (!std.mem.eql(u8, words[cursor], "0")) return true;
    for (words[0 .. words.len - 1], words[1..]) |word, count| {
        if (std.ascii.eqlIgnoreCase(word, "COUNT") and count.len < 3) return true;
    }
    return false;
}

fn has(words: []const []const u8, name: []const u8) bool {
    for (words) |word| if (std.ascii.eqlIgnoreCase(word, name)) return true;
    return false;
}

pub fn write(arena: Allocator, writer: *Writer, words: []const []const u8, reply: Reply) !void {
    switch (freedomOf(words)) {
        .none => {},
        .order => return writeSorted(arena, writer, reply, hasScores(words)),
        .choice => switch (reply) {
            .array, .set, .map => |list| return writer.print("[{d} of them]", .{list.len}),
            .text => return writer.writeAll("one of them"),
            else => {},
        },
        .time => if (reply == .integer and reply.integer > 0) return writer.writeAll("(time)"),
    }
    if (std.ascii.eqlIgnoreCase(words[0], "XPENDING") and words.len > 3) {
        return writePending(writer, reply);
    }
    try writePlain(writer, reply, hasScores(words));
}

/// Without the idle time of each entry.
fn writePending(writer: *Writer, reply: Reply) !void {
    if (reply != .array) return writePlain(writer, reply, false);
    for (reply.array) |entry| {
        if (entry != .array or entry.array.len != 4) return writePlain(writer, reply, false);
        for ([_]usize{ 0, 1, 3 }) |index| try writePlain(writer, entry.array[index], false);
        try writer.writeByte(';');
    }
}

fn writePlain(writer: *Writer, reply: Reply, has_scores: bool) Writer.Error!void {
    switch (reply) {
        .status => |text| try writer.print("+{s}", .{text}),
        .failure => |text| try writer.print("-{s}", .{text}),
        .integer => |number| if (isTime(number))
            try writer.writeAll("(time)")
        else
            try writer.print("({d})", .{number}),
        .text => |text| if (has_scores) {
            try writer.writeByte('"');
            try writeScore(writer, text);
            try writer.writeByte('"');
        } else try writer.print("\"{f}\"", .{std.zig.fmtString(text)}),
        .nothing => try writer.writeAll("nil"),
        .array => |list| try writeList(writer, "[]", list, has_scores),
        .set => |list| try writeList(writer, "~[]", list, has_scores),
        .map => |list| try writeList(writer, "{}", list, has_scores),
        .double => |text| {
            try writer.writeByte(',');
            try writeScore(writer, text);
        },
        .boolean => |is_true| try writer.writeAll(if (is_true) "true" else "false"),
    }
}

/// The same text for a score from both. Redis 7.0 writes 17 digits, and a power of ten if the score
/// is large. Newer ones write as few digits as tell it apart from others, like zoltraak. Redis keeps
/// the sign of a zero in a large set, and loses it in a small one.
fn writeScore(writer: *Writer, text: []const u8) !void {
    if (std.mem.eql(u8, text, "-0")) return writer.writeByte('0');
    const is_long = text.len > 15 and std.mem.findNone(u8, text, "0123456789.e+-") == null;
    const score = if (is_long) std.fmt.parseFloat(f64, text) catch null else null;
    if (score) |number| return writer.print("{d}", .{number});
    try writer.print("{f}", .{std.zig.fmtString(text)});
}

/// Whether the reply has scores or distances. Other texts have to be the same in each letter.
fn hasScores(words: []const []const u8) bool {
    for ([_][]const u8{ "Z", "BZ", "GEO" }) |start| {
        if (std.ascii.startsWithIgnoreCase(words[0], start)) return true;
    }
    return false;
}

/// Milliseconds since 1970 in the years around this one. XINFO says when a client was last there.
fn isTime(number: i64) bool {
    return number > 1_700_000_000_000 and number < 2_500_000_000_000;
}

fn writeList(
    writer: *Writer,
    brackets: []const u8,
    list: []const Reply,
    has_scores: bool,
) !void {
    try writer.writeAll(brackets[0 .. brackets.len - 1]);
    var skips_value = false;
    for (list, 0..) |reply, index| {
        const is_field = !skips_value and reply == .text and isVarying(reply.text);
        defer skips_value = is_field;
        if (is_field or skips_value) continue;
        if (index > 0) try writer.writeByte(' ');
        try writePlain(writer, reply, has_scores);
    }
    try writer.writeByte(brackets[brackets.len - 1]);
}

/// Whether the field of XINFO with this name depends on the time or on how streams are stored, or
/// is there since Redis 7.2.
fn isVarying(name: []const u8) bool {
    for ([_][]const u8{
        "idle", "inactive", "active-time", "radix-tree-keys", "radix-tree-nodes",
    }) |varying| if (std.mem.eql(u8, name, varying)) return true;
    return false;
}

fn writeSorted(
    arena: Allocator,
    writer: *Writer,
    reply: Reply,
    has_scores: bool,
) Allocator.Error!void {
    const list = switch (reply) {
        .array, .set => |list| list,
        else => return writePlain(writer, reply, has_scores) catch error.OutOfMemory,
    };
    const texts = try arena.alloc([]const u8, list.len);
    for (list, texts) |element, *text| {
        var line: Writer.Allocating = .init(arena);
        // The elements of SCAN are a list beside the cursor
        try writeSorted(arena, &line.writer, element, has_scores);
        text.* = line.written();
    }
    std.mem.sort([]const u8, texts, {}, lessThan);
    writer.writeByte('[') catch return error.OutOfMemory;
    for (texts) |text| writer.print("{s} ", .{text}) catch return error.OutOfMemory;
    writer.writeByte(']') catch return error.OutOfMemory;
}

pub fn lessThan(_: void, a: []const u8, b: []const u8) bool {
    return std.mem.lessThan(u8, a, b);
}

test "what servers may choose does not show" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const ab: Reply = .{ .array = &.{ .{ .text = "a" }, .{ .text = "b" } } };
    const ba: Reply = .{ .array = &.{ .{ .text = "b" }, .{ .text = "a" } } };
    const max_score = "\"9223372036854776000\"";
    for ([_]struct { []const []const u8, Reply, []const u8 }{
        .{ &.{ "LRANGE", "k", "0", "-1" }, ba, "[\"b\" \"a\"]" },
        .{ &.{ "SMEMBERS", "k" }, ab, "[\"a\" \"b\" ]" },
        .{ &.{ "smembers", "k" }, ba, "[\"a\" \"b\" ]" },
        .{ &.{ "SRANDMEMBER", "k", "2" }, ba, "[2 of them]" },
        .{ &.{ "GEORADIUS", "k", "1", "1", "1", "km" }, ba, "[\"a\" \"b\" ]" },
        .{ &.{ "GEORADIUS", "k", "1", "1", "1", "km", "desc" }, ba, "[\"b\" \"a\"]" },
        .{ &.{ "ZSCORE", "k", "a" }, .{ .text = "9.2233720368547758e+18" }, max_score },
        .{ &.{ "GET", "k" }, .{ .text = "3.4790999562306982" }, "\"3.4790999562306982\"" },
        .{ &.{ "TTL", "k" }, .{ .integer = 99 }, "(time)" },
        .{ &.{ "TTL", "k" }, .{ .integer = -1 }, "(-1)" },
        .{
            &.{ "XINFO", "CONSUMERS", "k", "g" },
            .{ .array = &.{ .{ .text = "idle" }, .{ .integer = 7 }, .{ .text = "pending" } } },
            "[ \"pending\"]",
        },
    }) |case| {
        var text: Writer.Allocating = .init(arena);
        try write(arena, &text.writer, case[0], case[1]);
        try std.testing.expectEqualStrings(case[2], text.written());
    }
}
