//! What a server replies, read and shown.
//!
//! Allocation: whatever a reply holds is in the arena that it was read with.

const std = @import("std");
const testing = std.testing;

const Allocator = std.mem.Allocator;
const Io = std.Io;
const Stringify = std.json.Stringify;
const Text = []const u8;
const WriteError = Io.Writer.Error;

pub const Format = enum { terminal, raw, csv, json };

pub const Reply = union(enum) {
    status: Text,
    failure: Text,
    integer: i64,
    /// A number that is no `i64`, as the server has written it.
    double: Text,
    big_number: Text,
    boolean: bool,
    text: Text,
    /// Is meant for people, with lines of its own.
    verbatim: Text,
    nil,
    array: []const Reply,
    set: []const Reply,
    push: []const Reply,
    /// Each key, and the value behind it.
    map: []const Reply,

    /// Replies within replies, of which the server sends no more than a few.
    const depth_max = 128;

    pub const ReadError = error{ InvalidReply, EndOfStream, ReadFailed, OutOfMemory };

    /// Waits for the next reply.
    pub fn read(arena: Allocator, reader: *Io.Reader) ReadError!Reply {
        return readNested(arena, reader, 0);
    }

    fn readNested(arena: Allocator, reader: *Io.Reader, depth: u8) ReadError!Reply {
        if (depth == depth_max) return error.InvalidReply;
        const line = try readLine(arena, reader);
        if (line.len == 0) return error.InvalidReply;
        const rest = line[1..];
        return switch (line[0]) {
            '+' => .{ .status = rest },
            '-' => .{ .failure = rest },
            ':' => .{ .integer = try parse(i64, rest) },
            ',' => .{ .double = rest },
            '(' => .{ .big_number = rest },
            '#' => .{ .boolean = std.mem.eql(u8, rest, "t") },
            '_' => .nil,
            '$' => if (try parse(i64, rest) < 0) .nil else .{
                .text = try readText(arena, reader, rest),
            },
            '!' => .{ .failure = try readText(arena, reader, rest) },
            '=' => {
                // Three letters say what it is, such as `txt:`.
                const text = try readText(arena, reader, rest);
                return if (text.len < 4) error.InvalidReply else .{ .verbatim = text[4..] };
            },
            '*' => if (try parse(i64, rest) < 0) .nil else .{
                .array = try readMany(arena, reader, try parse(usize, rest), depth),
            },
            '~' => .{ .set = try readMany(arena, reader, try parse(usize, rest), depth) },
            '>' => .{ .push = try readMany(arena, reader, try parse(usize, rest), depth) },
            '%' => .{ .map = try readPairs(arena, reader, rest, depth) },
            // What it says about the reply behind it is of no use here.
            '|' => {
                _ = try readPairs(arena, reader, rest, depth);
                return readNested(arena, reader, depth + 1);
            },
            else => error.InvalidReply,
        };
    }

    fn readPairs(
        arena: Allocator,
        reader: *Io.Reader,
        count: Text,
        depth: u8,
    ) ReadError![]const Reply {
        const doubled = std.math.mul(usize, try parse(usize, count), 2) catch {
            return error.InvalidReply;
        };
        return readMany(arena, reader, doubled, depth);
    }

    fn readMany(
        arena: Allocator,
        reader: *Io.Reader,
        count: usize,
        depth: u8,
    ) ReadError![]const Reply {
        // The count is only what somebody says, so the list grows with what comes.
        var replies: std.ArrayList(Reply) = .empty;
        for (0..count) |_| try replies.append(arena, try readNested(arena, reader, depth + 1));
        return replies.items;
    }

    fn readText(arena: Allocator, reader: *Io.Reader, length: Text) ReadError!Text {
        var text: Io.Writer.Allocating = .init(arena);
        reader.streamExact(&text.writer, try parse(usize, length)) catch |err| switch (err) {
            error.WriteFailed => return error.OutOfMemory,
            error.EndOfStream, error.ReadFailed => |other| return other,
        };
        const end = try reader.takeArray(2);
        if (!std.mem.eql(u8, end, "\r\n")) return error.InvalidReply;
        return text.written();
    }

    fn readLine(arena: Allocator, reader: *Io.Reader) ReadError!Text {
        var line: Io.Writer.Allocating = .init(arena);
        _ = reader.streamDelimiter(&line.writer, '\n') catch |err| switch (err) {
            error.WriteFailed => return error.OutOfMemory,
            error.EndOfStream, error.ReadFailed => |other| return other,
        };
        reader.toss(1);
        return std.mem.cutSuffix(u8, line.written(), "\r") orelse error.InvalidReply;
    }

    fn parse(comptime Int: type, text: Text) error{InvalidReply}!Int {
        return std.fmt.parseInt(Int, text, 10) catch error.InvalidReply;
    }

    /// Shows a reply and ends the line.
    pub fn write(reply: Reply, writer: *Io.Writer, format: Format) WriteError!void {
        switch (format) {
            .terminal => return reply.writeForTerminal(writer, 0),
            .raw => try reply.writeRaw(writer),
            .csv => try reply.writeCsv(writer),
            .json => {
                var json: Stringify = .{ .writer = writer };
                try reply.writeJson(&json);
            },
        }
        try writer.writeByte('\n');
    }

    /// As redis-cli does: everything says what it is, and has a number if there are several.
    fn writeForTerminal(reply: Reply, writer: *Io.Writer, indent: usize) WriteError!void {
        const replies = switch (reply) {
            .array, .set, .push, .map => |replies| replies,
            else => return reply.writeLine(writer),
        };
        const step: usize = if (reply == .map) 2 else 1;
        const width = std.fmt.count("{d}", .{replies.len / step});
        const sign: u8 = switch (reply) {
            .map => '#',
            .set => '~',
            else => ')',
        };
        if (replies.len == 0) {
            const name = if (reply == .map) "hash" else @tagName(reply);
            return writer.print("(empty {s})\n", .{name});
        }
        for (0..replies.len / step) |index| {
            if (index > 0) try writer.splatByteAll(' ', indent);
            try writer.print("{[number]d:>[width]}{[sign]c} ", .{
                .number = index + 1,
                .width = width,
                .sign = sign,
            });
            const inner = indent + width + 2;
            if (reply == .map) {
                try replies[index * 2].writeWord(writer);
                try writer.writeAll(" => ");
                if (!replies[index * 2 + 1].isOneLine()) {
                    try writer.writeByte('\n');
                    try writer.splatByteAll(' ', inner);
                }
            }
            try replies[index * step + step - 1].writeForTerminal(writer, inner);
        }
    }

    fn isOneLine(reply: Reply) bool {
        return switch (reply) {
            .array, .set, .push => |replies| replies.len == 0 or
                (replies.len == 1 and replies[0].isOneLine()),
            .map => |replies| replies.len == 0 or (replies.len == 2 and replies[1].isOneLine()),
            else => true,
        };
    }

    fn writeLine(reply: Reply, writer: *Io.Writer) WriteError!void {
        try reply.writeWord(writer);
        // It has its line ends already.
        if (reply == .verbatim and std.mem.endsWith(u8, reply.verbatim, "\n")) return;
        try writer.writeByte('\n');
    }

    /// What is no list, or a list that is the key of a map.
    fn writeWord(reply: Reply, writer: *Io.Writer) WriteError!void {
        switch (reply) {
            .status, .verbatim => |text| try writer.writeAll(text),
            .failure => |text| try writer.print("(error) {s}", .{text}),
            .integer => |number| try writer.print("(integer) {d}", .{number}),
            .double => |text| try writer.print("(double) {s}", .{text}),
            .big_number => |text| try writer.print("(big number) {s}", .{text}),
            .boolean => |is_true| try writer.print("({})", .{is_true}),
            .nil => try writer.writeAll("(nil)"),
            .text => |text| try writeQuoted(writer, text),
            .array, .set, .push, .map => try writer.print("({t})", .{reply}),
        }
    }

    /// Only what the server has said, a line for each part of it.
    fn writeRaw(reply: Reply, writer: *Io.Writer) WriteError!void {
        switch (reply) {
            .nil => {},
            .integer => |number| try writer.print("{d}", .{number}),
            .boolean => |is_true| try writer.print("({})", .{is_true}),
            .status, .failure, .double, .big_number, .text, .verbatim => |text| {
                try writer.writeAll(text);
            },
            .array, .set, .push, .map => |replies| for (replies, 0..) |item, index| {
                if (index > 0) try writer.writeByte('\n');
                try item.writeRaw(writer);
            },
        }
    }

    /// A line of fields. What is in a list within a list is a field like the others.
    fn writeCsv(reply: Reply, writer: *Io.Writer) WriteError!void {
        switch (reply) {
            .nil, .integer, .boolean, .double, .big_number => try reply.writeRaw(writer),
            .failure => |text| {
                try writer.writeAll("ERROR,");
                try writeField(writer, text);
            },
            .status, .text, .verbatim => |text| try writeField(writer, text),
            .array, .set, .push, .map => |replies| for (replies, 0..) |item, index| {
                if (index > 0) try writer.writeByte(',');
                try item.writeCsv(writer);
            },
        }
    }

    fn writeJson(reply: Reply, json: *Stringify) WriteError!void {
        switch (reply) {
            .nil => try json.write(null),
            .integer => |number| try json.write(number),
            .boolean => |is_true| try json.write(is_true),
            // JSON has no word for what is no number.
            .double, .big_number => |text| {
                const is_number = std.mem.findNone(u8, text, "+-.0123456789e") == null;
                if (is_number) try json.print("{s}", .{text}) else try json.write(text);
            },
            .status, .text, .verbatim => |text| try writeJsonText(json, text),
            .failure => |text| {
                try json.beginObject();
                try json.objectField("error");
                try writeJsonText(json, text);
                try json.endObject();
            },
            .array, .set, .push => |replies| {
                try json.beginArray();
                for (replies) |item| try item.writeJson(json);
                try json.endArray();
            },
            .map => |replies| {
                try json.beginObject();
                for (0..replies.len / 2) |index| {
                    try json.beginObjectFieldRaw();
                    try replies[index * 2].writeJsonKey(json.writer);
                    json.endObjectFieldRaw();
                    try replies[index * 2 + 1].writeJson(json);
                }
                try json.endObject();
            },
        }
    }

    fn writeJsonKey(key: Reply, writer: *Io.Writer) WriteError!void {
        switch (key) {
            .status, .text, .verbatim => |text| try writeJsonString(writer, text),
            .integer => |number| try writer.print("\"{d}\"", .{number}),
            else => try writer.writeAll("\"\""),
        }
    }
};

fn writeJsonText(json: *Stringify, text: Text) WriteError!void {
    try json.beginWriteRaw();
    try writeJsonString(json.writer, text);
    json.endWriteRaw();
}

/// JSON is UTF-8, so a byte of another kind is a U+FFFD.
fn writeJsonString(writer: *Io.Writer, text: Text) WriteError!void {
    try writer.writeByte('"');
    var rest = text;
    while (rest.len > 0) {
        const length = std.unicode.utf8ByteSequenceLength(rest[0]) catch 0;
        const is_valid = length > 0 and length <= rest.len and
            std.unicode.utf8ValidateSlice(rest[0..length]);
        if (is_valid) {
            try Stringify.encodeJsonStringChars(rest[0..length], .{}, writer);
        } else {
            try writer.writeAll("\u{fffd}");
        }
        rest = rest[if (is_valid) length else 1..];
    }
    try writer.writeByte('"');
}

/// As it could stand in a command, so that every byte can be seen.
fn writeQuoted(writer: *Io.Writer, text: Text) WriteError!void {
    try writer.writeByte('"');
    for (text) |byte| switch (byte) {
        '\\', '"' => try writer.print("\\{c}", .{byte}),
        '\n' => try writer.writeAll("\\n"),
        '\r' => try writer.writeAll("\\r"),
        '\t' => try writer.writeAll("\\t"),
        0x07 => try writer.writeAll("\\a"),
        0x08 => try writer.writeAll("\\b"),
        else => if (std.ascii.isPrint(byte)) {
            try writer.writeByte(byte);
        } else {
            try writer.print("\\x{x:0>2}", .{byte});
        },
    };
    try writer.writeByte('"');
}

fn writeField(writer: *Io.Writer, text: Text) WriteError!void {
    if (std.mem.findAny(u8, text, ",\"\r\n") == null) return writer.writeAll(text);
    try writer.writeByte('"');
    var parts = std.mem.splitScalar(u8, text, '"');
    try writer.writeAll(parts.first());
    while (parts.next()) |part| try writer.print("\"\"{s}", .{part});
    try writer.writeByte('"');
}

fn expectShown(sent: Text, format: Format, expected: Text) !void {
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var reader: Io.Reader = .fixed(sent);
    const reply: Reply = try .read(arena.allocator(), &reader);
    try testing.expectEqual(0, reader.bufferedLen());
    var shown: Io.Writer.Allocating = .init(arena.allocator());
    try reply.write(&shown.writer, format);
    try testing.expectEqualStrings(expected, shown.written());
}

/// Two lists in a list, of which the first has ten members.
const nested = "*3\r\n*10\r\n:0\r\n:0\r\n:0\r\n:0\r\n:0\r\n:0\r\n:0\r\n:0\r\n:0\r\n:0\r\n" ++
    "*2\r\n+a\r\n*1\r\n$1\r\nb\r\n*0\r\n";

test "what a terminal shows is what redis-cli shows" {
    const cases = [_][2]Text{
        .{ "+OK\r\n", "OK\n" },
        .{ "-ERR bad\r\n", "(error) ERR bad\n" },
        .{ "!7\r\nERR a\nb\r\n", "(error) ERR a\nb\n" },
        .{ ":-3\r\n", "(integer) -3\n" },
        .{ ",1.5\r\n", "(double) 1.5\n" },
        .{ "#t\r\n", "(true)\n" },
        .{ "$-1\r\n", "(nil)\n" },
        .{ "*-1\r\n", "(nil)\n" },
        .{ "_\r\n", "(nil)\n" },
        .{ "$0\r\n\r\n", "\"\"\n" },
        .{ "$10\r\na\"\\\r\n\t\x00\xed\x07\x08\r\n", "\"a\\\"\\\\\\r\\n\\t\\x00\\xed\\a\\b\"\n" },
        .{ "=8\r\ntxt:a\r\nb\r\n", "a\r\nb\n" },
        .{ "=8\r\ntxt:a\nb\n\r\n", "a\nb\n" },
        .{ "*0\r\n", "(empty array)\n" },
        .{ "~0\r\n", "(empty set)\n" },
        .{ "%0\r\n", "(empty hash)\n" },
        .{ "~2\r\n:1\r\n:2\r\n", "1~ (integer) 1\n2~ (integer) 2\n" },
        .{
            "%2\r\n$1\r\na\r\n*2\r\n:1\r\n:2\r\n+b\r\n_\r\n",
            "1# \"a\" => \n   1) (integer) 1\n   2) (integer) 2\n2# b => (nil)\n",
        },
        .{ "%1\r\n:1\r\n%1\r\n+b\r\n*0\r\n", "1# (integer) 1 => 1# b => (empty array)\n" },
        // What is said about a reply is left out.
        .{ "|1\r\n+ttl\r\n:9\r\n:1\r\n", "(integer) 1\n" },
        .{
            nested,
            \\1)  1) (integer) 0
            \\    2) (integer) 0
            \\    3) (integer) 0
            \\    4) (integer) 0
            \\    5) (integer) 0
            \\    6) (integer) 0
            \\    7) (integer) 0
            \\    8) (integer) 0
            \\    9) (integer) 0
            \\   10) (integer) 0
            \\2) 1) a
            \\   2) 1) "b"
            \\3) (empty array)
            \\
        },
    };
    for (cases) |case| try expectShown(case[0], .terminal, case[1]);
}

test "replies for other programs" {
    const text = "$5\r\na,\"\n\xff\r\n";
    const map = "%2\r\n$1\r\na\r\n*2\r\n:1\r\n_\r\n:7\r\n#f\r\n";
    const Case = struct { Text, Text, Text, Text };
    for ([_]Case{
        .{ text, "a,\"\n\xff\n", "\"a,\"\"\n\xff\"\n", "\"a,\\\"\\n\u{fffd}\"\n" },
        .{ "$6\r\n서울\r\n", "서울\n", "서울\n", "\"서울\"\n" },
        .{ "-A \"\r\n", "A \"\n", "ERROR,\"A \"\"\"\n", "{\"error\":\"A \\\"\"}\n" },
        .{ "$-1\r\n", "\n", "\n", "null\n" },
        .{ ",inf\r\n", "inf\n", "inf\n", "\"inf\"\n" },
        .{ ",1e+20\r\n", "1e+20\n", "1e+20\n", "1e+20\n" },
        .{ map, "a\n1\n\n7\n(false)\n", "a,1,,7,(false)\n", "{\"a\":[1,null],\"7\":false}\n" },
    }) |case| {
        const sent, const raw, const csv, const json = case;
        try expectShown(sent, .raw, raw);
        try expectShown(sent, .csv, csv);
        try expectShown(sent, .json, json);
    }
}

test "a reply that is wrong or ends early is an error" {
    const levels: [200][4]u8 = @splat("*1\r\n".*);
    const deep: Text = @ptrCast(&levels);
    const cases = [_]struct { Reply.ReadError, Text }{
        .{ error.InvalidReply, "?x\r\n" },
        .{ error.InvalidReply, "\r\n" },
        .{ error.InvalidReply, "+OK\n" },
        .{ error.InvalidReply, ":1x\r\n" },
        .{ error.InvalidReply, "$1\r\nabc\r\n" },
        .{ error.InvalidReply, "=2\r\nab\r\n" },
        .{ error.InvalidReply, "%18446744073709551615\r\n" },
        .{ error.InvalidReply, deep },
        .{ error.EndOfStream, "" },
        .{ error.EndOfStream, "+OK" },
        .{ error.EndOfStream, "$5\r\nab" },
        .{ error.EndOfStream, "*9223372036854775807\r\n:1\r\n" },
    };
    for (cases) |case| {
        const expected, const sent = case;
        var arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena.deinit();
        var reader: Io.Reader = .fixed(sent);
        try testing.expectError(expected, Reply.read(arena.allocator(), &reader));
    }
}
