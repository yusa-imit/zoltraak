//! A line of words as people type it, such as `SET key "a value"`.
//!
//! Allocation: only `split` allocates, the list of the words. They are written over the line.

const std = @import("std");
const testing = std.testing;

const Text = []const u8;

/// Where a word is in its line.
pub const Word = struct { start: usize, len: usize };

pub const Error = error{UnbalancedQuotes};

/// Takes the next word, which may be in quotes, from `pos` on. What it stands for is not longer
/// than how it is written, so that is where it goes. Null at the end of the line.
pub fn next(line: []u8, pos: *usize) Error!?Word {
    while (pos.* < line.len and std.ascii.isWhitespace(line[pos.*])) pos.* += 1;
    if (pos.* == line.len) return null;
    const start = pos.*;
    var len: usize = 0;
    var quote: ?u8 = null;
    while (pos.* < line.len) {
        const byte = line[pos.*];
        var value = byte;
        pos.* += 1;
        if (quote) |end| {
            if (byte == end) {
                // The next word needs a space before it
                const is_end = pos.* == line.len or std.ascii.isWhitespace(line[pos.*]);
                return if (is_end) .{ .start = start, .len = len } else error.UnbalancedQuotes;
            }
            if (byte == '\\') value = takeEscape(line, pos, end);
        } else {
            if (std.ascii.isWhitespace(byte)) return .{ .start = start, .len = len };
            if (byte == '"' or byte == '\'') {
                quote = byte;
                continue;
            }
        }
        line[start + len] = value;
        len += 1;
    }
    return if (quote == null) .{ .start = start, .len = len } else error.UnbalancedQuotes;
}

/// What the characters after a backslash stand for. In single quotes only `\'` is special.
fn takeEscape(line: Text, pos: *usize, quote: u8) u8 {
    if (pos.* == line.len) return '\\';
    const byte = line[pos.*];
    if (quote == '\'') {
        if (byte != '\'') return '\\';
        pos.* += 1;
        return byte;
    }
    pos.* += 1;
    if (byte == 'x' and pos.* + 2 <= line.len) {
        if (std.fmt.parseInt(u8, line[pos.*..][0..2], 16)) |value| {
            pos.* += 2;
            return value;
        } else |_| {}
    }
    return switch (byte) {
        'n' => '\n',
        'r' => '\r',
        't' => '\t',
        'b' => 0x08,
        'a' => 0x07,
        else => byte,
    };
}

/// All words of a line.
pub fn split(gpa: std.mem.Allocator, line: []u8) (Error || error{OutOfMemory})![]const Text {
    var words: std.ArrayList(Text) = .empty;
    errdefer words.deinit(gpa);
    var pos: usize = 0;
    while (try next(line, &pos)) |word| try words.append(gpa, line[word.start..][0..word.len]);
    return words.toOwnedSlice(gpa);
}

/// Writes the words as a server takes them best, whatever is in them.
pub fn writeRequest(writer: *std.Io.Writer, words: []const Text) std.Io.Writer.Error!void {
    try writer.print("*{d}\r\n", .{words.len});
    for (words) |word| try writer.print("${d}\r\n{s}\r\n", .{ word.len, word });
}

test "words may have quotes and escapes" {
    const cases = [_]struct { Text, []const Text }{
        .{ "", &.{} },
        .{ "  \t ", &.{} },
        .{ " GET  a\t", &.{ "GET", "a" } },
        .{ "SET k \"a \\\"b\\\" \\x41\\n\"", &.{ "SET", "k", "a \"b\" A\n" } },
        .{ "SET k 'it\\'s \\n'", &.{ "SET", "k", "it's \\n" } },
        .{ "SET k ''", &.{ "SET", "k", "" } },
        .{ "\"\\r\\t\\b\\a\\\\\\q\\xzz\"", &.{"\r\t\x08\x07\\qxzz"} },
    };
    for (cases) |case| {
        var arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena.deinit();
        const line = try arena.allocator().dupe(u8, case[0]);
        try testing.expectEqualDeep(case[1], try split(arena.allocator(), line));
    }
}

test "quotes have to end, and before a space" {
    for ([_]Text{ "GET \"k", "GET \"k\"v", "GET 'k", "'" }) |text| {
        const line = try testing.allocator.dupe(u8, text);
        defer testing.allocator.free(line);
        try testing.expectError(error.UnbalancedQuotes, split(testing.allocator, line));
    }
}
