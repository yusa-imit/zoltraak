//! Takes the requests of a client out of the bytes that it sends.
//!
//! TCP keeps the order of the bytes but not where one write ends: a read may bring a part of a
//! request, a whole one, or many. So this keeps what has arrived until a request is complete, and
//! goes on where it stopped when more arrives. A long request is never read twice.
//!
//! A request is an array of bulk strings, or, as from telnet, a line of words.
//!
//! Allocation: what has arrived and is not used up yet, plus two integers per word of the request
//! that arrives. Both grow with what the client has really sent, not with what it announces. The
//! words of a request point into these bytes.

const std = @import("std");
const assert = std.debug.assert;
const Allocator = std.mem.Allocator;
const Parser = @import("../protocol/parser.zig").Parser;
const RespValue = @import("../protocol/parser.zig").RespValue;

/// Longest line: a request of plain words, or the length of an array or of a string.
pub const line_len_max = 64 * 1024;

/// Longest request, as the default `client-query-buffer-limit` of Redis.
pub const request_len_max = 1024 * 1024 * 1024;

/// Free space for the first read of a client. Most clients never need more.
const read_len_min = 4 * 1024;

/// Free space once a read has filled all there was: more seems to be on its way.
const read_len_more = 16 * 1024;

/// Memory that a client keeps while nothing of a request is there.
const idle_len_max = 64 * 1024;

pub const Error = error{ ProtocolError, OutOfMemory };

/// A word of the request that arrives, counted from the start of the request.
const Word = struct { start: usize, len: usize };

pub const RequestReader = struct {
    gpa: Allocator,
    /// All that has arrived and may still be needed.
    received: std.ArrayList(u8) = .empty,
    /// Where the request starts that is read now.
    start: usize = 0,
    /// Up to where that request has been read.
    pos: usize = 0,
    /// The words of that request so far.
    words: std.ArrayList(Word) = .empty,
    /// How many words that request has. Null until its first line is there.
    word_count: ?usize = null,
    /// Length of the word that arrives. Null until its line is there.
    word_len: ?usize = null,
    /// A longer word ends the connection.
    word_len_max: u64 = Parser.bulk_len_max,
    /// Whether the last read has filled all the space it had.
    filled: bool = false,
    /// After `error.ProtocolError`: what to tell the client before it is disconnected.
    problem: []const u8 = "",
    problem_buffer: [48]u8 = undefined,

    pub fn init(gpa: Allocator) RequestReader {
        return .{ .gpa = gpa };
    }

    pub fn deinit(self: *RequestReader) void {
        self.received.deinit(self.gpa);
        self.words.deinit(self.gpa);
    }

    /// Where to put the next bytes of the client. Say with `advance` how many there were. The
    /// words that `next` has returned are gone after this.
    pub fn space(self: *RequestReader) Allocator.Error![]u8 {
        assert(self.start <= self.pos and self.pos <= self.received.items.len);
        // Drop the requests that are done
        self.received.replaceRangeAssumeCapacity(0, self.start, &.{});
        self.pos -= self.start;
        self.start = 0;
        if (self.received.items.len == 0 and self.received.capacity > idle_len_max) {
            self.received.clearAndFree(self.gpa);
        }

        const len_min: usize = if (self.filled) read_len_more else read_len_min;
        if (self.received.capacity - self.received.items.len < len_min) {
            try self.received.ensureUnusedCapacity(self.gpa, len_min);
        }
        return self.received.unusedCapacitySlice();
    }

    /// `len` bytes have arrived in the `space`.
    pub fn advance(self: *RequestReader, len: usize) void {
        self.filled = len == self.received.capacity - self.received.items.len;
        self.received.items.len += len;
        assert(self.received.items.len <= self.received.capacity);
    }

    /// How much of what has arrived is not part of a request that `next` has returned.
    pub fn unreadLen(self: *const RequestReader) usize {
        return self.received.items.len - self.start;
    }

    /// The next request, or null if more has to arrive first. The list of words is allocated with
    /// `arena`, the words themselves last until the next call of `space`. After an error there is
    /// no way to find the next request: tell the client the `problem` and disconnect it.
    pub fn next(self: *RequestReader, arena: Allocator) Error!?[]const RespValue {
        // Empty requests get no reply
        while (self.pos < self.received.items.len or self.word_count != null) {
            if (!try self.readRequest()) return null;
            defer self.endRequest();
            if (self.words.items.len == 0) continue;

            const values = try arena.alloc(RespValue, self.words.items.len);
            const bytes = self.received.items[self.start..];
            for (values, self.words.items) |*value, word| {
                value.* = .{ .bulk_string = bytes[word.start..][0..word.len] };
            }
            return values;
        }
        return null;
    }

    fn endRequest(self: *RequestReader) void {
        self.start = self.pos;
        self.word_count = null;
        self.word_len = null;
        self.words.clearRetainingCapacity();
        if (self.words.capacity > idle_len_max / @sizeOf(Word)) {
            self.words.clearAndFree(self.gpa);
        }
    }

    /// Read on in the request that starts at `start`. Returns whether it is complete.
    fn readRequest(self: *RequestReader) Error!bool {
        if (self.received.items.len - self.start > request_len_max) {
            return self.fail("too big request");
        }
        if (self.word_count == null) {
            const is_array = self.received.items[self.start] == '*';
            if (!is_array) return self.readPlainWords();
            const line = try self.takeLine("too big mbulk count string") orelse return false;
            const count = parseLength(line[1..]) orelse
                return self.fail("invalid multibulk length");
            if (count > Parser.multibulk_count_max) return self.fail("invalid multibulk length");
            self.word_count = @intCast(@max(count, 0));
        }
        while (self.words.items.len < self.word_count.?) {
            if (!try self.readWord()) return false;
        }
        return true;
    }

    /// Read the next bulk string. Returns whether it is there as a whole.
    fn readWord(self: *RequestReader) Error!bool {
        if (self.word_len == null) {
            if (self.pos == self.received.items.len) return false;
            const kind = self.received.items[self.pos];
            if (kind != '$') return self.failUnexpected(kind);
            const line = try self.takeLine("too big bulk count string") orelse return false;
            const len = parseLength(line[1..]) orelse return self.fail("invalid bulk length");
            if (len < 0 or len > self.word_len_max) return self.fail("invalid bulk length");
            self.word_len = @intCast(len);
        }
        const len = self.word_len.?;
        const rest = self.received.items[self.pos..];
        if (rest.len < len + 2) return false;
        if (!std.mem.eql(u8, rest[len..][0..2], "\r\n")) {
            return self.fail("expected CRLF after a bulk string");
        }
        try self.words.append(self.gpa, .{ .start = self.pos - self.start, .len = len });
        self.pos += len + 2;
        self.word_len = null;
        return true;
    }

    /// The line at `pos` without its end, or null if its end is not there yet.
    fn takeLine(self: *RequestReader, problem_too_long: []const u8) Error!?[]const u8 {
        const rest = self.received.items[self.pos..];
        const end = std.mem.findScalar(u8, rest[0..@min(rest.len, line_len_max)], '\n') orelse {
            if (rest.len >= line_len_max) return self.fail(problem_too_long);
            return null;
        };
        self.pos += end + 1;
        const len = if (end > 0 and rest[end - 1] == '\r') end - 1 else end;
        return rest[0..len];
    }

    /// Read a line such as `SET key "a value"`. Returns whether it is there as a whole.
    fn readPlainWords(self: *RequestReader) Error!bool {
        assert(self.pos == self.start);
        const line_len = (try self.takeLine("too big inline request") orelse return false).len;
        const line = self.received.items[self.start..][0..line_len];
        var pos: usize = 0;
        while (true) {
            while (pos < line.len and std.ascii.isWhitespace(line[pos])) pos += 1;
            if (pos == line.len) return true;
            const word = takePlainWord(line, &pos) orelse
                return self.fail("unbalanced quotes in request");
            // A web page can have a browser send requests to any port. The lines of such a request
            // must not run as commands.
            if (self.words.items.len == 0) for ([_][]const u8{ "POST", "Host:" }) |name| {
                if (std.ascii.eqlIgnoreCase(line[word.start..][0..word.len], name)) {
                    return self.fail("this is not an HTTP server");
                }
            };
            try self.words.append(self.gpa, word);
        }
    }

    fn fail(self: *RequestReader, problem: []const u8) error{ProtocolError} {
        self.problem = problem;
        return error.ProtocolError;
    }

    fn failUnexpected(self: *RequestReader, byte: u8) error{ProtocolError} {
        const shown = if (std.ascii.isPrint(byte)) byte else '?';
        const text = std.fmt.bufPrint(&self.problem_buffer, "expected '$', got '{c}'", .{shown});
        return self.fail(text catch |err| switch (err) {
            error.NoSpaceLeft => @panic("problem_buffer holds this text"),
        });
    }
};

/// Take the word at `pos.*`, which may be in quotes, out of `line`. What it stands for is not
/// longer than how it is written, so that is where it goes. Returns null if the quotes are wrong.
fn takePlainWord(line: []u8, pos: *usize) ?Word {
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
                if (pos.* < line.len and !std.ascii.isWhitespace(line[pos.*])) return null;
                return .{ .start = start, .len = len };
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
    return if (quote == null) .{ .start = start, .len = len } else null;
}

/// What the characters after a backslash stand for. In single quotes only `\'` is special.
fn takeEscape(line: []const u8, pos: *usize, quote: u8) u8 {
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

/// A decimal number, without the plus sign and underscores that `std.fmt.parseInt` would take.
fn parseLength(text: []const u8) ?i64 {
    const digits = if (std.mem.startsWith(u8, text, "-")) text[1..] else text;
    if (digits.len == 0) return null;
    for (digits) |digit| if (!std.ascii.isDigit(digit)) return null;
    return std.fmt.parseInt(i64, text, 10) catch null;
}

const testing = std.testing;

/// Gives `reader` the bytes in pieces of `piece_len` and checks the requests that come out.
fn expectRequests(
    input: []const u8,
    piece_len: usize,
    expected: []const []const []const u8,
) !void {
    var reader = RequestReader.init(testing.allocator);
    defer reader.deinit();
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var count: usize = 0;
    var rest = input;
    while (rest.len > 0) {
        const buffer = try reader.space();
        const len = @min(piece_len, rest.len, buffer.len);
        @memcpy(buffer[0..len], rest[0..len]);
        reader.advance(len);
        rest = rest[len..];
        while (try reader.next(arena)) |request| : (count += 1) {
            try testing.expect(count < expected.len);
            try testing.expectEqual(expected[count].len, request.len);
            for (expected[count], request) |word, value| {
                try testing.expectEqualStrings(word, value.bulk_string);
            }
        }
    }
    try testing.expectEqual(expected.len, count);
    try testing.expectEqual(@as(usize, 0), reader.unreadLen());
}

fn expectProblem(input: []const u8, problem: []const u8) !void {
    var reader = RequestReader.init(testing.allocator);
    defer reader.deinit();
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const buffer = try reader.space();
    @memcpy(buffer[0..input.len], input);
    reader.advance(input.len);
    try testing.expectError(error.ProtocolError, reader.next(arena_state.allocator()));
    try testing.expectEqualStrings(problem, reader.problem);
}

test "requests are the same however the bytes arrive" {
    const input = "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$5\r\na\r\nb\n\r\n" ++ // The value has line ends
        "*0\r\n*-1\r\n\r\n" ++ // Empty requests
        "PING\r\n" ++
        "*2\r\n$3\r\nGET\r\n$0\r\n\r\n" ++
        "  set  k 'two words'\n" ++
        "*1\r\n$4\r\nPING\r\n";
    const expected = [_][]const []const u8{
        &.{ "SET", "k", "a\r\nb\n" }, &.{"PING"},
        &.{ "GET", "" },              &.{ "set", "k", "two words" },
        &.{"PING"},
    };
    for (1..input.len + 1) |piece_len| try expectRequests(input, piece_len, &expected);
}

test "a request that is much longer than one read" {
    const gpa = testing.allocator;
    const value = try gpa.alloc(u8, 3 * 1024 * 1024);
    defer gpa.free(value);
    for (value, 0..) |*byte, i| byte.* = @truncate(i *% 31);
    const input = try std.fmt.allocPrint(
        gpa,
        "*2\r\n$4\r\nECHO\r\n${d}\r\n{s}\r\n*1\r\n$4\r\nPING\r\n",
        .{ value.len, value },
    );
    defer gpa.free(input);
    for ([_]usize{ 1000, 4096, input.len }) |piece_len| {
        try expectRequests(input, piece_len, &.{ &.{ "ECHO", value }, &.{"PING"} });
    }
}

test "a client does not keep the memory of a long request" {
    var reader = RequestReader.init(testing.allocator);
    defer reader.deinit();
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();

    const head = "*1\r\n$1000000\r\n";
    @memcpy((try reader.space())[0..head.len], head);
    reader.advance(head.len);
    var missing: usize = 1_000_002;
    while (missing > 0) {
        try testing.expect(try reader.next(arena_state.allocator()) == null);
        const buffer = try reader.space();
        const len = @min(buffer.len, missing);
        @memset(buffer[0..len], '\n');
        if (missing - len < 2) buffer[len - @min(len, 2 - (missing - len))] = '\r';
        reader.advance(len);
        missing -= len;
    }
    try testing.expect(reader.received.capacity > 1_000_000);
    try testing.expect(try reader.next(arena_state.allocator()) != null);
    _ = try reader.space();
    try testing.expect(reader.received.capacity <= idle_len_max);
}

test "what is not a request says what is wrong with it" {
    try expectProblem("*x\r\n", "invalid multibulk length");
    try expectProblem("*1_0\r\n", "invalid multibulk length");
    try expectProblem("*1048577\r\n", "invalid multibulk length");
    try expectProblem("*1\r\n:5\r\n", "expected '$', got ':'");
    try expectProblem("*1\r\n\x00", "expected '$', got '?'");
    try expectProblem("*1\r\n$-1\r\n", "invalid bulk length");
    try expectProblem("*1\r\n$+4\r\nPING\r\n", "invalid bulk length");
    try expectProblem("*1\r\n$536870913\r\n", "invalid bulk length");
    try expectProblem("*1\r\n$4\r\nPINGPONG", "expected CRLF after a bulk string");
    try expectProblem("GET \"k\r\n", "unbalanced quotes in request");
    try expectProblem("GET \"k\"v\r\n", "unbalanced quotes in request");
    try expectProblem("POST / HTTP/1.1\r\n", "this is not an HTTP server");
    try expectProblem("host: localhost:6379\r\n", "this is not an HTTP server");
}

test "a line without an end is refused once it is too long" {
    var reader = RequestReader.init(testing.allocator);
    defer reader.deinit();
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    var len: usize = 0;
    const problem = while (len <= line_len_max) {
        const buffer = try reader.space();
        @memset(buffer, 'x');
        reader.advance(buffer.len);
        len += buffer.len;
        const request = reader.next(arena_state.allocator()) catch break reader.problem;
        try testing.expect(request == null);
    } else "";
    try testing.expectEqualStrings("too big inline request", problem);
}

test "plain words may have quotes and escapes" {
    const line = "SET k \"a \\\"b\\\" \\x41\\n\"\n";
    try expectRequests(line, 100, &.{&.{ "SET", "k", "a \"b\" A\n" }});
    try expectRequests("SET k 'it\\'s \\n'\n", 100, &.{&.{ "SET", "k", "it's \\n" }});
    try expectRequests("SET k ''\n", 100, &.{&.{ "SET", "k", "" }});
}
