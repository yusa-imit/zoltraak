//! Regular expressions: whether a text has a part that a pattern describes.
//!
//! A search never goes back in the text. It follows every way through the pattern at once, so its
//! time is at most the length of the text times the size of the pattern, whatever they are. That is
//! why patterns have no references to groups and no look at what comes next.
//!
//! Patterns are written as for the Rust library that RedisJSON uses. `\d`, `\w`, `\s`, `\b` and
//! `(?i)` know the letters, digits and blanks of ASCII only. Classes of Unicode (`\pL`), classes
//! within classes and the flag `x` are errors.

const std = @import("std");

const Allocator = std.mem.Allocator;

/// Groups within groups. The parser calls itself for each.
const nesting_max = 100;

/// Bytes of a pattern.
const pattern_len_max = 16 * 1024;

/// What a pattern may grow to. `a{100}` counts a hundred times.
const steps_max = 2000;

pub const Regex = struct {
    steps: []const Step,
    /// Whether it can only be found at the start of a text.
    is_at_start: bool,

    pub const Error = error{ InvalidPattern, PatternTooLong, OutOfMemory };

    pub fn compile(arena: Allocator, pattern: []const u8) Error!Regex {
        if (pattern.len > pattern_len_max) return error.PatternTooLong;
        var parser: Parser = .{ .arena = arena, .left = pattern };
        try parser.either();
        if (parser.left.len > 0) return error.InvalidPattern;
        const steps = parser.steps.items;
        const is_at_start = steps.len > 0 and steps[0] == .assertion and
            steps[0].assertion == .text_start;
        try parser.steps.append(arena, .found);
        return .{ .steps = parser.steps.items, .is_at_start = is_at_start };
    }
};

/// Without a word of its own on what comes next, that is the next step.
const Step = union(enum) {
    /// Take this character.
    char: u21,
    /// Take one of these.
    set: Set,
    /// Go on only here.
    assertion: Assertion,
    /// Go on that many steps further, or before.
    jump: i32,
    /// Do both, go on with the next step and as after a jump.
    fork: i32,
    found,
};

const Assertion = enum { text_start, text_end, line_start, line_end, word_edge, no_word_edge };

/// From the first character to the second, with both.
const Range = [2]u21;

const Set = struct {
    ranges: []const Range,
    /// Whether it is all others.
    is_negated: bool = false,

    fn has(self: Set, char: u21) bool {
        for (self.ranges) |range| {
            if (char >= range[0] and char <= range[1]) return !self.is_negated;
        }
        return self.is_negated;
    }
};

const digits: []const Range = &.{.{ '0', '9' }};
const letters: []const Range = &.{ .{ 'A', 'Z' }, .{ 'a', 'z' } };
const word: []const Range = &.{ .{ '0', '9' }, .{ 'A', 'Z' }, .{ '_', '_' }, .{ 'a', 'z' } };
const blanks: []const Range = &.{ .{ '\t', '\r' }, .{ ' ', ' ' } };
const no_newline: Set = .{ .ranges = &.{.{ '\n', '\n' }}, .is_negated = true };

/// As in `[[:alpha:]]`.
const named_classes: std.StaticStringMap([]const Range) = .initComptime(.{
    .{ "alnum", &[_]Range{ .{ '0', '9' }, .{ 'A', 'Z' }, .{ 'a', 'z' } } },
    .{ "alpha", letters },
    .{ "ascii", &[_]Range{.{ 0, 127 }} },
    .{ "blank", &[_]Range{ .{ '\t', '\t' }, .{ ' ', ' ' } } },
    .{ "cntrl", &[_]Range{ .{ 0, 31 }, .{ 127, 127 } } },
    .{ "digit", digits },
    .{ "graph", &[_]Range{.{ '!', '~' }} },
    .{ "lower", &[_]Range{.{ 'a', 'z' }} },
    .{ "print", &[_]Range{.{ ' ', '~' }} },
    .{ "punct", &[_]Range{ .{ '!', '/' }, .{ ':', '@' }, .{ '[', '`' }, .{ '{', '~' } } },
    .{ "space", blanks },
    .{ "upper", &[_]Range{.{ 'A', 'Z' }} },
    .{ "word", word },
    .{ "xdigit", &[_]Range{ .{ '0', '9' }, .{ 'A', 'F' }, .{ 'a', 'f' } } },
});

/// Makes the steps while it reads. Jumps count from where they are, so steps can be moved and
/// copied together.
const Parser = struct {
    arena: Allocator,
    left: []const u8,
    steps: std.ArrayList(Step) = .empty,
    /// What is being repeated.
    copy: std.ArrayList(Step) = .empty,
    flags: Flags = .{},
    nesting: usize = 0,

    const Error = Regex.Error;
    const Flags = struct { any_case: bool = false, lines: bool = false, dot_is_all: bool = false };
    const Escape = union(enum) { char: u21, set: Set, assertion: Assertion };

    fn take(self: *Parser, expected: []const u8) bool {
        if (!std.mem.startsWith(u8, self.left, expected)) return false;
        self.left = self.left[expected.len..];
        return true;
    }

    fn expect(self: *Parser, expected: []const u8) Error!void {
        if (!self.take(expected)) return error.InvalidPattern;
    }

    fn takeChar(self: *Parser) Error!u21 {
        if (self.left.len == 0) return error.InvalidPattern;
        const len = std.unicode.utf8ByteSequenceLength(self.left[0]) catch
            return error.InvalidPattern;
        if (len > self.left.len) return error.InvalidPattern;
        const char = std.unicode.utf8Decode(self.left[0..len]) catch return error.InvalidPattern;
        self.left = self.left[len..];
        return char;
    }

    fn add(self: *Parser, step: Step) Error!void {
        if (self.steps.items.len >= steps_max) return error.PatternTooLong;
        try self.steps.append(self.arena, step);
    }

    fn either(self: *Parser) Error!void {
        if (self.nesting > nesting_max) return error.PatternTooLong;
        self.nesting += 1;
        defer self.nesting -= 1;
        var ends: std.ArrayList(usize) = .empty;
        while (true) {
            const start = self.steps.items.len;
            try self.sequence();
            if (!self.take("|")) break;
            const len = self.steps.items.len - start;
            try self.add(.found);
            try self.steps.insert(self.arena, start, .{ .fork = @intCast(len + 2) });
            try ends.append(self.arena, self.steps.items.len - 1);
        }
        for (ends.items) |end| {
            self.steps.items[end] = .{ .jump = @intCast(self.steps.items.len - end) };
        }
    }

    fn sequence(self: *Parser) Error!void {
        while (self.left.len > 0) {
            const start = self.steps.items.len;
            switch (self.left[0]) {
                '|', ')' => return,
                '*', '+', '?', '{' => return error.InvalidPattern,
                '(' => if (!try self.group()) continue,
                else => try self.single(),
            }
            while (try self.repetition()) |times| try self.repeat(start, times[0], times[1]);
        }
    }

    /// Returns false if it only had flags for what comes after it.
    fn group(self: *Parser) Error!bool {
        try self.expect("(");
        const flags = self.flags;
        if (self.take("?P<") or self.take("?<")) {
            const len = std.mem.indexOfScalar(u8, self.left, '>') orelse
                return error.InvalidPattern;
            // `(?<=` and `(?<!` look at what is before
            if (len == 0 or std.mem.indexOfScalar(u8, "=!", self.left[0]) != null) {
                return error.InvalidPattern;
            }
            self.left = self.left[len + 1 ..];
        } else if (self.take("?")) {
            if (!try self.readFlags()) return false;
        }
        try self.either();
        try self.expect(")");
        self.flags = flags;
        return true;
    }

    /// Returns false if the group is over with them.
    fn readFlags(self: *Parser) Error!bool {
        const len = std.mem.indexOfAny(u8, self.left, ":)") orelse return error.InvalidPattern;
        const names = self.left[0..len];
        const has_more = self.left[len] == ':';
        self.left = self.left[len + 1 ..];
        if (!has_more and len == 0) return error.InvalidPattern;
        if (std.mem.endsWith(u8, names, "-")) return error.InvalidPattern;
        var is_on = true;
        for (names, 0..) |name, index| {
            if (std.mem.indexOfScalar(u8, names[0..index], name) != null) {
                return error.InvalidPattern;
            }
            switch (name) {
                '-' => is_on = false,
                'i' => self.flags.any_case = is_on,
                'm' => self.flags.lines = is_on,
                's' => self.flags.dot_is_all = is_on,
                // Which of the longer and the shorter one is preferred makes no difference here
                'U' => {},
                'u' => if (!is_on) return error.InvalidPattern,
                else => return error.InvalidPattern,
            }
        }
        return has_more;
    }

    fn single(self: *Parser) Error!void {
        switch (try self.takeChar()) {
            '.' => try self.add(.{
                .set = if (self.flags.dot_is_all)
                    .{ .ranges = &.{}, .is_negated = true }
                else
                    no_newline,
            }),
            '^' => try self.add(.{
                .assertion = if (self.flags.lines) .line_start else .text_start,
            }),
            '$' => try self.add(.{ .assertion = if (self.flags.lines) .line_end else .text_end }),
            '[' => try self.add(.{ .set = try self.class() }),
            '\\' => switch (try self.escape()) {
                .char => |char| try self.addChar(char),
                .set => |set| try self.add(.{ .set = set }),
                .assertion => |assertion| try self.add(.{ .assertion = assertion }),
            },
            else => |char| try self.addChar(char),
        }
    }

    fn addChar(self: *Parser, char: u21) Error!void {
        if (!self.flags.any_case or !isLetter(char)) return self.add(.{ .char = char });
        const other = char ^ 0x20;
        const ranges = try self.arena.dupe(Range, &.{ .{ char, char }, .{ other, other } });
        try self.add(.{ .set = .{ .ranges = ranges } });
    }

    /// What comes after a backslash.
    fn escape(self: *Parser) Error!Escape {
        const char = try self.takeChar();
        return switch (char) {
            'd', 'D' => .{ .set = .{ .ranges = digits, .is_negated = char == 'D' } },
            'w', 'W' => .{ .set = .{ .ranges = word, .is_negated = char == 'W' } },
            's', 'S' => .{ .set = .{ .ranges = blanks, .is_negated = char == 'S' } },
            // `\b{start}` is something else, and `\b{2}` is not
            'b' => if (self.left.len > 1 and self.left[0] == '{' and isLetter(self.left[1]))
                error.InvalidPattern
            else
                .{ .assertion = .word_edge },
            'B' => .{ .assertion = .no_word_edge },
            'A' => .{ .assertion = .text_start },
            'z' => .{ .assertion = .text_end },
            'a' => .{ .char = 0x07 },
            't' => .{ .char = '\t' },
            'n' => .{ .char = '\n' },
            'v' => .{ .char = 0x0b },
            'f' => .{ .char = 0x0c },
            'r' => .{ .char = '\r' },
            'x' => .{ .char = try self.hex(2) },
            'u' => .{ .char = try self.hex(4) },
            'U' => .{ .char = try self.hex(8) },
            '<', '>' => error.InvalidPattern,
            ' '...'/', ':', ';', '=', '?', '@', '['...'`', '{'...'~' => .{ .char = char },
            else => error.InvalidPattern,
        };
    }

    /// A character by its number, which has `len` digits or is in braces.
    fn hex(self: *Parser, len: usize) Error!u21 {
        const is_braced = self.take("{");
        const end = if (is_braced) std.mem.indexOfScalar(u8, self.left, '}') else len;
        if (end == null or end.? > self.left.len) return error.InvalidPattern;
        const number = self.left[0..end.?];
        for (number) |digit| if (!std.ascii.isHex(digit)) return error.InvalidPattern;
        const char = std.fmt.parseInt(u21, number, 16) catch return error.InvalidPattern;
        if (!std.unicode.utf8ValidCodepoint(char)) return error.InvalidPattern;
        self.left = self.left[number.len + @intFromBool(is_braced) ..];
        return char;
    }

    /// What comes after `[`.
    fn class(self: *Parser) Error!Set {
        const is_negated = self.take("^");
        var ranges: std.ArrayList(Range) = .empty;
        var is_first = true;
        while (is_first or !self.take("]")) : (is_first = false) {
            for ([_][]const u8{ "&&", "--", "~~" }) |operator| {
                if (std.mem.startsWith(u8, self.left, operator)) return error.InvalidPattern;
            }
            if (self.take("[")) {
                try self.addSet(&ranges, try self.namedClass());
                continue;
            }
            const item = try self.classItem();
            const has_end = self.left.len > 1 and self.left[0] == '-' and self.left[1] != ']';
            if (item == .set) {
                if (has_end) return error.InvalidPattern;
                try self.addSet(&ranges, item.set);
                continue;
            }
            var range: Range = .{ item.char, item.char };
            if (has_end) {
                try self.expect("-");
                const end = try self.classItem();
                if (end != .char or end.char < item.char) return error.InvalidPattern;
                range[1] = end.char;
            }
            try ranges.append(self.arena, range);
        }
        if (self.flags.any_case) try self.addOtherCases(&ranges);
        return .{ .ranges = ranges.items, .is_negated = is_negated };
    }

    fn classItem(self: *Parser) Error!Escape {
        const char = try self.takeChar();
        if (char != '\\') return .{ .char = char };
        const escaped = try self.escape();
        return if (escaped == .assertion) error.InvalidPattern else escaped;
    }

    /// What comes after `[` in a class, as `:alpha:]`.
    fn namedClass(self: *Parser) Error!Set {
        try self.expect(":");
        const is_negated = self.take("^");
        const len = std.mem.indexOf(u8, self.left, ":]") orelse return error.InvalidPattern;
        const ranges = named_classes.get(self.left[0..len]) orelse return error.InvalidPattern;
        self.left = self.left[len + 2 ..];
        return .{ .ranges = ranges, .is_negated = is_negated };
    }

    fn addSet(self: *Parser, ranges: *std.ArrayList(Range), set: Set) Error!void {
        if (!set.is_negated) return ranges.appendSlice(self.arena, set.ranges);
        // What is between them. The sets with a name are in order
        var start: u21 = 0;
        for (set.ranges) |range| {
            if (range[0] > start) try ranges.append(self.arena, .{ start, range[0] - 1 });
            start = range[1] + 1;
        }
        try ranges.append(self.arena, .{ start, std.math.maxInt(u21) });
    }

    fn addOtherCases(self: *Parser, ranges: *std.ArrayList(Range)) Error!void {
        for (0..ranges.items.len) |index| for (letters) |of_case| {
            const first = @max(ranges.items[index][0], of_case[0]);
            const last = @min(ranges.items[index][1], of_case[1]);
            if (first <= last) try ranges.append(self.arena, .{ first ^ 0x20, last ^ 0x20 });
        };
    }

    /// How often at least and at most, or null if nothing says that here.
    fn repetition(self: *Parser) Error!?struct { u32, ?u32 } {
        const min: u32, const max: ?u32 = if (self.take("*"))
            .{ 0, null }
        else if (self.take("+"))
            .{ 1, null }
        else if (self.take("?"))
            .{ 0, 1 }
        else if (self.take("{")) counted: {
            const min = try self.count();
            const max = if (!self.take(","))
                min
            else if (std.mem.startsWith(u8, self.left, "}")) null else try self.count();
            try self.expect("}");
            if (max != null and max.? < min) return error.InvalidPattern;
            break :counted .{ min, max };
        } else return null;
        // Rather a short one than a long one, which makes no difference here
        _ = self.take("?");
        return .{ min, max };
    }

    fn count(self: *Parser) Error!u32 {
        var len: usize = 0;
        while (len < self.left.len and std.ascii.isDigit(self.left[len])) len += 1;
        const number = std.fmt.parseInt(u32, self.left[0..len], 10) catch
            return error.InvalidPattern;
        self.left = self.left[len..];
        return number;
    }

    /// Repeat the steps from `start` on.
    fn repeat(self: *Parser, start: usize, min: u32, max: ?u32) Error!void {
        const len = self.steps.items.len - start;
        if (len == 0) return;
        const more: u64 = if (max) |most| most - min else 1;
        const len_after = start + @as(u64, min) * len + more * (len + 1) + 1;
        if (len_after > steps_max) return error.PatternTooLong;
        self.copy.clearRetainingCapacity();
        try self.copy.appendSlice(self.arena, self.steps.items[start..]);
        self.steps.shrinkRetainingCapacity(start);

        const len_signed: i32 = @intCast(len);
        for (0..min) |_| try self.steps.appendSlice(self.arena, self.copy.items);
        if (max != null) {
            for (0..more) |index| {
                try self.add(.{ .fork = @intCast((more - index) * (len + 1)) });
                try self.steps.appendSlice(self.arena, self.copy.items);
            }
        } else if (min > 0) {
            try self.add(.{ .fork = -len_signed });
        } else {
            try self.add(.{ .fork = len_signed + 2 });
            try self.steps.appendSlice(self.arena, self.copy.items);
            try self.add(.{ .jump = -(len_signed + 1) });
        }
    }
};

/// The memory that searches with one pattern need. It is used again for each text.
pub const Search = struct {
    regex: Regex,
    /// The steps that take the next character.
    waiting: std.ArrayList(u32),
    /// Those before, while there is a character for them.
    taking: std.ArrayList(u32),
    /// Steps to look at.
    left: std.ArrayList(u32),
    /// For each step the last place where it was looked at. Once at each is enough.
    seen: []u64,
    /// Places so far, of all texts.
    places: u64 = 0,

    /// What is before a place in the text and after it.
    const Around = struct { before: ?u21, after: ?u21 };

    pub fn init(arena: Allocator, regex: Regex) Allocator.Error!Search {
        const len = regex.steps.len;
        const seen = try arena.alloc(u64, len);
        @memset(seen, 0);
        return .{
            .regex = regex,
            .waiting = try .initCapacity(arena, len),
            .taking = try .initCapacity(arena, len),
            .left = try .initCapacity(arena, len),
            .seen = seen,
        };
    }

    pub fn finds(self: *Search, text: []const u8) bool {
        var rest = text;
        var around: Around = .{ .before = null, .after = takeCharOf(&rest) };
        self.waiting.clearRetainingCapacity();
        self.places += 1;
        if (self.follow(0, around)) return true;
        while (around.after) |char| {
            around = .{ .before = char, .after = takeCharOf(&rest) };
            std.mem.swap(std.ArrayList(u32), &self.waiting, &self.taking);
            self.waiting.clearRetainingCapacity();
            self.places += 1;
            for (self.taking.items) |index| {
                const takes = switch (self.regex.steps[index]) {
                    .char => |expected| char == expected,
                    .set => |set| set.has(char),
                    .assertion, .jump, .fork, .found => false,
                };
                if (takes and self.follow(index + 1, around)) return true;
            }
            if (!self.regex.is_at_start) {
                if (self.follow(0, around)) return true;
            } else if (self.waiting.items.len == 0) return false;
        }
        return false;
    }

    /// Look at the step `start` and at all that can come after it before the next character.
    /// Returns whether the pattern is found with that.
    fn follow(self: *Search, start: u32, around: Around) bool {
        self.see(start);
        while (self.left.pop()) |index| switch (self.regex.steps[index]) {
            .char, .set => self.waiting.appendAssumeCapacity(index),
            .assertion => |assertion| if (holds(assertion, around)) self.see(index + 1),
            .jump => |len| self.see(after(index, len)),
            .fork => |len| {
                self.see(index + 1);
                self.see(after(index, len));
            },
            .found => {
                self.left.clearRetainingCapacity();
                return true;
            },
        };
        return false;
    }

    fn see(self: *Search, index: u32) void {
        if (self.seen[index] == self.places) return;
        self.seen[index] = self.places;
        self.left.appendAssumeCapacity(index);
    }
};

fn after(index: u32, len: i32) u32 {
    return @intCast(@as(i64, index) + len);
}

fn holds(assertion: Assertion, around: Search.Around) bool {
    return switch (assertion) {
        .text_start => around.before == null,
        .text_end => around.after == null,
        .line_start => around.before == null or around.before == '\n',
        .line_end => around.after == null or around.after == '\n',
        .word_edge => isInWord(around.before) != isInWord(around.after),
        .no_word_edge => isInWord(around.before) == isInWord(around.after),
    };
}

fn isInWord(char: ?u21) bool {
    return (Set{ .ranges = word }).has(char orelse return false);
}

fn isLetter(char: u21) bool {
    return (Set{ .ranges = letters }).has(char);
}

/// The first character. A byte that is no text counts as one.
fn takeCharOf(rest: *[]const u8) ?u21 {
    const text = rest.*;
    if (text.len == 0) return null;
    const len = std.unicode.utf8ByteSequenceLength(text[0]) catch 1;
    if (len > 1 and len <= text.len) {
        if (std.unicode.utf8Decode(text[0..len])) |char| {
            rest.* = text[len..];
            return char;
        } else |_| {}
    }
    rest.* = text[1..];
    return if (text[0] < 0x80) text[0] else std.unicode.replacement_character;
}

const testing = std.testing;

/// Whether `pattern` is found in all `texts` and in none of the `others`.
fn expect_matches(
    pattern: []const u8,
    texts: []const []const u8,
    others: []const []const u8,
) !void {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    errdefer std.log.warn("pattern: {s}", .{pattern});
    var search: Search = try .init(arena, try .compile(arena, pattern));
    for (texts) |text| {
        errdefer std.log.warn("text: '{s}'", .{text});
        try testing.expect(search.finds(text));
    }
    for (others) |text| {
        errdefer std.log.warn("other text: '{s}'", .{text});
        try testing.expect(!search.finds(text));
    }
}

test "a pattern is found anywhere in a text" {
    try expect_matches("", &.{ "", "a" }, &.{});
    try expect_matches("al", &.{ "al", "metal", "alloy" }, &.{ "", "a", "AL", "a l" });
    try expect_matches("a.c", &.{ "abc", "xa한c" }, &.{ "ac", "a\nc" });
    try expect_matches("a|bc|", &.{ "", "x" }, &.{});
    try expect_matches("a|bc", &.{ "a", "bc", "xbc" }, &.{ "", "b", "c" });
    try expect_matches("(foo|ba(r|z))s", &.{ "foos", "bars", "bazs" }, &.{ "foo", "bas" });
    try expect_matches("\\.\\*\\\\\\/\\-", &.{"a.*\\/-"}, &.{"ab*\\/-"});
    try expect_matches("a}]", &.{"a}]"}, &.{"a"});
    try expect_matches("\\x41\\x{d55c}\\u{d55c}\\uae00", &.{"A한한글"}, &.{"A한글"});
    try expect_matches("a\\tb\\nc", &.{"a\tb\nc"}, &.{"atbnc"});
}

test "a part of a pattern is repeated" {
    try expect_matches("^ab*c$", &.{ "ac", "abc", "abbbbc" }, &.{ "", "abb", "adc" });
    try expect_matches("^ab+c$", &.{ "abc", "abbbbc" }, &.{ "ac", "abb" });
    try expect_matches("^ab?c$", &.{ "abc", "ac" }, &.{"abbc"});
    try expect_matches("^a.*?c+?d??$", &.{ "abc", "ac", "acd" }, &.{ "ab", "acde" });
    try expect_matches("^(ab){2}$", &.{"abab"}, &.{ "ab", "ababab", "abb" });
    try expect_matches("^a{2,}$", &.{ "aa", "aaaaa" }, &.{ "", "a", "aab" });
    try expect_matches("^a{1,3}b{0}c$", &.{ "ac", "aaac" }, &.{ "c", "aaaac", "abc" });
    try expect_matches("^(a|b*)*c$", &.{ "c", "abbac" }, &.{ "", "abd" });
    try expect_matches("^(a{2}){2}{2}$", &.{"aaaaaaaa"}, &.{ "aaaa", "aaaaaaa" });
    try expect_matches("^(){9}(||){400}$", &.{""}, &.{"a"});
}

test "a pattern says where in the text something is" {
    try expect_matches("^a", &.{ "a", "ab" }, &.{ "", "ba", "b\na" });
    try expect_matches("a$", &.{ "a", "ba" }, &.{ "", "ab", "a\n" });
    try expect_matches("(?m)^a$", &.{ "a", "b\na\nc" }, &.{ "ab", "ba" });
    try expect_matches("(?m)\\Aa\\z", &.{"a"}, &.{ "b\na", "a\nb" });
    try expect_matches("a|^b|c$", &.{ "xax", "bx", "xc" }, &.{ "xb", "cx" });
    try expect_matches("\\bal\\b", &.{ "al", "an al.", "al-x" }, &.{ "metal", "al_", "al1" });
    try expect_matches("\\Bal", &.{"metal"}, &.{ "al", "an al" });
    try expect_matches("\\b{2}al", &.{"al"}, &.{"metal"});
}

test "a pattern has classes of characters" {
    try expect_matches("^[a-cx]+$", &.{ "abc", "x" }, &.{ "", "d", "a-c" });
    try expect_matches("^[^a-c\\n]$", &.{ "d", "한" }, &.{ "a", "\n", "" });
    try expect_matches("^[가-힣]+$", &.{"한글"}, &.{ "hangul", "ㅎ" });
    try expect_matches("^[]a-]+$", &.{ "]", "a", "-" }, &.{"b"});
    try expect_matches("^[^]a]$", &.{"b"}, &.{ "]", "a" });
    try expect_matches("^[\\]\\-\\\\\\d]+$", &.{ "]", "-", "\\", "7" }, &.{"d"});
    try expect_matches("^[\\x41-\\x43.$]+$", &.{ "ABC", ".$" }, &.{"D"});
    try expect_matches("^\\d+$", &.{ "0", "0123456789" }, &.{ "a", "-1" });
    try expect_matches("^\\D$", &.{ "a", "한" }, &.{"1"});
    try expect_matches("^\\w+$", &.{"aZ_9"}, &.{ "a-b", "" });
    try expect_matches("^\\W$", &.{ "-", " " }, &.{ "a", "_" });
    try expect_matches("^\\s+$", &.{" \t\r\n\x0b\x0c"}, &.{"a"});
    try expect_matches("^\\S$", &.{"a"}, &.{" "});
    try expect_matches("^[\\D5]$", &.{ "a", "5" }, &.{"6"});
    try expect_matches("^[^\\W\\d]$", &.{ "a", "_" }, &.{ "6", "-" });
    try expect_matches("^[[:alpha:][:digit:]_]+$", &.{"aZ_9"}, &.{"a-"});
    try expect_matches("^[[:^space:]]$", &.{"a"}, &.{" "});
    try expect_matches("^[[:xdigit:]]+$", &.{"0aF"}, &.{"g"});
}

test "a pattern has flags" {
    try expect_matches("(?i)al", &.{ "al", "Metal", "ALLOY" }, &.{"a l"});
    try expect_matches("(?i)^[f][o][o]$", &.{ "foo", "FoO" }, &.{"food"});
    try expect_matches("(?i)^[^a-c]$", &.{ "d", "D" }, &.{ "b", "B" });
    try expect_matches("^a(?i)b|c$", &.{ "aB", "C" }, &.{"Ab"});
    try expect_matches("^(a(?i)b)c$", &.{"aBc"}, &.{"aBC"});
    try expect_matches("^(?i:a)b$", &.{"Ab"}, &.{"AB"});
    try expect_matches("(?i)^a(?-i)b$", &.{"Ab"}, &.{"AB"});
    try expect_matches("(?s)a.b", &.{"a\nb"}, &.{"ab"});
    try expect_matches("(?sm-i)^a.b$", &.{"x\na\nb\nx"}, &.{"ab"});
    try expect_matches("^(?:a)(?P<n>b)(?<m>c)$", &.{"abc"}, &.{"ab"});
}

test "what is no pattern, and what is not there, is an error" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const patterns = [_][]const u8{
        "(",      "(a",          "a)",      "[",          "[a",     "[f.*",           "[]",
        "[b-a]",  "[a-\\d]",     "*",       "a|*",        "+a",     "?",              "{2}",
        "a{",     "a{1",         "a{x}",    "a{,2}",      "a{2,1}", "a{99999999999}", "\\",
        "\\1",    "\\y",         "\\pL",    "\\p{Greek}", "\\Z",    "\\<",            "(?=a)",
        "(?!a)",  "(?<=a)",      "(?<!a)",  "(?x)a b",    "(?",     "(?i",            "(?P<n",
        "(?<>a)", "[a&&b]",      "[a--b]",  "[a~~b]",     "[a[b]]", "[[:no:]]",       "\\x4",
        "\\x{}",  "\\x{110000}", "\\ud800", "\\b{start}", "(?#a)",  "(?-)",           "(?i-)",
        "[\\b]",  "(?ii)a",      "(?i-i)a",
    };
    for (patterns) |pattern| {
        errdefer std.log.warn("pattern: {s}", .{pattern});
        try testing.expectError(error.InvalidPattern, Regex.compile(arena, pattern));
    }
}

test "a pattern has a limited size, and its time is limited by that and the text" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const open: [nesting_max]u8 = @splat('(');
    const close: [nesting_max]u8 = @splat(')');
    const many: [99999]u8 = @splat('a');
    _ = try Regex.compile(arena, open ++ "a" ++ close);
    try testing.expectError(error.PatternTooLong, Regex.compile(arena, open ++ "(a"));
    _ = try Regex.compile(arena, "a{1000}");
    const longs = [_][]const u8{
        "a{99999}", "(a{100}){100}", "((((a{9}){9}){9}){9}){9}", "(((a|){999}){999}){999}", &many,
    };
    for (longs) |long| {
        try testing.expectError(error.PatternTooLong, Regex.compile(arena, long));
    }
    // One that goes back and tries again needs more time than there is
    try expect_matches("^(a*)*(a*)*(a|a)*b$", &.{many ++ "b"}, &.{&many});
}
