//! Makes up rounds of commands from the forms in `forms.txt`.

const std = @import("std");
const assert = std.debug.assert;
const Allocator = std.mem.Allocator;
const Random = std.Random;

pub const Command = []const []const u8;

pub const Round = struct {
    /// 2 or 3. The servers write some replies differently then.
    protocol: u8,
    commands: []const Command,
};

const Form = struct {
    words: []const []const u8,
    is_fixed: bool,

    /// Whether two servers may do it differently with a large sorted set. Each goes through that in
    /// an order of its own, and its scores are no places on the earth: all are as far away.
    fn isLeftToChance(self: Form, size: Size) bool {
        if (size == .small) return false;
        if (std.mem.eql(u8, self.words[0], "ZSCAN")) return true;
        if (std.mem.startsWith(u8, self.words[0], "GEO")) return true;
        if (size == .large_same_score) return false;
        // Redis finds the ends of a range of names by chance then
        for (self.words) |word| if (std.mem.eql(u8, word, "L")) return true;
        return false;
    }
};

/// Of the largest sorted set in a round.
const Size = enum { small, large_same_score, large };

/// What a round begins with, one of these for each key. `K` is the key, `;` ends a command. `S` is a
/// score and `M` a member, many times, so that the servers store the set in another way.
const beginnings = [_][]const u8{
    "",
    "",
    "SET K hello",
    "SET K 10",
    "SET K 1.5",
    "SET K v EX 100",
    "RPUSH K a b c a 1",
    "RPUSH K 3 1 2",
    "SADD K a b c",
    "SADD K 1 2 3",
    "HSET K a 1 b x c 2",
    "ZADD K 1 a 2 b 3 c",
    "ZADD K 1 a 1 b 1 c 1 d",
    "ZADD K 1.5 a -1 x inf d",
    "ZADD K S M",
    "ZADD K 1 M",
    "GEOADD K 13.361389 38.115556 a 15.087269 37.502669 b 2.35 48.85 c",
    "XADD K 1-1 a b;XADD K 2-0 c d;XADD K 3-5 a 1",
    "XADD K 1-1 a b;XGROUP CREATE K g 0;XREADGROUP GROUP g c COUNT 1 STREAMS K >",
};

const keys = [_][]const u8{ "k1", "k2", "k3", "k4" };
const numbers = [_][]const u8{ "0", "1", "-1", "2", "-2", "3", "5", "-5", "10", "100" };
const scores = [_][]const u8{
    "0", "1", "2", "1.5", "-1", "3", "inf", "-inf", "(1", "(2", "+inf",
};
const members = [_][]const u8{ "a", "b", "c", "d", "1", "2", "3", "x", "" };
const names = [_][]const u8{ "-", "+", "[a", "(a", "[c", "(c", "[b", "(b" };
const patterns = [_][]const u8{ "*", "k*", "[ab]", "?", "k?", "*1", "[^a]", "a*", "nothing" };
const field_types = [_][]const u8{
    "u1", "u8", "i8", "i5", "u16", "i64", "u63", "i1", "u7", "i33", "u64", "i65", "u0",
};
const field_places = [_][]const u8{ "0", "1", "7", "8", "13", "#0", "#1", "#3", "100", "#7" };
const field_numbers = [_][]const u8{
    "0",    "1",          "-1",                  "2",                   "100",
    "127",  "128",        "255",                 "256",                 "-128",
    "-129", "2147483648", "4611686018427387904", "9223372036854775807", "-9223372036854775808",
};
/// Longitude and latitude.
const places = [_][2][]const u8{
    .{ "13.361389", "38.115556" }, .{ "15.087269", "37.502669" }, .{ "15", "37" },
    .{ "0", "0" },                 .{ "2.35", "48.85" },          .{ "127.1", "37.35" },
    .{ "-179.99", "10" },          .{ "179.99", "10" },           .{ "-70", "-84.9" },
    .{ "20", "80.5" },             .{ "1", "86" },                .{ "181", "1" },
};
const distances = [_][]const u8{ "0", "1", "50", "200", "1500", "6000", "25000", "0.5", "-1" };
const wrong_words = [_][]const u8{
    "x",                    "",                    "-0",
    "01",                   "1.0",                 "-1",
    "0",                    "nan",                 "2",
    "k1",                   "k9",                  "COUNT",
    "LIMIT",                "GET",                 "STORE",
    "LEFT",                 "WITHSCORES",          "9223372036854775807",
    "-9223372036854775808", "9223372036854775808", "*",
};

pub const Generator = struct {
    random: Random,
    forms: []const Form,
    /// In this round.
    size: Size = .small,

    pub fn init(arena: Allocator, random: Random, source: []const u8) !Generator {
        var forms: std.ArrayList(Form) = .empty;
        var lines = std.mem.splitScalar(u8, source, '\n');
        while (lines.next()) |line| {
            if (line.len == 0 or line[0] == '#') continue;
            const is_fixed = std.mem.startsWith(u8, line, "= ");
            const words = try split(arena, if (is_fixed) line[2..] else line);
            try forms.append(arena, .{ .words = words, .is_fixed = is_fixed });
        }
        assert(forms.items.len > 0);
        return .{ .random = random, .forms = forms.items };
    }

    /// Commands that stand on their own: no command needs what one of another round did.
    pub fn round(self: *Generator, arena: Allocator) !Round {
        var commands: std.ArrayList(Command) = .empty;
        self.size = .small;
        for (keys) |key| {
            const beginning = beginnings[self.random.uintLessThan(usize, beginnings.len)];
            var lines = std.mem.tokenizeScalar(u8, beginning, ';');
            while (lines.next()) |line| {
                const words = try split(arena, line);
                for (words) |*word| if (std.mem.eql(u8, word.*, "K")) {
                    word.* = key;
                };
                const is_large = std.mem.eql(u8, words[words.len - 1], "M");
                try commands.append(arena, if (is_large) try self.many(arena, words) else words);
            }
        }
        const is_transaction = self.random.uintLessThan(u8, 8) == 0;
        if (is_transaction) try commands.append(arena, &.{"MULTI"});
        for (0..self.random.intRangeAtMost(usize, 1, 4)) |_| {
            try commands.append(arena, try self.command(arena));
        }
        if (is_transaction) {
            const is_dropped = self.random.uintLessThan(u8, 8) == 0;
            try commands.append(arena, if (is_dropped) &.{"DISCARD"} else &.{"EXEC"});
        }
        const protocol: u8 = if (self.random.uintLessThan(u8, 4) == 0) 3 else 2;
        return .{ .protocol = protocol, .commands = commands.items };
    }

    /// The command with a score and a member many times in place of its last two words.
    fn many(self: *Generator, arena: Allocator, form: Command) !Command {
        const start = form[0 .. form.len - 2];
        const has_same_score = form[form.len - 2][0] != 'S';
        const size: Size = if (has_same_score) .large_same_score else .large;
        self.size = @fromBackingInt(@max(@backingInt(self.size), @backingInt(size)));
        const count = self.random.intRangeAtMost(usize, 129, 400);
        const words = try arena.alloc([]const u8, start.len + 2 * count);
        @memcpy(words[0..start.len], start);
        for (0..count) |index| {
            const score = if (has_same_score) 1 else self.random.uintLessThan(u32, 40);
            // Some have the names that the commands ask for
            const is_known = index % 40 == 0;
            words[start.len + 2 * index ..][0..2].* = .{
                try std.fmt.allocPrint(arena, "{d}", .{score}),
                if (is_known) self.one(&members) else try std.fmt.allocPrint(arena, "{c}{d}", .{
                    self.random.intRangeAtMost(u8, 'a', 'd'), self.random.int(u8),
                }),
            };
        }
        return words;
    }

    fn command(self: *Generator, arena: Allocator) !Command {
        const form = while (true) {
            const form = self.forms[self.random.uintLessThan(usize, self.forms.len)];
            if (!form.isLeftToChance(self.size)) break form;
        };
        var words: std.ArrayList([]const u8) = .empty;
        for (form.words) |word| try self.fill(arena, &words, word);
        const is_changed = !form.is_fixed and self.random.uintLessThan(u8, 3) == 0;
        if (is_changed) {
            try self.change(arena, &words);
            if (self.random.uintLessThan(u8, 4) == 0) try self.change(arena, &words);
        }
        return words.items;
    }

    /// Add the word, or what comes in its place.
    fn fill(
        self: *Generator,
        arena: Allocator,
        words: *std.ArrayList([]const u8),
        word: []const u8,
    ) !void {
        if (word.len > 1) {
            const text = try arena.dupe(u8, word);
            std.mem.replaceScalar(u8, text, '^', ' ');
            return words.append(arena, text);
        }
        try words.append(arena, switch (word[0]) {
            'K' => self.one(&keys),
            'I' => self.one(&numbers),
            'F' => self.one(&scores),
            'M' => self.one(&members),
            'L' => self.one(&names),
            'P' => self.one(&patterns),
            'U' => self.one(&field_types),
            'O' => self.one(&field_places),
            'V' => self.one(&field_numbers),
            'D' => self.one(&distances),
            'T' => try self.someText(arena),
            'G' => {
                const place = places[self.random.uintLessThan(usize, places.len)];
                return words.appendSlice(arena, &place);
            },
            'N' => {
                const count = self.random.intRangeAtMost(usize, 1, 3);
                try words.append(arena, try std.fmt.allocPrint(arena, "{d}", .{count}));
                for (0..count) |_| try words.append(arena, self.one(&keys));
                return;
            },
            else => word,
        });
    }

    fn one(self: *Generator, words: []const []const u8) []const u8 {
        return words[self.random.uintLessThan(usize, words.len)];
    }

    fn someText(self: *Generator, arena: Allocator) ![]const u8 {
        const lengths = [_]usize{ 0, 1, 3, 8, 20, 50 };
        const text = try arena.alloc(u8, lengths[self.random.uintLessThan(usize, lengths.len)]);
        for (text) |*byte| byte.* = "abc\x00\x7f"[self.random.uintLessThan(usize, 5)];
        return text;
    }

    /// Put a wrong word somewhere, take one away, or write one in other letters.
    fn change(self: *Generator, arena: Allocator, words: *std.ArrayList([]const u8)) !void {
        if (words.items.len == 1) return words.append(arena, self.one(&wrong_words));
        const index = self.random.intRangeLessThan(usize, 1, words.items.len);
        switch (self.random.uintLessThan(u8, 10)) {
            0...4 => words.items[index] = self.one(&wrong_words),
            5, 6 => _ = words.orderedRemove(index),
            7, 8 => try words.insert(arena, index, self.one(&wrong_words)),
            else => words.items[index] = try std.ascii.allocLowerString(arena, words.items[index]),
        }
    }
};

fn split(arena: Allocator, line: []const u8) ![][]const u8 {
    var words: std.ArrayList([]const u8) = .empty;
    var it = std.mem.tokenizeScalar(u8, line, ' ');
    while (it.next()) |word| try words.append(arena, word);
    return words.items;
}

test "the same seed makes the same commands, and no key stays a letter" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const forms = "# A\nGET K\n\n= LMPOP N LEFT";
    var texts: [2][]const u8 = undefined;
    for (&texts) |*text| {
        var source: Random.DefaultPrng = .init(1);
        var generator: Generator = try .init(arena, source.random(), forms);
        var all: std.ArrayList(u8) = .empty;
        for (0..50) |_| for ((try generator.round(arena)).commands) |words| {
            for (words) |word| try all.print(arena, "{s} ", .{word});
        };
        text.* = all.items;
    }
    try std.testing.expectEqualStrings(texts[0], texts[1]);
    try std.testing.expect(std.mem.find(u8, texts[0], " K ") == null);
    try std.testing.expect(std.mem.find(u8, texts[0], "LMPOP 2 k") != null);
}
