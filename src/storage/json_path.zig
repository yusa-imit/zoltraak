//! Where in a document of JSON something is: a path like `$.shop.books[?(@.price < 10)].title`.
//!
//! A path has segments. Each one finds, from every place that the one before it has found, places
//! inside of that one. A path that does not start with `$` is of the older kind of RedisJSON. It
//! finds the same places, but the commands answer for a single one of them.
//!
//! Allocation: everything is allocated with an arena, and nothing is ever freed on its own.

const std = @import("std");
const json_value = @import("json_value.zig");
const regex = @import("../utils/regex.zig");

const Allocator = std.mem.Allocator;
const Value = json_value.Value;

/// Brackets within brackets that a path may have. Its parser calls itself for each.
const nesting_max = 32;

const Segment = struct {
    /// Whether to look into everything inside of a place too, as after `..`.
    is_deep: bool,
    selectors: []const Selector,
};

const Selector = union(enum) {
    name: []const u8,
    index: i64,
    range: Range,
    all,
    filter: *const Filter,
};

const Range = struct { start: i64 = 0, end: i64 = std.math.maxInt(i64), step: u63 = 1 };

const Filter = union(enum) {
    both: [2]*const Filter,
    either: [2]*const Filter,
    not: *const Filter,
    /// Whether the path finds anything.
    exists: Operand,
    comparison: struct { left: Operand, operator: Operator, right: Operand },
    /// Whether a text of `left` has a part that `pattern` describes.
    search: struct { left: Operand, pattern: Pattern },
};

/// A regular expression.
const Pattern = union(enum) {
    known: *regex.Search,
    /// It is in the document.
    found: Operand,
};

const Operator = enum { equal, unequal, less, less_equal, greater, greater_equal };

const Operand = union(enum) {
    value: Value,
    /// From the value that the filter looks at.
    here: []const Segment,
    /// From the start of the document.
    root: []const Segment,
};

/// A value in a document. It stays where it is until something around it changes.
pub const Place = struct {
    value: *Value,
    /// What it is in, and at which place there, or null for the document itself.
    parent: ?*const Place,
    index: usize,
    /// How many values there are from the document down to this one.
    level: usize,

    pub fn ofRoot(root: *Value) Place {
        return .{ .value = root, .parent = null, .index = 0, .level = 1 };
    }

    /// Whether `value` in this place would make the document deeper than allowed.
    pub fn isTooDeep(self: *const Place, value: Value) bool {
        return self.level - 1 + value.depth() > json_value.depth_max;
    }
};

pub const Path = struct {
    /// As it was written.
    text: []const u8,
    /// The same, starting with `$`.
    full: []const u8,
    segments: []const Segment,
    is_legacy: bool,

    /// Returns `error.InvalidPath` with the place of what is wrong in `position`.
    pub fn parse(
        arena: Allocator,
        text: []const u8,
        position: *usize,
    ) error{ InvalidPath, OutOfMemory }!Path {
        const is_legacy = !(std.mem.eql(u8, text, "$") or std.mem.startsWith(u8, text, "$.") or
            std.mem.startsWith(u8, text, "$["));
        const start = if (!is_legacy or std.mem.eql(u8, text, "."))
            ""
        else if (std.mem.startsWith(u8, text, ".")) "$" else "$.";
        const full = if (std.mem.eql(u8, text, "."))
            "$"
        else
            try std.mem.concat(arena, u8, &.{ start, text });
        var parser: Parser = .{ .arena = arena, .text = full, .position = 1 };
        errdefer position.* = parser.position -| start.len;
        const segments = try parser.segments(.path);
        if (parser.position < full.len) return error.InvalidPath;
        return .{ .text = text, .full = full, .segments = segments, .is_legacy = is_legacy };
    }

    pub fn isRoot(self: *const Path) bool {
        return self.segments.len == 0;
    }

    /// Whether it can only be about one place, and what that is called where it is in.
    pub fn last(self: *const Path) ?union(enum) { name: []const u8, index } {
        for (self.segments) |segment| {
            if (segment.is_deep or segment.selectors.len != 1) return null;
            if (segment.selectors[0] != .name and segment.selectors[0] != .index) return null;
        }
        return switch (self.segments[self.segments.len - 1].selectors[0]) {
            .name => |name| .{ .name = name },
            .index => .index,
            else => null,
        };
    }

    /// The path to what the last place is in.
    pub fn withoutLast(self: Path) Path {
        var shorter = self;
        shorter.segments = self.segments[0 .. self.segments.len - 1];
        return shorter;
    }

    /// Every place of the path in the document `root`, in the order of the path. One that several
    /// ways lead to comes several times.
    pub fn find(self: *const Path, arena: Allocator, root: *Value) Allocator.Error!Places {
        const start = try arena.create(Place);
        start.* = .ofRoot(root);
        var patterns: Patterns = .{ .memory = .init(arena) };
        const finder: Finder = .{ .arena = arena, .root = start, .patterns = &patterns };
        return finder.follow(start, self.segments);
    }
};

pub const Places = []const *const Place;

const Parser = struct {
    arena: Allocator,
    text: []const u8,
    position: usize,
    nesting: usize = 0,

    const Error = error{ InvalidPath, OutOfMemory };
    /// In a filter a name ends where an operator starts.
    const Mode = enum { path, operand };

    fn peek(self: *const Parser) u8 {
        // No path has a zero where this matters
        return if (self.position < self.text.len) self.text[self.position] else 0;
    }

    fn take(self: *Parser, expected: []const u8) bool {
        if (!std.mem.startsWith(u8, self.text[self.position..], expected)) return false;
        self.position += expected.len;
        return true;
    }

    fn expect(self: *Parser, expected: []const u8) Error!void {
        if (!self.take(expected)) return error.InvalidPath;
    }

    fn skipBlanks(self: *Parser) void {
        while (self.peek() == ' ') self.position += 1;
    }

    fn enter(self: *Parser) Error!void {
        if (self.nesting == nesting_max) return error.InvalidPath;
        self.nesting += 1;
    }

    fn segments(self: *Parser, mode: Mode) Error![]const Segment {
        var found: std.ArrayList(Segment) = .empty;
        while (self.peek() == '.' or self.peek() == '[') {
            const is_deep = self.take("..");
            const has_dot = is_deep or self.take(".");
            const selectors = if (self.peek() == '[')
                try self.brackets()
            else if (has_dot)
                try self.arena.dupe(Selector, &.{try self.name(mode)})
            else
                return error.InvalidPath;
            try found.append(self.arena, .{ .is_deep = is_deep, .selectors = selectors });
        }
        return found.items;
    }

    fn name(self: *Parser, mode: Mode) Error!Selector {
        const ends = switch (mode) {
            .path => ".[",
            .operand => ".[]()<>=!&|, ",
        };
        const rest = self.text[self.position..];
        const word = rest[0 .. std.mem.indexOfAny(u8, rest, ends) orelse rest.len];
        if (word.len == 0) return error.InvalidPath;
        self.position += word.len;
        return if (std.mem.eql(u8, word, "*")) .all else .{ .name = word };
    }

    fn brackets(self: *Parser) Error![]const Selector {
        try self.expect("[");
        try self.enter();
        defer self.nesting -= 1;
        var found: std.ArrayList(Selector) = .empty;
        while (true) {
            self.skipBlanks();
            try found.append(self.arena, try self.selector());
            self.skipBlanks();
            if (self.take("]")) return found.items;
            try self.expect(",");
        }
    }

    fn selector(self: *Parser) Error!Selector {
        switch (self.peek()) {
            '*' => {
                self.position += 1;
                return .all;
            },
            '?' => {
                self.position += 1;
                return .{ .filter = try self.either() };
            },
            '\'', '"' => return .{ .name = try self.quoted() },
            else => {},
        }
        const start = if (self.peek() == ':') null else try self.integer();
        self.skipBlanks();
        if (!self.take(":")) return .{ .index = start orelse return error.InvalidPath };
        var range: Range = .{ .start = start orelse 0 };
        self.skipBlanks();
        if (self.isInteger()) range.end = try self.integer();
        self.skipBlanks();
        if (!self.take(":")) return .{ .range = range };
        self.skipBlanks();
        if (!self.isInteger()) return .{ .range = range };
        const step_position = self.position;
        const step = try self.integer();
        if (step <= 0) {
            self.position = step_position;
            return error.InvalidPath;
        }
        range.step = @intCast(step);
        return .{ .range = range };
    }

    fn isInteger(self: *const Parser) bool {
        return self.peek() == '-' or std.ascii.isDigit(self.peek());
    }

    fn integer(self: *Parser) Error!i64 {
        var end = self.position;
        if (self.peek() == '-') end += 1;
        while (end < self.text.len and std.ascii.isDigit(self.text[end])) end += 1;
        const digits = self.text[self.position..end];
        const number = std.fmt.parseInt(i64, digits, 10) catch return error.InvalidPath;
        self.position = end;
        return number;
    }

    /// A text between quotes of either kind. A backslash says what comes after it.
    fn quoted(self: *Parser) Error![]const u8 {
        const quote = self.peek();
        self.position += 1;
        var text: std.ArrayList(u8) = .empty;
        while (self.position < self.text.len) {
            const byte = self.text[self.position];
            self.position += 1;
            if (byte == quote) return text.items;
            if (byte != '\\') {
                try text.append(self.arena, byte);
                continue;
            }
            const escaped: u8 = switch (self.peek()) {
                'b' => 0x08,
                'f' => 0x0c,
                'n' => '\n',
                'r' => '\r',
                't' => '\t',
                '\\', '/', '\'', '"' => |same| same,
                else => return error.InvalidPath,
            };
            self.position += 1;
            try text.append(self.arena, escaped);
        }
        return error.InvalidPath;
    }

    fn filter(self: *Parser, value: Filter) Error!*const Filter {
        const made = try self.arena.create(Filter);
        made.* = value;
        return made;
    }

    fn either(self: *Parser) Error!*const Filter {
        var left = try self.both();
        while (true) {
            self.skipBlanks();
            if (!self.take("||")) return left;
            left = try self.filter(.{ .either = .{ left, try self.both() } });
        }
    }

    fn both(self: *Parser) Error!*const Filter {
        var left = try self.condition();
        while (true) {
            self.skipBlanks();
            if (!self.take("&&")) return left;
            left = try self.filter(.{ .both = .{ left, try self.condition() } });
        }
    }

    fn condition(self: *Parser) Error!*const Filter {
        try self.enter();
        defer self.nesting -= 1;
        self.skipBlanks();
        if (self.take("!")) return self.filter(.{ .not = try self.condition() });
        if (self.take("(")) {
            const inner = try self.either();
            self.skipBlanks();
            try self.expect(")");
            return inner;
        }
        const left = try self.operand();
        self.skipBlanks();
        if (self.take("=~")) {
            self.skipBlanks();
            const place = self.position;
            const right = try self.operand();
            errdefer self.position = place;
            return self.filter(.{
                .search = .{ .left = left, .pattern = try self.pattern(right) },
            });
        }
        const operator = self.takeOperator() orelse {
            if (left == .value) return error.InvalidPath;
            return self.filter(.{ .exists = left });
        };
        self.skipBlanks();
        const right = try self.operand();
        return self.filter(.{
            .comparison = .{ .left = left, .operator = operator, .right = right },
        });
    }

    fn pattern(self: *Parser, operand_read: Operand) Error!Pattern {
        const value = switch (operand_read) {
            .value => |value| value,
            .here, .root => return .{ .found = operand_read },
        };
        if (value != .string) return error.InvalidPath;
        const compiled = regex.Regex.compile(self.arena, value.string) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            error.InvalidPattern, error.PatternTooLong => return error.InvalidPath,
        };
        const search = try self.arena.create(regex.Search);
        search.* = try .init(self.arena, compiled);
        return .{ .known = search };
    }

    fn takeOperator(self: *Parser) ?Operator {
        // The longer ones first
        const operators = [_]struct { []const u8, Operator }{
            .{ "==", .equal },         .{ "!=", .unequal }, .{ "<=", .less_equal },
            .{ ">=", .greater_equal }, .{ "<", .less },     .{ ">", .greater },
        };
        for (operators) |entry| if (self.take(entry[0])) return entry[1];
        return null;
    }

    fn operand(self: *Parser) Error!Operand {
        if (self.take("@")) return .{ .here = try self.segments(.operand) };
        if (self.take("$")) return .{ .root = try self.segments(.operand) };
        switch (self.peek()) {
            '\'', '"' => return .{ .value = .{ .string = try self.quoted() } },
            else => {},
        }
        const rest = self.text[self.position..];
        const word = rest[0 .. std.mem.indexOfAny(u8, rest, ")]<>=!&|, ") orelse rest.len];
        const value = Value.parse(self.arena, word) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            else => return error.InvalidPath,
        };
        self.position += word.len;
        return .{ .value = value };
    }
};

/// Regular expressions of a document. Only the last one is kept, since each value may have its own.
const Patterns = struct {
    memory: std.heap.ArenaAllocator,
    last: ?struct { text: []const u8, search: ?regex.Search } = null,

    /// Returns null if `text` is no regular expression.
    fn get(self: *Patterns, text: []const u8) Allocator.Error!?*regex.Search {
        const is_last = if (self.last) |last| std.mem.eql(u8, last.text, text) else false;
        if (!is_last) {
            self.last = null;
            _ = self.memory.reset(.retain_capacity);
            const arena = self.memory.allocator();
            const search: ?regex.Search = if (regex.Regex.compile(arena, text)) |compiled|
                try .init(arena, compiled)
            else |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                error.InvalidPattern, error.PatternTooLong => null,
            };
            self.last = .{ .text = text, .search = search };
        }
        return if (self.last.?.search) |*search| search else null;
    }
};

const Finder = struct {
    arena: Allocator,
    root: *const Place,
    patterns: *Patterns,

    const Found = std.ArrayList(*const Place);

    fn follow(
        self: Finder,
        start: *const Place,
        segments: []const Segment,
    ) Allocator.Error!Places {
        var places: Found = .empty;
        try places.append(self.arena, start);
        for (segments) |segment| {
            var found: Found = .empty;
            for (places.items) |place| {
                if (segment.is_deep) {
                    try self.selectDeep(place, segment.selectors, &found);
                } else {
                    try self.select(place, segment.selectors, &found);
                }
            }
            places = found;
        }
        return places.items;
    }

    /// Look into `start` and then into everything inside of it, each value before what is in it.
    fn selectDeep(
        self: Finder,
        start: *const Place,
        selectors: []const Selector,
        found: *Found,
    ) Allocator.Error!void {
        var left: Found = .empty;
        try left.append(self.arena, start);
        while (left.pop()) |place| {
            try self.select(place, selectors, found);
            const items = itemsOf(place.value);
            for (0..items.len) |index| {
                const last = items.len - 1 - index;
                // Nothing is in the others
                if (itemsOf(&items[last]).len == 0) continue;
                try left.append(self.arena, try self.inside(place, last));
            }
        }
    }

    fn select(
        self: Finder,
        place: *const Place,
        selectors: []const Selector,
        found: *Found,
    ) Allocator.Error!void {
        const items = itemsOf(place.value);
        for (selectors) |selector| switch (selector) {
            .name => |name| if (place.value.* == .object) {
                const index = place.value.object.getIndex(name) orelse continue;
                try found.append(self.arena, try self.inside(place, index));
            },
            .index => |number| if (place.value.* == .array) {
                const index = if (number < 0) number +| @as(i64, @intCast(items.len)) else number;
                if (index < 0 or index >= items.len) continue;
                try found.append(self.arena, try self.inside(place, @intCast(index)));
            },
            .range => |range| if (place.value.* == .array) {
                var index = fromStart(range.start, items.len);
                const end = fromStart(range.end, items.len);
                while (index < end) : (index +|= range.step) {
                    try found.append(self.arena, try self.inside(place, index));
                }
            },
            .all => for (0..items.len) |index| {
                try found.append(self.arena, try self.inside(place, index));
            },
            .filter => |filter| for (0..items.len) |index| {
                const inner = try self.inside(place, index);
                if (try self.holds(filter, inner)) try found.append(self.arena, inner);
            },
        };
    }

    fn inside(self: Finder, parent: *const Place, index: usize) Allocator.Error!*const Place {
        const place = try self.arena.create(Place);
        place.* = .{
            .value = &itemsOf(parent.value)[index],
            .parent = parent,
            .index = index,
            .level = parent.level + 1,
        };
        return place;
    }

    fn holds(self: Finder, filter: *const Filter, here: *const Place) Allocator.Error!bool {
        switch (filter.*) {
            .both => |parts| return try self.holds(parts[0], here) and
                try self.holds(parts[1], here),
            .either => |parts| return try self.holds(parts[0], here) or
                try self.holds(parts[1], here),
            .not => |part| return !try self.holds(part, here),
            .exists => |operand| return (try self.valuesOf(operand, here)).len > 0,
            .comparison => |comparison| {
                const lefts = try self.valuesOf(comparison.left, here);
                const rights = try self.valuesOf(comparison.right, here);
                // Nothing is only the same as nothing
                if (lefts.len == 0 or rights.len == 0) {
                    const are_equal = lefts.len == rights.len;
                    return switch (comparison.operator) {
                        .equal, .less_equal, .greater_equal => are_equal,
                        .unequal => !are_equal,
                        .less, .greater => false,
                    };
                }
                for (lefts) |left| for (rights) |right| {
                    if (compare(left, comparison.operator, right)) return true;
                };
                return false;
            },
            .search => |search| {
                const lefts = try self.valuesOf(search.left, here);
                switch (search.pattern) {
                    .known => |known| return isFound(known, lefts),
                    .found => |operand| for (try self.valuesOf(operand, here)) |value| {
                        if (value != .string) continue;
                        const known = try self.patterns.get(value.string) orelse continue;
                        if (isFound(known, lefts)) return true;
                    },
                }
                return false;
            },
        }
    }

    fn valuesOf(
        self: Finder,
        operand: Operand,
        here: *const Place,
    ) Allocator.Error![]const Value {
        const places = switch (operand) {
            .value => |value| return self.arena.dupe(Value, &.{value}),
            .here => |segments| try self.follow(here, segments),
            .root => |segments| try self.follow(self.root, segments),
        };
        const values = try self.arena.alloc(Value, places.len);
        for (values, places) |*value, place| value.* = place.value.*;
        return values;
    }
};

fn isFound(search: *regex.Search, values: []const Value) bool {
    for (values) |value| if (value == .string and search.finds(value.string)) return true;
    return false;
}

/// The values in an array or object. Nothing is in any other value.
fn itemsOf(value: *const Value) []Value {
    return switch (value.*) {
        .array => |array| array.items,
        .object => |object| object.values(),
        else => &.{},
    };
}

/// A place in an array that counts from its end if it is below zero, not before the start and not
/// after the end.
fn fromStart(place: i64, len: usize) usize {
    const len_signed: i64 = @intCast(len);
    return @intCast(std.math.clamp(if (place < 0) place +| len_signed else place, 0, len_signed));
}

/// Only numbers and texts have an order among them, and only with their own kind. Here 1 is the
/// same as 1.0.
fn compare(left: Value, operator: Operator, right: Value) bool {
    const order: ?std.math.Order = if (left == .string and right == .string)
        std.mem.order(u8, left.string, right.string)
    else if (exact(left)) |a| if (exact(right)) |b| std.math.order(a, b) else null else null;
    return switch (operator) {
        .equal => if (order) |known| known == .eq else left.eql(right),
        .unequal => if (order) |known| known != .eq else !left.eql(right),
        .less => order == .lt,
        .greater => order == .gt,
        .less_equal => if (order) |known| known != .gt else left.eql(right),
        .greater_equal => if (order) |known| known != .lt else left.eql(right),
    };
}

/// A number of any kind, without a change of its value.
fn exact(value: Value) ?f128 {
    return switch (value) {
        .integer => |number| @floatFromInt(number),
        .large => |number| @floatFromInt(number),
        .float => |number| number,
        else => null,
    };
}

const testing = std.testing;

test "a path has limited brackets within brackets" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var position: usize = 0;
    for ([_][2][]const u8{ .{ "(", ")" }, .{ "!", "" }, .{ "@[?", "]" } }) |around| {
        for ([_]usize{ nesting_max / 2 - 1, nesting_max + 1, 10_000 }) |count| {
            var text: std.ArrayList(u8) = .empty;
            try text.appendSlice(arena, "$[?");
            for (0..count) |_| try text.appendSlice(arena, around[0]);
            try text.appendSlice(arena, "@.a");
            for (0..count) |_| try text.appendSlice(arena, around[1]);
            try text.appendSlice(arena, "]");
            const result = Path.parse(arena, text.items, &position);
            if (count < nesting_max) _ = try result else {
                try testing.expectError(error.InvalidPath, result);
            }
        }
    }
}

test "a number in a filter is compared exactly" {
    const large: Value = .{ .integer = 9007199254740993 };
    try testing.expect(compare(large, .greater, .{ .float = 9007199254740992 }));
    try testing.expect(compare(large, .less, .{ .large = std.math.maxInt(u64) }));
    try testing.expect(compare(.{ .integer = 1 }, .equal, .{ .float = 1 }));
    try testing.expect(compare(.{ .bool = true }, .unequal, .{ .integer = 1 }));
    try testing.expect(!compare(.{ .bool = true }, .less, .{ .integer = 1 }));
    try testing.expect(compare(.null, .less_equal, .null));
}
