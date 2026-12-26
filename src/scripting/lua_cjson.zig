//! JSON for scripts: what the library cjson 2.1.0 does, which Redis has built in.
//!
//! An empty table becomes an object, since Lua cannot tell it from an array. `null` is a value of
//! its own (`cjson.null`), as a table in Lua has no place for a nil.

const std = @import("std");
const lua = @import("lua_ffi.zig");
const native = @import("native.zig");

const Allocator = std.mem.Allocator;
const Error = native.Error;
const Native = native.Native;

const Text = std.ArrayList(u8);

pub fn register(state: *lua.lua_State, scratch: *std.heap.ArenaAllocator) void {
    native.register(state, scratch, "cjson_encode", encode);
    native.register(state, scratch, "cjson_decode", decode);
}

const Encoder = struct {
    native: *Native,
    text: Text = .empty,
    /// What to do with a table that has far more holes than values: make an object of it, or fail.
    converts_sparse: bool,
    /// How many times as many places as values are too many. Zero stands for no limit.
    sparse_ratio: f64,
    /// Up to here no array has too many places.
    sparse_safe: f64,
    depth_max: i64,
    /// Digits of a number.
    precision: c_int,
    invalid_numbers: InvalidNumbers,

    const InvalidNumbers = enum(u8) { refused, written, as_null };

    /// Add the value on top of the stack, and leave it there.
    fn value(self: *Encoder, depth: i64) Error!void {
        const state = self.native.state;
        const arena = self.native.arena;
        switch (lua.lua_type(state, -1)) {
            lua.LUA_TNIL => try self.text.appendSlice(arena, "null"),
            lua.LUA_TBOOLEAN => {
                const is_true = lua.lua_toboolean(state, -1) != 0;
                try self.text.appendSlice(arena, if (is_true) "true" else "false");
            },
            lua.LUA_TNUMBER => try self.number(lua.lua_tonumber(state, -1)),
            lua.LUA_TSTRING => try self.string(native.stringAt(state, -1).?),
            lua.LUA_TLIGHTUSERDATA => {
                if (lua.lua_touserdata(state, -1) != null) return self.failKind(-1);
                try self.text.appendSlice(arena, "null");
            },
            lua.LUA_TTABLE => try self.table(depth + 1),
            else => return self.failKind(-1),
        }
    }

    fn failKind(self: *Encoder, index: c_int) Error {
        return self.native.fail("Cannot serialise {s}: type not supported", .{
            self.native.typeName(index),
        });
    }

    fn table(self: *Encoder, depth: i64) Error!void {
        const state = self.native.state;
        const depth_max = @min(self.depth_max, native.nesting_max);
        if (depth > depth_max or lua.lua_checkstack(state, 3) == 0) {
            return self.native.fail("Cannot serialise, excessive nesting ({d})", .{depth});
        }
        const len = try self.arrayLen() orelse return self.object(depth);
        try self.text.append(self.native.arena, '[');
        for (0..len) |index| {
            if (index > 0) try self.text.append(self.native.arena, ',');
            lua.lua_rawgeti(state, -1, @intCast(index + 1));
            try self.value(depth);
            lua.lua_pop(state, 1);
        }
        try self.text.append(self.native.arena, ']');
    }

    /// The highest place of the table on top of the stack, or null if it has none, any other keys
    /// or too many holes.
    fn arrayLen(self: *Encoder) Error!?usize {
        const state = self.native.state;
        var highest: f64 = 0;
        var count: f64 = 0;
        lua.lua_pushnil(state);
        while (lua.lua_next(state, -2) != 0) {
            lua.lua_pop(state, 1);
            const place = if (lua.lua_type(state, -1) == lua.LUA_TNUMBER)
                lua.lua_tonumber(state, -1)
            else
                0;
            if (place < 1 or @floor(place) != place) {
                lua.lua_pop(state, 1);
                return null;
            }
            highest = @max(highest, place);
            count += 1;
        }
        // No array is that long
        if (highest > std.math.maxInt(c_int)) return null;
        const is_sparse = self.sparse_ratio > 0 and highest > count * self.sparse_ratio and
            highest > self.sparse_safe;
        if (is_sparse and !self.converts_sparse) {
            return self.native.fail("Cannot serialise table: excessively sparse array", .{});
        }
        if (is_sparse or count == 0) return null;
        return @intFromFloat(highest);
    }

    fn object(self: *Encoder, depth: i64) Error!void {
        const state = self.native.state;
        const arena = self.native.arena;
        try self.text.append(arena, '{');
        var is_first = true;
        lua.lua_pushnil(state);
        while (lua.lua_next(state, -2) != 0) {
            if (!is_first) try self.text.append(arena, ',');
            is_first = false;
            switch (lua.lua_type(state, -2)) {
                lua.LUA_TNUMBER => {
                    try self.text.append(arena, '"');
                    try self.number(lua.lua_tonumber(state, -2));
                    try self.text.append(arena, '"');
                },
                lua.LUA_TSTRING => try self.string(native.stringAt(state, -2).?),
                else => return self.native.fail("Cannot serialise {s}: " ++
                    "table key must be a number or string", .{self.native.typeName(-2)}),
            }
            try self.text.append(arena, ':');
            try self.value(depth);
            lua.lua_pop(state, 1);
        }
        try self.text.append(arena, '}');
    }

    fn number(self: *Encoder, digits: f64) Error!void {
        const arena = self.native.arena;
        if (!std.math.isFinite(digits)) switch (self.invalid_numbers) {
            .refused => return self.native.fail(
                "Cannot serialise number: must not be NaN or Inf",
                .{},
            ),
            .as_null => return self.text.appendSlice(arena, "null"),
            .written => {
                if (std.math.isNan(digits)) return self.text.appendSlice(arena, "nan");
                return self.text.appendSlice(arena, if (digits > 0) "inf" else "-inf");
            },
        };
        var buffer: [number_text_max]u8 = undefined;
        try self.text.appendSlice(arena, formatNumber(&buffer, digits, self.precision));
    }

    fn string(self: *Encoder, bytes: []const u8) Error!void {
        const arena = self.native.arena;
        try self.text.append(arena, '"');
        for (bytes) |byte| switch (byte) {
            '"', '\\', '/' => try self.text.appendSlice(arena, &.{ '\\', byte }),
            '\n' => try self.text.appendSlice(arena, "\\n"),
            '\r' => try self.text.appendSlice(arena, "\\r"),
            '\t' => try self.text.appendSlice(arena, "\\t"),
            '\x08' => try self.text.appendSlice(arena, "\\b"),
            '\x0c' => try self.text.appendSlice(arena, "\\f"),
            0...7, 0x0b, 0x0e...0x1f, 0x7f => try self.text.print(arena, "\\u{x:0>4}", .{byte}),
            else => try self.text.append(arena, byte),
        };
        try self.text.append(arena, '"');
    }
};

/// Room for a sign, 14 digits, a point, four zeros or an exponent, and the end.
const number_text_max = 32;

extern "c" fn snprintf(buffer: [*]u8, len: usize, format: [*:0]const u8, ...) c_int;

/// Zig has no format with a number of digits that switches to an exponent, which scripts know
/// from Lua.
fn formatNumber(buffer: *[number_text_max]u8, value: f64, precision: c_int) []const u8 {
    std.debug.assert(precision >= 1 and precision <= 14);
    const len = snprintf(buffer, buffer.len, "%.*g", precision, value);
    return buffer[0..@intCast(len)];
}

/// encode(value, converts_sparse, sparse_ratio, sparse_safe, depth_max, precision, invalid_numbers)
fn encode(self: *Native) Error!c_int {
    var encoder: Encoder = .{
        .native = self,
        .converts_sparse = lua.lua_toboolean(self.state, 2) != 0,
        .sparse_ratio = try self.number(3),
        .sparse_safe = try self.number(4),
        .depth_max = try self.integer(5),
        .precision = @intCast(try self.integer(6)),
        .invalid_numbers = @fromBackingInt(@intCast(try self.integer(7))),
    };
    lua.lua_settop(self.state, 1);
    try encoder.value(0);
    self.pushText(encoder.text.items);
    return 1;
}

const Decoder = struct {
    native: *Native,
    bytes: []const u8,
    index: usize = 0,
    depth: i64 = 0,
    depth_max: i64,
    /// Whether numbers may also be hexadecimal, infinite or "nan", or have a zero or "+" in front.
    takes_invalid_numbers: bool,
    /// The last token that has been read.
    token: Token = .{ .kind = .end, .index = 0 },

    const Token = struct {
        kind: Kind,
        index: usize,
        number: f64 = 0,
        text: []const u8 = "",
        is_true: bool = false,
    };

    const Kind = enum {
        object_start,
        object_end,
        array_start,
        array_end,
        colon,
        comma,
        end,
        string,
        number,
        boolean,
        null,
        /// The text of the token says what is wrong.
        problem,

        fn name(kind: Kind) []const u8 {
            return switch (kind) {
                .object_start => "T_OBJ_BEGIN",
                .object_end => "T_OBJ_END",
                .array_start => "T_ARR_BEGIN",
                .array_end => "T_ARR_END",
                .colon => "T_COLON",
                .comma => "T_COMMA",
                .end => "T_END",
                .string => "T_STRING",
                .number => "T_NUMBER",
                .boolean => "T_BOOLEAN",
                .null => "T_NULL",
                .problem => unreachable, // it has a text of its own
            };
        }
    };

    /// The byte at `index`. The end counts as a zero, and a zero as the end.
    fn at(self: *const Decoder, index: usize) u8 {
        return if (index < self.bytes.len) self.bytes[index] else 0;
    }

    fn startsWith(self: *const Decoder, name: []const u8) bool {
        return std.mem.startsWith(u8, self.bytes[self.index..], name);
    }

    fn fail(self: *Decoder, expected: []const u8) Error {
        const found = if (self.token.kind == .problem) self.token.text else self.token.kind.name();
        return self.native.fail("Expected {s} but found {s} at character {d}", .{
            expected, found, self.token.index + 1,
        });
    }

    fn setProblem(self: *Decoder, problem: []const u8) void {
        self.token = .{ .kind = .problem, .index = self.index, .text = problem };
    }

    fn next(self: *Decoder) Error!void {
        while (std.mem.findScalar(u8, " \t\r\n", self.at(self.index))) |_| self.index += 1;
        self.token = .{ .kind = .end, .index = self.index };
        const single: Kind = switch (self.at(self.index)) {
            0 => return,
            '{' => .object_start,
            '}' => .object_end,
            '[' => .array_start,
            ']' => .array_end,
            ':' => .colon,
            ',' => .comma,
            '"' => return self.string(),
            else => return self.word(),
        };
        self.token.kind = single;
        self.index += 1;
    }

    /// A number, "true", "false" or "null".
    fn word(self: *Decoder) void {
        const first = self.at(self.index);
        if (first == '-' or std.ascii.isDigit(first)) {
            if (!self.takes_invalid_numbers and self.isInvalidNumber()) {
                return self.setProblem("invalid number");
            }
            return self.number();
        }
        for ([_][]const u8{ "true", "false", "null" }) |name| {
            if (!self.startsWith(name)) continue;
            self.index += name.len;
            self.token.kind = if (name[0] == 'n') .null else .boolean;
            self.token.is_true = name[0] == 't';
            return;
        }
        if (self.takes_invalid_numbers and self.isInvalidNumber()) return self.number();
        self.setProblem("invalid token");
    }

    /// Whether a number that JSON does not know may start here.
    fn isInvalidNumber(self: *const Decoder) bool {
        if (self.at(self.index) == '+') return true;
        const start = self.index + @intFromBool(self.at(self.index) == '-');
        if (self.at(start) == '0') {
            const second = self.at(start + 1);
            return second == 'x' or second == 'X' or std.ascii.isDigit(second);
        }
        const rest = self.bytes[@min(start, self.bytes.len)..];
        return std.ascii.startsWithIgnoreCase(rest, "inf") or
            std.ascii.startsWithIgnoreCase(rest, "nan");
    }

    fn number(self: *Decoder) void {
        const len = numberLen(self.bytes[self.index..]);
        const digits = self.bytes[self.index..][0..len];
        self.token.number = std.fmt.parseFloat(f64, digits) catch
            return self.setProblem("invalid number");
        self.token.kind = .number;
        self.index += len;
    }

    fn string(self: *Decoder) Error!void {
        var text = Text.empty;
        self.index += 1;
        while (true) {
            const rest = self.bytes[self.index..];
            const plain_len = std.mem.findAny(u8, rest, "\"\\\x00") orelse rest.len;
            try text.appendSlice(self.native.arena, rest[0..plain_len]);
            self.index += plain_len;
            switch (self.at(self.index)) {
                '"' => break,
                '\\' => if (!try self.escape(&text)) return,
                else => return self.setProblem("unexpected end of string"),
            }
        }
        self.index += 1;
        self.token.kind = .string;
        self.token.text = text.items;
    }

    /// Returns false if there is no such escape.
    fn escape(self: *Decoder, text: *Text) Error!bool {
        const byte: u8 = switch (self.at(self.index + 1)) {
            '"', '\\', '/' => |same| same,
            'b' => '\x08',
            'f' => '\x0c',
            'n' => '\n',
            'r' => '\r',
            't' => '\t',
            'u' => {
                const point, const len = self.codePoint() orelse {
                    self.setProblem("invalid unicode escape code");
                    return false;
                };
                var encoded: [4]u8 = undefined;
                const encoded_len = std.unicode.utf8Encode(point, &encoded) catch
                    unreachable; // `codePoint` returns no surrogate
                try text.appendSlice(self.native.arena, encoded[0..encoded_len]);
                self.index += len;
                return true;
            },
            else => {
                self.setProblem("invalid escape code");
                return false;
            },
        };
        try text.append(self.native.arena, byte);
        self.index += 2;
        return true;
    }

    /// The character of the `\u` here, for which two may be necessary, and how long that is.
    fn codePoint(self: *const Decoder) ?struct { u21, usize } {
        const first = self.codeUnit(self.index) orelse return null;
        if (!std.unicode.utf16IsHighSurrogate(first)) {
            if (std.unicode.utf16IsLowSurrogate(first)) return null;
            return .{ first, 6 };
        }
        const second = self.codeUnit(self.index + 6) orelse return null;
        const point = std.unicode.utf16DecodeSurrogatePair(&.{ first, second }) catch return null;
        return .{ point, 12 };
    }

    fn codeUnit(self: *const Decoder, index: usize) ?u16 {
        if (self.at(index) != '\\' or self.at(index + 1) != 'u') return null;
        if (index + 6 > self.bytes.len) return null;
        const digits = self.bytes[index + 2 ..][0..4];
        for (digits) |digit| if (!std.ascii.isHex(digit)) return null;
        return std.fmt.parseInt(u16, digits, 16) catch unreachable; // four digits
    }

    /// Push the value that starts with the last token.
    fn value(self: *Decoder) Error!void {
        const state = self.native.state;
        switch (self.token.kind) {
            .string => self.native.pushText(self.token.text),
            .number => lua.lua_pushnumber(state, self.token.number),
            .boolean => lua.lua_pushboolean(state, @intFromBool(self.token.is_true)),
            .null => lua.lua_pushlightuserdata(state, null),
            .array_start => try self.array(),
            .object_start => try self.object(),
            else => return self.fail("value"),
        }
    }

    fn descend(self: *Decoder) Error!void {
        self.depth += 1;
        const depth_max = @min(self.depth_max, native.nesting_max);
        if (self.depth <= depth_max and lua.lua_checkstack(self.native.state, 3) != 0) return;
        const message = "Found too many nested data structures ({d}) at character {d}";
        return self.native.fail(message, .{ self.depth, self.index });
    }

    fn array(self: *Decoder) Error!void {
        const state = self.native.state;
        try self.descend();
        defer self.depth -= 1;
        lua.lua_createtable(state, 0, 0);
        try self.next();
        if (self.token.kind == .array_end) return;
        var place: c_int = 1;
        while (true) : (place += 1) {
            try self.value();
            lua.lua_rawseti(state, -2, place);
            try self.next();
            if (self.token.kind == .array_end) return;
            if (self.token.kind != .comma) return self.fail("comma or array end");
            try self.next();
        }
    }

    fn object(self: *Decoder) Error!void {
        const state = self.native.state;
        try self.descend();
        defer self.depth -= 1;
        lua.lua_createtable(state, 0, 0);
        try self.next();
        if (self.token.kind == .object_end) return;
        while (true) {
            if (self.token.kind != .string) return self.fail("object key string");
            self.native.pushText(self.token.text);
            try self.next();
            if (self.token.kind != .colon) return self.fail("colon");
            try self.next();
            try self.value();
            lua.lua_rawset(state, -3);
            try self.next();
            if (self.token.kind == .object_end) return;
            if (self.token.kind != .comma) return self.fail("comma or object end");
            try self.next();
        }
    }
};

/// How many bytes at the start of `text` belong to a number, as `strtod` in C sees it.
fn numberLen(text: []const u8) usize {
    var index: usize = if (text.len > 0 and (text[0] == '-' or text[0] == '+')) 1 else 0;
    for ([_][]const u8{ "infinity", "inf", "nan" }) |word| {
        if (std.ascii.startsWithIgnoreCase(text[index..], word)) return index + word.len;
    }
    const is_hex = text.len > index + 2 and text[index] == '0' and
        (text[index + 1] | 0x20) == 'x' and std.ascii.isHex(text[index + 2]);
    if (is_hex) index += 2;
    index += digitsLen(text[index..], is_hex);
    if (index < text.len and text[index] == '.') {
        index += 1 + digitsLen(text[index + 1 ..], is_hex);
    }
    // An exponent without digits is none
    if (index < text.len and (text[index] | 0x20) == @as(u8, if (is_hex) 'p' else 'e')) {
        var start = index + 1;
        if (start < text.len and (text[start] == '-' or text[start] == '+')) start += 1;
        const len = digitsLen(text[@min(start, text.len)..], false);
        if (len > 0) index = start + len;
    }
    return index;
}

fn digitsLen(text: []const u8, is_hex: bool) usize {
    for (text, 0..) |byte, index| {
        if (!(if (is_hex) std.ascii.isHex(byte) else std.ascii.isDigit(byte))) return index;
    }
    return text.len;
}

/// decode(text, depth_max, takes_invalid_numbers)
fn decode(self: *Native) Error!c_int {
    const bytes = try self.text(1);
    if (bytes.len >= 2 and (bytes[0] == 0 or bytes[1] == 0)) {
        return self.fail("JSON parser does not support UTF-16 or UTF-32", .{});
    }
    var decoder: Decoder = .{
        .native = self,
        .bytes = bytes,
        .depth_max = try self.integer(2),
        .takes_invalid_numbers = lua.lua_toboolean(self.state, 3) != 0,
    };
    try decoder.next();
    try decoder.value();
    try decoder.next();
    if (decoder.token.kind != .end) return decoder.fail("the end");
    return 1;
}

test numberLen {
    const cases = [_]struct { []const u8, usize }{
        .{ "1", 1 },             .{ "-1.5e3,", 6 }, .{ "1e", 1 },    .{ "1e+", 1 },
        .{ "0x1f]", 4 },         .{ "0x", 1 },      .{ "-inf ", 4 }, .{ "Infinity", 8 },
        .{ "0x1.8p-1x", 8 },     .{ "1.", 2 },      .{ "-", 1 },     .{ "", 0 },
        .{ "12345678901a", 11 },
    };
    for (cases) |case| try std.testing.expectEqual(case[1], numberLen(case[0]));
}
