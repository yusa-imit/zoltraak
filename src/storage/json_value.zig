//! A document of JSON, or a value inside of one.
//!
//! A number without a point and an exponent is an integer, and stays exactly what it is as far as
//! 64 bits go. Every other one is a float. It is written with a point or an exponent, so that it
//! is still a float for whoever reads it again. An object keeps the order of its names.
//!
//! Allocation: a value owns what is in it, all of it allocated with the same `gpa`.

const std = @import("std");

const Allocator = std.mem.Allocator;
const Scanner = std.json.Scanner;
const Writer = std.Io.Writer;

pub const Array = std.ArrayList(Value);
pub const Object = std.StringArrayHashMapUnmanaged(Value);

/// Values within values that are taken. What walks through a document calls itself for each level,
/// so more of them would not fit on the stack.
pub const depth_max = 1000;

pub const ParseError = error{ InvalidJson, NumberOutOfRange, TooDeep, OutOfMemory };

pub const Value = union(enum) {
    null,
    bool: bool,
    integer: i64,
    /// An integer above the largest `i64`.
    large: u64,
    float: f64,
    string: []const u8,
    array: *Array,
    object: *Object,

    pub fn parse(gpa: Allocator, text: []const u8) ParseError!Value {
        var scanner: Scanner = .initCompleteInput(gpa, text);
        defer scanner.deinit();
        var parser: Parser = .{ .gpa = gpa, .scanner = &scanner, .text_len = text.len };
        defer parser.deinit();
        var value = try parser.value(try parser.next(), depth_max);
        errdefer value.deinit(gpa);
        if (try parser.next() != .end_of_document) return error.InvalidJson;
        return value;
    }

    /// The integer if it fits into 64 bits, with or without a sign.
    pub fn fromInteger(number: i128) ?Value {
        if (std.math.cast(i64, number)) |integer| return .{ .integer = integer };
        return .{ .large = std.math.cast(u64, number) orelse return null };
    }

    pub fn emptyArray(gpa: Allocator) Allocator.Error!Value {
        const array = try gpa.create(Array);
        array.* = .empty;
        return .{ .array = array };
    }

    pub fn emptyObject(gpa: Allocator) Allocator.Error!Value {
        const object = try gpa.create(Object);
        object.* = .empty;
        return .{ .object = object };
    }

    pub fn deinit(self: *Value, gpa: Allocator) void {
        switch (self.*) {
            .null, .bool, .integer, .large, .float => {},
            .string => |text| gpa.free(text),
            .array => |array| {
                for (array.items) |*item| item.deinit(gpa);
                array.deinit(gpa);
                gpa.destroy(array);
            },
            .object => |object| {
                for (object.keys(), object.values()) |name, *item| {
                    gpa.free(name);
                    item.deinit(gpa);
                }
                object.deinit(gpa);
                gpa.destroy(object);
            },
        }
        self.* = undefined;
    }

    pub fn clone(self: Value, gpa: Allocator) Allocator.Error!Value {
        switch (self) {
            .null, .bool, .integer, .large, .float => return self,
            .string => |text| return .{ .string = try gpa.dupe(u8, text) },
            .array => |array| {
                var value: Value = try .emptyArray(gpa);
                errdefer value.deinit(gpa);
                try value.array.ensureTotalCapacityPrecise(gpa, array.items.len);
                for (array.items) |item| value.array.appendAssumeCapacity(try item.clone(gpa));
                return value;
            },
            .object => |object| {
                var value: Value = try .emptyObject(gpa);
                errdefer value.deinit(gpa);
                try reserve(gpa, value.object, object.count());
                for (object.keys(), object.values()) |name, item| {
                    const name_copy = try gpa.dupe(u8, name);
                    errdefer gpa.free(name_copy);
                    value.object.putAssumeCapacityNoClobber(name_copy, try item.clone(gpa));
                }
                return value;
            },
        }
    }

    /// Put `value` in the place of this one, which is no more.
    pub fn replace(self: *Value, gpa: Allocator, value: Value) void {
        self.deinit(gpa);
        self.* = value;
    }

    /// A text and a number have a depth of 1, and so has an array with nothing in it.
    pub fn depth(self: Value) usize {
        const items = switch (self) {
            .null, .bool, .integer, .large, .float, .string => return 1,
            .array => |array| array.items,
            .object => |object| object.values(),
        };
        var deepest: usize = 0;
        for (items) |item| deepest = @max(deepest, item.depth());
        return deepest + 1;
    }

    pub fn typeName(self: Value) []const u8 {
        return switch (self) {
            .null => "null",
            .bool => "boolean",
            .integer, .large => "integer",
            .float => "number",
            .string => "string",
            .array => "array",
            .object => "object",
        };
    }

    /// Whether both are the same. An integer never is a float, and the order of names is nothing.
    pub fn eql(self: Value, other: Value) bool {
        if (std.meta.activeTag(self) != std.meta.activeTag(other)) return false;
        switch (self) {
            .null => return true,
            .bool => |value| return value == other.bool,
            .integer => |value| return value == other.integer,
            .large => |value| return value == other.large,
            .float => |value| return value == other.float,
            .string => |text| return std.mem.eql(u8, text, other.string),
            .array => |array| {
                if (array.items.len != other.array.items.len) return false;
                for (array.items, other.array.items) |a, b| if (!a.eql(b)) return false;
                return true;
            },
            .object => |object| {
                if (object.count() != other.object.count()) return false;
                for (object.keys(), object.values()) |name, item| {
                    if (!item.eql(other.object.get(name) orelse return false)) return false;
                }
                return true;
            },
        }
    }

    /// The value of a name in an object, which is a new null if there is no such name.
    pub fn member(self: *Value, gpa: Allocator, name: []const u8) Allocator.Error!*Value {
        try self.object.ensureUnusedCapacity(gpa, 1);
        const entry = self.object.getOrPutAssumeCapacity(name);
        if (entry.found_existing) return entry.value_ptr;
        errdefer _ = self.object.pop();
        entry.value_ptr.* = .null;
        entry.key_ptr.* = try gpa.dupe(u8, name);
        return entry.value_ptr;
    }

    /// Change it as RFC 7396 says: a name whose value is null goes, any other gets the value, and
    /// an object is not replaced but changed the same way.
    pub fn merge(self: *Value, gpa: Allocator, patch: Value) Allocator.Error!void {
        if (patch != .object) return self.replace(gpa, try patch.clone(gpa));
        if (self.* != .object) self.replace(gpa, try .emptyObject(gpa));
        for (patch.object.keys(), patch.object.values()) |name, item| {
            if (item == .null) {
                var gone = self.object.fetchOrderedRemove(name) orelse continue;
                gpa.free(gone.key);
                gone.value.deinit(gpa);
            } else {
                const found = try self.member(gpa, name);
                try found.merge(gpa, item);
            }
        }
    }

    /// The document as one line of text, allocated with `gpa`.
    pub fn stringify(self: Value, gpa: Allocator) Allocator.Error![]u8 {
        var text: Writer.Allocating = .init(gpa);
        defer text.deinit();
        var printer: Printer = .{ .writer = &text.writer };
        printer.value(self) catch return error.OutOfMemory;
        return text.toOwnedSlice();
    }
};

/// Take the memory for that many names at once, and none for others.
fn reserve(gpa: Allocator, object: *Object, count: usize) Allocator.Error!void {
    try object.entries.setCapacity(gpa, count);
    try object.ensureTotalCapacity(gpa, count);
}

const Parser = struct {
    gpa: Allocator,
    scanner: *Scanner,
    text_len: usize,
    /// What is in the arrays and objects that have not ended yet. How much memory one of them needs
    /// is known only at its end. If it had to grow, it would leave holes in the memory.
    items: Array = .empty,
    names: std.ArrayList([]const u8) = .empty,

    fn deinit(self: *Parser) void {
        for (self.items.items) |*item| item.deinit(self.gpa);
        self.items.deinit(self.gpa);
        for (self.names.items) |name| self.gpa.free(name);
        self.names.deinit(self.gpa);
    }

    fn next(self: *Parser) ParseError!std.json.Token {
        // No text in it can be longer than all of it
        return self.scanner.nextAllocMax(self.gpa, .alloc_if_needed, self.text_len) catch |err|
            switch (err) {
                error.OutOfMemory => error.OutOfMemory,
                error.SyntaxError, error.UnexpectedEndOfInput => error.InvalidJson,
                error.ValueTooLong => error.InvalidJson,
            };
    }

    /// The value that starts with `token`. `levels` is how deep it may be.
    fn value(self: *Parser, token: std.json.Token, levels: usize) ParseError!Value {
        if (levels == 0) return error.TooDeep;
        return switch (token) {
            .null => .null,
            .true => .{ .bool = true },
            .false => .{ .bool = false },
            .number => |digits| try parseNumber(digits),
            .string, .allocated_string => .{ .string = try self.owned(token) },
            .array_begin => try self.array(levels),
            .object_begin => try self.object(levels),
            else => error.InvalidJson,
        };
    }

    /// The text of a token that is one, as a copy that is only its own.
    fn owned(self: *Parser, token: std.json.Token) ParseError![]const u8 {
        return switch (token) {
            .string => |text| try self.gpa.dupe(u8, text),
            .allocated_string => |text| text,
            else => error.InvalidJson,
        };
    }

    fn array(self: *Parser, levels: usize) ParseError!Value {
        const start = self.items.items.len;
        while (true) {
            const token = try self.next();
            if (token == .array_end) break;
            try self.keep(try self.value(token, levels - 1));
        }
        var parsed: Value = try .emptyArray(self.gpa);
        errdefer parsed.deinit(self.gpa);
        const items = self.items.items[start..];
        try parsed.array.ensureTotalCapacityPrecise(self.gpa, items.len);
        parsed.array.appendSliceAssumeCapacity(items);
        self.items.shrinkRetainingCapacity(start);
        return parsed;
    }

    fn keep(self: *Parser, item: Value) Allocator.Error!void {
        var kept = item;
        errdefer kept.deinit(self.gpa);
        try self.items.append(self.gpa, kept);
    }

    /// Of a name that comes twice the last value counts.
    fn object(self: *Parser, levels: usize) ParseError!Value {
        const items_start = self.items.items.len;
        const names_start = self.names.items.len;
        while (true) {
            const token = try self.next();
            if (token == .object_end) break;
            const name = try self.owned(token);
            {
                errdefer self.gpa.free(name);
                try self.names.append(self.gpa, name);
            }
            try self.keep(try self.value(try self.next(), levels - 1));
        }
        var parsed: Value = try .emptyObject(self.gpa);
        errdefer parsed.deinit(self.gpa);
        const names = self.names.items[names_start..];
        try reserve(self.gpa, parsed.object, names.len);
        for (names, self.items.items[items_start..]) |name, item| {
            const entry = parsed.object.getOrPutAssumeCapacity(name);
            if (entry.found_existing) {
                self.gpa.free(name);
                entry.value_ptr.deinit(self.gpa);
            }
            entry.value_ptr.* = item;
        }
        self.names.shrinkRetainingCapacity(names_start);
        self.items.shrinkRetainingCapacity(items_start);
        return parsed;
    }
};

fn parseNumber(digits: []const u8) ParseError!Value {
    const is_integer = std.mem.indexOfAny(u8, digits, ".eE") == null;
    // An integer has no zero below zero
    if (is_integer and !std.mem.eql(u8, digits, "-0")) {
        if (std.fmt.parseInt(i64, digits, 10)) |number| return .{ .integer = number } else |_| {}
        if (std.fmt.parseInt(u64, digits, 10)) |number| return .{ .large = number } else |_| {}
    }
    const number = std.fmt.parseFloat(f64, digits) catch return error.InvalidJson;
    if (!std.math.isFinite(number)) return error.NumberOutOfRange;
    return .{ .float = number };
}

/// What JSON.GET puts between the values of an array or object, for people to read it.
pub const Layout = struct {
    /// For each level at the start of a line.
    indent: []const u8 = "",
    /// Before each value and after the last one.
    newline: []const u8 = "",
    /// Between a name and its value.
    space: []const u8 = "",
};

pub const Printer = struct {
    writer: *Writer,
    layout: Layout = .{},
    level: usize = 0,

    pub fn value(self: *Printer, printed: Value) Writer.Error!void {
        switch (printed) {
            .null => try self.writer.writeAll("null"),
            .bool => |is_true| try self.writer.writeAll(if (is_true) "true" else "false"),
            .integer => |number| try self.writer.print("{d}", .{number}),
            .large => |number| try self.writer.print("{d}", .{number}),
            .float => |number| try writeFloat(self.writer, number),
            .string => |text| try writeText(self.writer, text),
            .array => |array| {
                try self.open('[');
                for (array.items, 0..) |item, index| {
                    try self.startItem(index);
                    try self.value(item);
                }
                try self.close(']', array.items.len);
            },
            .object => |object| {
                try self.open('{');
                for (object.keys(), object.values(), 0..) |item_name, item, index| {
                    try self.startItem(index);
                    try self.name(item_name);
                    try self.value(item);
                }
                try self.close('}', object.count());
            },
        }
    }

    /// Start an array or object. What is in it follows, each value after `startItem`.
    pub fn open(self: *Printer, bracket: u8) Writer.Error!void {
        try self.writer.writeByte(bracket);
        self.level += 1;
    }

    pub fn startItem(self: *Printer, index: usize) Writer.Error!void {
        if (index > 0) try self.writer.writeByte(',');
        try self.startLine();
    }

    /// The name of a value in an object, which follows.
    pub fn name(self: *Printer, text: []const u8) Writer.Error!void {
        try writeText(self.writer, text);
        try self.writer.writeByte(':');
        try self.writer.writeAll(self.layout.space);
    }

    pub fn close(self: *Printer, bracket: u8, items_count: usize) Writer.Error!void {
        self.level -= 1;
        if (items_count > 0) try self.startLine();
        try self.writer.writeByte(bracket);
    }

    fn startLine(self: *Printer) Writer.Error!void {
        try self.writer.writeAll(self.layout.newline);
        if (self.layout.indent.len == 0) return;
        for (0..self.level) |_| try self.writer.writeAll(self.layout.indent);
    }
};

/// As few digits as say which number it is, like the libraries for Rust that RedisJSON uses: with
/// a point as long as 16 digits before it or 5 zeros after it are enough, or else with an exponent.
pub fn writeFloat(writer: *Writer, number: f64) Writer.Error!void {
    var buffer: [32]u8 = undefined;
    // One digit, the point if there are more, and the exponent, as in 1.25e-7
    const text = std.fmt.bufPrint(&buffer, "{e}", .{@abs(number)}) catch
        @panic("no number has that many digits");
    const mark = std.mem.indexOfScalar(u8, text, 'e').?;
    const exponent = std.fmt.parseInt(i32, text[mark + 1 ..], 10) catch
        @panic("the exponent is a number");
    if (std.math.signbit(number)) try writer.writeByte('-');
    if (exponent < -5 or exponent > 15) {
        try writer.writeAll(text[0..mark]);
        return writer.print("e{d}", .{exponent});
    }
    const first = text[0..1];
    const others = if (mark > 2) text[2..mark] else "";
    if (exponent < 0) {
        try writer.writeAll("0.");
        try writer.splatByteAll('0', @intCast(-exponent - 1));
        try writer.writeAll(first);
        return writer.writeAll(others);
    }
    const before: usize = @intCast(exponent);
    try writer.writeAll(first);
    try writer.writeAll(others[0..@min(before, others.len)]);
    try writer.splatByteAll('0', before -| others.len);
    try writer.writeByte('.');
    try writer.writeAll(if (before < others.len) others[before..] else "0");
}

fn writeText(writer: *Writer, text: []const u8) Writer.Error!void {
    try writer.writeByte('"');
    var start: usize = 0;
    for (text, 0..) |byte, index| {
        if (byte >= ' ' and byte != '"' and byte != '\\') continue;
        try writer.writeAll(text[start..index]);
        start = index + 1;
        switch (byte) {
            '"' => try writer.writeAll("\\\""),
            '\\' => try writer.writeAll("\\\\"),
            '\n' => try writer.writeAll("\\n"),
            '\r' => try writer.writeAll("\\r"),
            '\t' => try writer.writeAll("\\t"),
            0x08 => try writer.writeAll("\\b"),
            0x0c => try writer.writeAll("\\f"),
            else => try writer.print("\\u{x:0>4}", .{byte}),
        }
    }
    try writer.writeAll(text[start..]);
    try writer.writeByte('"');
}

const testing = std.testing;

fn expectText(expected: []const u8, text: []const u8) !void {
    var value: Value = try .parse(testing.allocator, text);
    defer value.deinit(testing.allocator);
    var copy = try value.clone(testing.allocator);
    defer copy.deinit(testing.allocator);
    try testing.expect(value.eql(copy));
    const written = try copy.stringify(testing.allocator);
    defer testing.allocator.free(written);
    try testing.expectEqualStrings(expected, written);
}

test "a document is written as it was read" {
    for ([_][]const u8{
        "null",                "true",                    "-9223372036854775808",
        "9223372036854775807", "18446744073709551615",    "\"\"",
        "[]",                  "{}",                      "[[],{},[{\"\":[]}]]",
        "{\"b\":1,\"a\":2}",   "\"\\\"\\\\\\u0000\x7f\"",
        "{\"k\\n\":\"é😀\"}",
    }) |text| try expectText(text, text);
    try expectText("[1,2]", " [ 1 ,\t2 ]\r\n");
    try expectText("{\"a\":[3],\"b\":2}", "{\"a\":{\"x\":1},\"b\":2,\"a\":[3]}");
    try expectText("\"/\u{1F600}\"", "\"\\/\\ud83d\\ude00\"");
}

test "a float has the digits that it needs, and stays a float" {
    for ([_][2][]const u8{
        .{ "0.0", "0.0" },
        .{ "-0.0", "-0" },
        .{ "1.0", "1.0" },
        .{ "100.0", "1e2" },
        .{ "0.1", "0.1" },
        .{ "-12.5", "-12.50" },
        .{ "123456.789", "1.23456789e5" },
        .{ "0.00001234", "1.234e-5" },
        .{ "1.234e-6", "0.000001234" },
        .{ "1234567890123456.0", "1234567890123456.0" },
        .{ "1e16", "10000000000000000.0" },
        .{ "1.2345678901234568e28", "12345678901234567890123456789" },
        .{ "1.8446744073709552e19", "18446744073709551616" },
        .{ "5e-324", "5e-324" },
        .{ "1.7976931348623157e308", "1.7976931348623157e308" },
        .{ "0.30000000000000004", "0.30000000000000004" },
    }) |pair| try expectText(pair[0], pair[1]);
}

test "a text that is no document is refused" {
    for ([_][]const u8{
        "",       " ",       "[",   "]",   "[1,]", "{\"a\"}", "{\"a\":}", "{\"a\":1,}", "{1:2}",
        "[1 2]",  "tru",     "1 2", "01",  "1.",   ".5",      "+1",       "\"\xff\"",   "\"\\ud800\"",
        "\"\n\"", "\"\\x\"", "'a'", "NaN", "-",    "1e",      "[1]]",     "\"a",
    }) |text| {
        try testing.expectError(error.InvalidJson, Value.parse(testing.allocator, text));
    }
    try testing.expectError(error.NumberOutOfRange, Value.parse(testing.allocator, "[1,-1e309]"));
}

test "a document has a limited depth" {
    const open: [depth_max + 1]u8 = @splat('[');
    const close: [depth_max + 1]u8 = @splat(']');
    var buffer: [2 * (depth_max + 1)]u8 = undefined;
    const deep = try std.fmt.bufPrint(&buffer, "{s}{s}", .{ open[1..], close[1..] });
    var value: Value = try .parse(testing.allocator, deep);
    defer value.deinit(testing.allocator);
    try testing.expectEqual(depth_max, value.depth());
    const too_deep = try std.fmt.bufPrint(&buffer, "{s}{s}", .{ open, close });
    try testing.expectError(error.TooDeep, Value.parse(testing.allocator, too_deep));
}

test "nothing is left when there is no memory" {
    const text = "{\"a\":[1,\"\\n\",{\"b\":null}],\"c\":\"d\",\"a\":2.5,\"e\":{\"f\":[[]]}}";
    try testing.checkAllAllocationFailures(testing.allocator, struct {
        fn run(gpa: Allocator) !void {
            var value: Value = try .parse(gpa, text);
            defer value.deinit(gpa);
            var copy = try value.clone(gpa);
            defer copy.deinit(gpa);
            var patch: Value = try .parse(gpa, "{\"c\":null,\"e\":{\"g\":{\"h\":[1]}},\"n\":[]}");
            defer patch.deinit(gpa);
            try copy.merge(gpa, patch);
            gpa.free(try copy.stringify(gpa));
        }
    }.run, .{});
}

test "the layout of a text" {
    var value: Value = try .parse(testing.allocator, "[1,{\"a\":[],\"b\":[{}]}]");
    defer value.deinit(testing.allocator);
    var text: Writer.Allocating = .init(testing.allocator);
    defer text.deinit();
    const layout: Layout = .{ .indent = "  ", .newline = "\n", .space = " " };
    var printer: Printer = .{ .writer = &text.writer, .layout = layout };
    try printer.value(value);
    try testing.expectEqualStrings(
        \\[
        \\  1,
        \\  {
        \\    "a": [],
        \\    "b": [
        \\      {}
        \\    ]
        \\  }
        \\]
    , text.written());
}
