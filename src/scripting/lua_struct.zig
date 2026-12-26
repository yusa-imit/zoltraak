//! Bytes as in C for scripts: what the library struct does, which Redis has built in.
//!
//! A format is a row of letters, one for each value. `b`, `h`, `i` and `l` are integers with a sign
//! and in upper case without, `T` is the size of something, `f` and `d` are numbers with a
//! fraction, `x` is an empty byte, `s` a text that ends with a zero, and `c` a text of a length
//! that is known. A number after `i`, `I` and `c` says how long they are. `>` and `<` choose the
//! order of the bytes from there on, and `!` aligns the values to their size, as in C.

const std = @import("std");
const lua = @import("lua_ffi.zig");
const native = @import("native.zig");

const Error = native.Error;
const Native = native.Native;

const int_size_max = 32;
/// What `!` alone stands for.
const alignment_default = 8;

pub fn register(state: *lua.lua_State, scratch: *std.heap.ArenaAllocator) void {
    native.register(state, scratch, "struct_pack", pack);
    native.register(state, scratch, "struct_unpack", unpack);
    native.register(state, scratch, "struct_size", size);
}

const Item = struct {
    /// Also for a letter that is none of the values, like a space.
    letter: u8,
    size: usize,
    /// Bytes in front of it, so that it starts where its size divides the place.
    padding: usize,
};

/// Goes through a format letter by letter.
const Format = struct {
    native: *Native,
    text: []const u8,
    index: usize = 0,
    endian: std.builtin.Endian = .little,
    alignment: usize = 1,

    fn init(self: *Native) Error!Format {
        const text = try self.text(1);
        // As in C, a zero ends it
        return .{ .native = self, .text = std.mem.sliceTo(text, 0) };
    }

    /// The next item for the place `offset`.
    fn next(self: *Format, offset: usize) Error!?Item {
        if (self.index == self.text.len) return null;
        const letter = self.text[self.index];
        self.index += 1;
        const len: usize = switch (letter) {
            'b', 'B', 'x' => 1,
            'h', 'H' => @sizeOf(c_short),
            'l', 'L' => @sizeOf(c_long),
            'T' => @sizeOf(usize),
            'f' => @sizeOf(f32),
            'd' => @sizeOf(f64),
            'c' => try self.count(1),
            'i', 'I' => try self.intSize(),
            else => 0,
        };
        var padding: usize = 0;
        if (letter != 'c' and len > 0) {
            const alignment = @min(len, self.alignment);
            // As in C, also if the size is no power of two
            padding = (alignment -% (offset & (alignment - 1))) & (alignment - 1);
        }
        return .{ .letter = letter, .size = len, .padding = padding };
    }

    fn intSize(self: *Format) Error!usize {
        const len = try self.count(@sizeOf(c_int));
        if (len <= int_size_max) return len;
        const message = "integral size {d} is larger than limit of {d}";
        return self.native.fail(message, .{ len, int_size_max });
    }

    /// The number that follows a letter.
    fn count(self: *Format, default: usize) Error!usize {
        const start = self.index;
        while (self.index < self.text.len and std.ascii.isDigit(self.text[self.index])) {
            self.index += 1;
        }
        if (self.index == start) return default;
        return std.fmt.parseInt(u31, self.text[start..self.index], 10) catch
            self.native.fail("integral size overflow", .{});
    }

    /// Do what a letter says that stands for no value.
    fn control(self: *Format, letter: u8) Error!void {
        switch (letter) {
            ' ' => {},
            '>' => self.endian = .big,
            '<' => self.endian = .little,
            '!' => {
                const alignment = try self.count(alignment_default);
                if (!std.math.isPowerOfTwo(alignment)) {
                    return self.native.fail("alignment {d} is not a power of 2", .{alignment});
                }
                self.alignment = alignment;
            },
            else => {
                const problem = try std.fmt.allocPrint(
                    self.native.arena,
                    "invalid format option '{c}'",
                    .{letter},
                );
                return self.native.failArgument(1, problem);
            },
        }
    }
};

fn isSigned(letter: u8) bool {
    return std.ascii.isLower(letter);
}

/// pack(format, value, ...)
fn pack(self: *Native) Error!c_int {
    var format: Format = try .init(self);
    var bytes = std.ArrayList(u8).empty;
    // An argument that is missing is a nil in the messages
    lua.lua_pushnil(self.state);
    self.count += 1;
    var argument: c_int = 2;
    while (try format.next(bytes.items.len)) |item| {
        try bytes.appendNTimes(self.arena, 0, item.padding);
        switch (item.letter) {
            'b', 'B', 'h', 'H', 'l', 'L', 'T', 'i', 'I' => {
                const value = try self.number(argument);
                try appendInt(self, &bytes, value, item.size, format.endian);
                argument += 1;
            },
            'x' => try bytes.append(self.arena, 0),
            'f' => {
                const value: f32 = @floatCast(try self.number(argument));
                try appendBits(self, &bytes, @as(u32, @bitCast(value)), format.endian);
                argument += 1;
            },
            'd' => {
                const value = try self.number(argument);
                try appendBits(self, &bytes, @as(u64, @bitCast(value)), format.endian);
                argument += 1;
            },
            'c', 's' => {
                const text = try self.text(argument);
                argument += 1;
                const len = if (item.size == 0) text.len else item.size;
                if (text.len < len) return self.failArgument(argument, "string too short");
                try bytes.appendSlice(self.arena, text[0..len]);
                if (item.letter == 's') try bytes.append(self.arena, 0);
            },
            else => try format.control(item.letter),
        }
    }
    self.pushText(bytes.items);
    return 1;
}

fn appendInt(
    self: *Native,
    bytes: *std.ArrayList(u8),
    value: f64,
    len: usize,
    endian: std.builtin.Endian,
) Error!void {
    // What does not fit into 64 bits has no meaning, and there is none here that surprises
    var rest: u64 = if (value < 0)
        @bitCast(std.math.lossyCast(i64, value))
    else
        std.math.lossyCast(u64, value);
    const added = try bytes.addManyAsSlice(self.arena, len);
    for (0..len) |index| {
        added[if (endian == .little) index else len - 1 - index] = @truncate(rest);
        rest >>= 8;
    }
}

fn appendBits(
    self: *Native,
    bytes: *std.ArrayList(u8),
    bits: anytype,
    endian: std.builtin.Endian,
) Error!void {
    var buffer: [@sizeOf(@TypeOf(bits))]u8 = undefined;
    std.mem.writeInt(@TypeOf(bits), &buffer, bits, endian);
    try bytes.appendSlice(self.arena, &buffer);
}

/// unpack(format, bytes, start): the values, and the place after the last one.
fn unpack(self: *Native) Error!c_int {
    var format: Format = try .init(self);
    const bytes = try self.text(2);
    const start = try self.integerOr(3, 1);
    if (start == 0) return self.failArgument(3, "offset must be 1 or greater");
    if (start < 0) return self.failArgument(2, "data string too short");
    var offset: usize = @intCast(start - 1);
    var count: c_int = 0;
    while (try format.next(offset)) |item| {
        offset +|= item.padding;
        var len = item.size;
        if (item.letter == 'c' and len == 0) {
            if (count == 0 or lua.lua_isnumber(self.state, -1) == 0) {
                return self.fail("format 'c0' needs a previous size", .{});
            }
            len = std.math.lossyCast(usize, lua.lua_tonumber(self.state, -1));
            lua.lua_pop(self.state, 1);
            count -= 1;
        }
        if (offset > bytes.len or len > bytes.len - offset) {
            return self.failArgument(2, "data string too short");
        }
        try self.makeRoom(3);
        const part = bytes[offset..][0..len];
        offset += len;
        switch (item.letter) {
            'b', 'B', 'h', 'H', 'l', 'L', 'T', 'i', 'I' => {
                const value = readInt(part, format.endian, isSigned(item.letter));
                lua.lua_pushnumber(self.state, value);
            },
            'f' => {
                const bits = std.mem.readInt(u32, part[0..4], format.endian);
                lua.lua_pushnumber(self.state, @as(f32, @bitCast(bits)));
            },
            'd' => {
                const bits = std.mem.readInt(u64, part[0..8], format.endian);
                lua.lua_pushnumber(self.state, @bitCast(bits));
            },
            'c' => self.pushText(part),
            's' => {
                const text_len = std.mem.findScalar(u8, bytes[offset..], 0) orelse
                    return self.fail("unfinished string in data", .{});
                self.pushText(bytes[offset..][0..text_len]);
                offset += text_len + 1;
            },
            'x' => continue,
            else => {
                try format.control(item.letter);
                continue;
            },
        }
        count += 1;
    }
    lua.lua_pushnumber(self.state, @floatFromInt(offset +| 1));
    return count + 1;
}

fn readInt(bytes: []const u8, endian: std.builtin.Endian, is_signed: bool) f64 {
    var value: u64 = 0;
    for (0..bytes.len) |index| {
        value = value << 8 | bytes[if (endian == .big) index else bytes.len - 1 - index];
    }
    if (!is_signed) return @floatFromInt(value);
    if (bytes.len > 0 and bytes.len < 8) {
        const unused: u6 = @intCast(64 - 8 * bytes.len);
        return @floatFromInt(@as(i64, @bitCast(value << unused)) >> unused);
    }
    return @floatFromInt(@as(i64, @bitCast(value)));
}

/// size(format)
fn size(self: *Native) Error!c_int {
    var format: Format = try .init(self);
    var total: usize = 0;
    while (try format.next(total)) |item| {
        if (item.letter == 's') {
            return self.failArgument(1, "option 's' has no fixed size");
        }
        if (item.letter == 'c' and item.size == 0) {
            return self.failArgument(1, "option 'c0' has no fixed size");
        }
        if (!std.ascii.isAlphanumeric(item.letter)) try format.control(item.letter);
        total +|= item.padding + item.size;
    }
    lua.lua_pushnumber(self.state, @floatFromInt(total));
    return 1;
}
