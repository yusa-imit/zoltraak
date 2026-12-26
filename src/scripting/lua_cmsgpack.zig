//! MessagePack for scripts: what the library cmsgpack 0.4.0 does, which Redis has built in.
//!
//! A table is an array if its keys are the integers from 1 on without a hole, and a map if not. A
//! number without a fraction is an integer, and one that fits into 32 bits takes no more. What
//! MessagePack has no word for becomes a nil.

const std = @import("std");
const lua = @import("lua_ffi.zig");
const native = @import("native.zig");

const Error = native.Error;
const Native = native.Native;

/// A table in so many others is a nil.
const pack_depth_max = 16;

/// The first byte of a value says what it is. Small values are in this byte themselves: integers
/// from 0 to 127 as they are and from -32 to -1 too, and the length of the others in the low bits.
const small_map: u8 = 0x80;
const small_array: u8 = 0x90;
const small_text: u8 = 0xa0;
const Kind = enum(u8) {
    nil = 0xc0,
    false = 0xc2,
    true = 0xc3,
    float32 = 0xca,
    float64 = 0xcb,
    unsigned8 = 0xcc,
    unsigned16 = 0xcd,
    unsigned32 = 0xce,
    unsigned64 = 0xcf,
    signed8 = 0xd0,
    signed16 = 0xd1,
    signed32 = 0xd2,
    signed64 = 0xd3,
    text8 = 0xd9,
    text16 = 0xda,
    text32 = 0xdb,
    array16 = 0xdc,
    array32 = 0xdd,
    map16 = 0xde,
    map32 = 0xdf,
    _,
};

pub fn register(state: *lua.lua_State, scratch: *std.heap.ArenaAllocator) void {
    native.register(state, scratch, "cmsgpack_pack", pack);
    native.register(state, scratch, "cmsgpack_unpack", unpack);
    native.register(state, scratch, "cmsgpack_unpack_one", unpackOne);
    native.register(state, scratch, "cmsgpack_unpack_limit", unpackLimit);
}

const Packer = struct {
    native: *Native,
    bytes: std.ArrayList(u8) = .empty,

    /// Add the value on top of the stack, and leave it there.
    fn value(self: *Packer, depth: u32) Error!void {
        const state = self.native.state;
        switch (lua.lua_type(state, -1)) {
            lua.LUA_TBOOLEAN => {
                try self.kind(if (lua.lua_toboolean(state, -1) != 0) .true else .false);
            },
            lua.LUA_TNUMBER => try self.number(lua.lua_tonumber(state, -1)),
            lua.LUA_TSTRING => try self.text(native.stringAt(state, -1).?),
            lua.LUA_TTABLE => {
                if (depth == pack_depth_max) return self.kind(.nil);
                try self.native.makeRoom(3);
                try self.table(depth + 1);
            },
            else => try self.kind(.nil),
        }
    }

    fn kind(self: *Packer, first: Kind) Error!void {
        try self.bytes.append(self.native.arena, @backingInt(first));
    }

    fn sized(self: *Packer, first: Kind, comptime T: type, size: T) Error!void {
        try self.kind(first);
        const bytes = std.mem.toBytes(std.mem.nativeToBig(T, size));
        try self.bytes.appendSlice(self.native.arena, &bytes);
    }

    fn number(self: *Packer, digits: f64) Error!void {
        // Up to here a f64 may be an i64
        if (@trunc(digits) == digits and digits >= -0x1p63 and digits < 0x1p63) {
            return self.integer(@intFromFloat(digits));
        }
        const short: f32 = @floatCast(digits);
        if (short == digits) return self.sized(.float32, u32, @bitCast(short));
        try self.sized(.float64, u64, @bitCast(digits));
    }

    fn integer(self: *Packer, digits: i64) Error!void {
        if (digits >= -32 and digits <= 127) {
            return self.bytes.append(self.native.arena, @bitCast(@as(i8, @intCast(digits))));
        }
        if (digits >= 0) {
            if (std.math.cast(u8, digits)) |short| return self.sized(.unsigned8, u8, short);
            if (std.math.cast(u16, digits)) |short| return self.sized(.unsigned16, u16, short);
            if (std.math.cast(u32, digits)) |short| return self.sized(.unsigned32, u32, short);
            return self.sized(.unsigned64, u64, @intCast(digits));
        }
        if (std.math.cast(i8, digits)) |short| return self.sized(.signed8, u8, @bitCast(short));
        if (std.math.cast(i16, digits)) |short| return self.sized(.signed16, u16, @bitCast(short));
        if (std.math.cast(i32, digits)) |short| return self.sized(.signed32, u32, @bitCast(short));
        return self.sized(.signed64, u64, @bitCast(digits));
    }

    fn text(self: *Packer, bytes: []const u8) Error!void {
        if (bytes.len < 32) {
            try self.bytes.append(self.native.arena, small_text | @as(u8, @intCast(bytes.len)));
        } else if (std.math.cast(u8, bytes.len)) |len| {
            try self.sized(.text8, u8, len);
        } else if (std.math.cast(u16, bytes.len)) |len| {
            try self.sized(.text16, u16, len);
        } else {
            const len = std.math.cast(u32, bytes.len) orelse
                return self.native.fail("string too long", .{});
            try self.sized(.text32, u32, len);
        }
        try self.bytes.appendSlice(self.native.arena, bytes);
    }

    fn table(self: *Packer, depth: u32) Error!void {
        const state = self.native.state;
        const count, const is_array = self.sizes();
        try self.head(count, if (is_array) small_array else small_map, if (is_array)
            .{ .array16, .array32 }
        else
            .{ .map16, .map32 });
        if (is_array) {
            for (0..count) |index| {
                lua.lua_rawgeti(state, -1, @intCast(index + 1));
                try self.value(depth);
                lua.lua_pop(state, 1);
            }
            return;
        }
        lua.lua_pushnil(state);
        while (lua.lua_next(state, -2) != 0) {
            // The key a second time, since `value` could turn a number into a string
            lua.lua_pushvalue(state, -2);
            try self.value(depth);
            lua.lua_pop(state, 1);
            try self.value(depth);
            lua.lua_pop(state, 1);
        }
    }

    /// How many values the table on top of the stack has, and whether it is an array.
    fn sizes(self: *Packer) struct { u32, bool } {
        const state = self.native.state;
        var count: u32 = 0;
        var highest: f64 = 0;
        var has_other_keys = false;
        lua.lua_pushnil(state);
        while (lua.lua_next(state, -2) != 0) {
            lua.lua_pop(state, 1);
            count += 1;
            const is_number = lua.lua_type(state, -1) == lua.LUA_TNUMBER;
            const place = if (is_number) lua.lua_tonumber(state, -1) else 0;
            if (place < 1 or @floor(place) != place) has_other_keys = true;
            highest = @max(highest, place);
        }
        const count_exact: f64 = @floatFromInt(count);
        return .{ count, !has_other_keys and highest == count_exact };
    }

    fn head(self: *Packer, count: u32, small: u8, long: [2]Kind) Error!void {
        if (count < 16) {
            return self.bytes.append(self.native.arena, small | @as(u8, @intCast(count)));
        }
        if (std.math.cast(u16, count)) |short| return self.sized(long[0], u16, short);
        try self.sized(long[1], u32, count);
    }
};

/// pack(value, ...): all values one after the other.
fn pack(self: *Native) Error!c_int {
    if (self.count == 0) return self.failArgument(0, "MessagePack pack needs input.");
    var packer: Packer = .{ .native = self };
    var index: c_int = 1;
    try self.makeRoom(1);
    while (index <= self.count) : (index += 1) {
        lua.lua_pushvalue(self.state, index);
        try packer.value(0);
        lua.lua_pop(self.state, 1);
    }
    self.pushText(packer.bytes.items);
    return 1;
}

const Unpacker = struct {
    native: *Native,
    bytes: []const u8,
    index: usize,

    fn take(self: *Unpacker, len: usize) Error![]const u8 {
        if (self.bytes.len - self.index < len) {
            return self.native.fail("Missing bytes in input.", .{});
        }
        defer self.index += len;
        return self.bytes[self.index..][0..len];
    }

    fn int(self: *Unpacker, comptime T: type) Error!T {
        const bytes = try self.take(@sizeOf(T));
        return std.mem.readInt(T, bytes[0..@sizeOf(T)], .big);
    }

    fn pushInt(self: *Unpacker, comptime T: type) Error!void {
        lua.lua_pushnumber(self.native.state, @floatFromInt(try self.int(T)));
    }

    /// Push the next value.
    fn value(self: *Unpacker, depth: u32) Error!void {
        const state = self.native.state;
        const first = (try self.take(1))[0];
        switch (first) {
            0...0x7f => return lua.lua_pushnumber(state, @floatFromInt(first)),
            0xe0...0xff => {
                return lua.lua_pushnumber(state, @floatFromInt(@as(i8, @bitCast(first))));
            },
            small_text...small_text + 31 => return self.text(first - small_text),
            small_array...small_array + 15 => return self.array(first - small_array, depth),
            small_map...small_map + 15 => return self.map(first - small_map, depth),
            else => {},
        }
        switch (@as(Kind, @fromBackingInt(@intCast(first)))) {
            .nil => lua.lua_pushnil(state),
            .false => lua.lua_pushboolean(state, 0),
            .true => lua.lua_pushboolean(state, 1),
            .float32 => lua.lua_pushnumber(state, @as(f32, @bitCast(try self.int(u32)))),
            .float64 => lua.lua_pushnumber(state, @bitCast(try self.int(u64))),
            .unsigned8 => try self.pushInt(u8),
            .unsigned16 => try self.pushInt(u16),
            .unsigned32 => try self.pushInt(u32),
            .unsigned64 => try self.pushInt(u64),
            .signed8 => try self.pushInt(i8),
            .signed16 => try self.pushInt(i16),
            .signed32 => try self.pushInt(i32),
            .signed64 => try self.pushInt(i64),
            .text8 => try self.text(try self.int(u8)),
            .text16 => try self.text(try self.int(u16)),
            .text32 => try self.text(try self.int(u32)),
            .array16 => try self.array(try self.int(u16), depth),
            .array32 => try self.array(try self.int(u32), depth),
            .map16 => try self.map(try self.int(u16), depth),
            .map32 => try self.map(try self.int(u32), depth),
            _ => return self.native.fail("Bad data format in input.", .{}),
        }
    }

    fn text(self: *Unpacker, len: usize) Error!void {
        self.native.pushText(try self.take(len));
    }

    fn descend(self: *Unpacker, depth: u32) Error!void {
        if (depth >= native.nesting_max) return self.native.fail("stack overflow", .{});
        try self.native.makeRoom(3);
        lua.lua_createtable(self.native.state, 0, 0);
    }

    fn array(self: *Unpacker, count: u32, depth: u32) Error!void {
        try self.descend(depth);
        for (0..count) |index| {
            try self.value(depth + 1);
            lua.lua_rawseti(self.native.state, -2, @intCast(index + 1));
        }
    }

    fn map(self: *Unpacker, count: u32, depth: u32) Error!void {
        const state = self.native.state;
        try self.descend(depth);
        for (0..count) |_| {
            try self.value(depth + 1);
            const is_nan = lua.lua_type(state, -1) == lua.LUA_TNUMBER and
                std.math.isNan(lua.lua_tonumber(state, -1));
            if (is_nan) return self.native.fail("table index is NaN", .{});
            if (lua.lua_isnil(state, -1)) return self.native.fail("table index is nil", .{});
            try self.value(depth + 1);
            lua.lua_rawset(state, -3);
        }
    }
};

/// unpack(text): all values that are there.
fn unpack(self: *Native) Error!c_int {
    return unpackSome(self, null, 0);
}

/// unpack_one(text, start): the place after the first value from `start` on, or -1 if that is the
/// end, and the value.
fn unpackOne(self: *Native) Error!c_int {
    _ = try self.text(1);
    return unpackSome(self, 1, try self.integerOr(2, 0));
}

/// unpack_limit(text, limit, start): the same for up to `limit` values.
fn unpackLimit(self: *Native) Error!c_int {
    _ = try self.text(1);
    const limit = try self.integer(2);
    const start = try self.integerOr(3, 0);
    return unpackSome(self, if (limit == 0 and start == 0) null else limit, start);
}

fn unpackSome(self: *Native, limit: ?i64, start: i64) Error!c_int {
    const bytes = try self.text(1);
    if (start < 0 or (limit orelse 0) < 0) {
        const message = "Invalid request to unpack with offset of {d} and limit of {d}.";
        return self.fail(message, .{ start, bytes.len });
    }
    if (start > bytes.len) {
        const message = "Start offset {d} greater than input length {d}.";
        return self.fail(message, .{ start, bytes.len });
    }
    var unpacker: Unpacker = .{ .native = self, .bytes = bytes, .index = @intCast(start) };
    var count: c_int = 0;
    while (unpacker.index < bytes.len) : (count += 1) {
        if (limit) |count_max| if (count >= count_max) break;
        try self.makeRoom(3);
        try unpacker.value(0);
    }
    if (limit == null) return count;
    try self.makeRoom(2);
    const is_end = unpacker.index == bytes.len;
    lua.lua_pushnumber(self.state, if (is_end) -1 else @floatFromInt(unpacker.index));
    lua.lua_insert(self.state, self.count + 1);
    return count + 1;
}
