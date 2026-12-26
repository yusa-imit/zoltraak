//! Functions for scripts that are written in Zig.
//!
//! An error in Lua unwinds the stack, and LuaJIT cannot do that with the frames of Zig. So no
//! function here raises one: it answers with a message first, or with nil if all went well, and
//! the prelude raises that. The functions of Lua that could raise one themselves are not used
//! where that can happen, except if there is no more memory.
//!
//! Allocation: a function may use `arena`, which is empty again when it ends.

const std = @import("std");
const lua = @import("lua_ffi.zig");

const Allocator = std.mem.Allocator;
const ArenaAllocator = std.heap.ArenaAllocator;

pub const Error = error{ Failed, OutOfMemory };

/// How deep tables may be nested in each other. More would need too much of the server's stack.
pub const nesting_max = 2000;

/// How much memory a function leaves allocated for the next one.
const scratch_kept_max: usize = 64 * 1024;

/// A call of a function by a script. The arguments are the lowest values on the stack.
pub const Native = struct {
    state: *lua.lua_State,
    arena: Allocator,
    /// What the function is called in messages.
    name: []const u8,
    count: c_int,
    /// What is wrong if the function ends with `error.Failed`.
    message: []const u8 = "out of memory",

    pub fn fail(self: *Native, comptime format: []const u8, args: anytype) Error {
        self.message = try std.fmt.allocPrint(self.arena, format, args);
        return error.Failed;
    }

    pub fn failArgument(self: *Native, index: c_int, problem: []const u8) Error {
        return self.fail("bad argument #{d} to '{s}' ({s})", .{ index, self.name, problem });
    }

    pub fn failType(self: *Native, index: c_int, wanted: []const u8) Error {
        const problem = try std.fmt.allocPrint(self.arena, "{s} expected, got {s}", .{
            wanted, self.typeName(index),
        });
        return self.failArgument(index, problem);
    }

    pub fn typeName(self: *const Native, index: c_int) []const u8 {
        const kind = if (index > self.count) lua.LUA_TNONE else lua.lua_type(self.state, index);
        return std.mem.span(lua.lua_typename(self.state, kind));
    }

    /// The bytes of a string or a number, which stay valid as long as the argument is there.
    pub fn text(self: *Native, index: c_int) Error![]const u8 {
        if (index <= self.count) if (stringAt(self.state, index)) |value| return value;
        return self.failType(index, "string");
    }

    pub fn number(self: *Native, index: c_int) Error!f64 {
        if (index <= self.count and lua.lua_isnumber(self.state, index) != 0) {
            return lua.lua_tonumber(self.state, index);
        }
        return self.failType(index, "number");
    }

    pub fn integer(self: *Native, index: c_int) Error!i64 {
        return std.math.lossyCast(i64, try self.number(index));
    }

    pub fn integerOr(self: *Native, index: c_int, default: i64) Error!i64 {
        const is_absent = index > self.count or lua.lua_isnil(self.state, index);
        return if (is_absent) default else self.integer(index);
    }

    /// Every value that is pushed needs a place on the stack of Lua.
    pub fn makeRoom(self: *Native, values_count: c_int) Error!void {
        if (lua.lua_checkstack(self.state, values_count) == 0) {
            return self.fail("stack overflow", .{});
        }
    }

    pub fn pushText(self: *Native, value: []const u8) void {
        lua.lua_pushlstring(self.state, value.ptr, value.len);
    }
};

/// The value at `index` if it is a string or a number. Then it is a string from now on.
pub fn stringAt(state: *lua.lua_State, index: c_int) ?[]const u8 {
    var len: usize = 0;
    const start = lua.lua_tolstring(state, index, &len) orelse return null;
    return start[0..len];
}

/// Put `function` into the table on top of the stack. It pushes its results and returns how many
/// there are.
pub fn register(
    state: *lua.lua_State,
    scratch: *ArenaAllocator,
    comptime name: [:0]const u8,
    comptime function: fn (*Native) Error!c_int,
) void {
    const wrapper = struct {
        fn run(caller: *lua.lua_State) callconv(.c) c_int {
            const memory: *ArenaAllocator =
                @ptrCast(@alignCast(lua.lua_touserdata(caller, lua.lua_upvalueindex(1))));
            defer _ = memory.reset(.{ .retain_with_limit = scratch_kept_max });
            var native: Native = .{
                .state = caller,
                .arena = memory.allocator(),
                .name = comptime messageName(name),
                .count = lua.lua_gettop(caller),
            };
            const results_count = function(&native) catch {
                lua.lua_settop(caller, 0);
                native.pushText(native.message);
                return 1;
            };
            lua.lua_pushnil(caller);
            lua.lua_insert(caller, -(results_count + 1));
            return results_count + 1;
        }
    };
    lua.lua_pushlightuserdata(state, scratch);
    lua.lua_pushcclosure(state, wrapper.run, 1);
    lua.lua_setfield(state, -2, name.ptr);
}

/// What follows the name of the library.
fn messageName(comptime name: []const u8) []const u8 {
    const index = std.mem.findScalar(u8, name, '_') orelse return name;
    return name[index + 1 ..];
}
