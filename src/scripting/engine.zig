//! Lua, as scripts use it.
//!
//! There is one state of Lua for all scripts, so that a script that has run before needs no time
//! to get ready. `prelude.lua` decides what they see and keeps them from changing it. Commands go
//! to the server through a `Host`, and values are converted as in Redis: what a client would get
//! as a number is a number, there is nothing where Lua has `false`, and an error or a status is a
//! table with one field.
//!
//! LuaJIT compiles nothing here, because it would not look after the clock in what it has
//! compiled: a script without an end could not be stopped.
//!
//! Allocation: Lua allocates for itself. `scratch` is for one function in Zig at a time.

const std = @import("std");
const lua = @import("lua_ffi.zig");
const lua_cjson = @import("lua_cjson.zig");
const lua_cmsgpack = @import("lua_cmsgpack.zig");
const lua_struct = @import("lua_struct.zig");
const libraries = @import("libraries.zig");
const native = @import("native.zig");
const numbers = @import("../utils/numbers.zig");
const version_mod = @import("../version.zig");
const Reply = @import("../protocol/reply.zig").Reply;

const Allocator = std.mem.Allocator;
const ArenaAllocator = std.heap.ArenaAllocator;
const Native = native.Native;

/// What a script says of itself, spelled as there.
pub const Flag = enum {
    /// It changes nothing, so it may also run where nothing may be changed.
    @"no-writes",
    @"no-cluster",
    // The others say what a server should do that has too much data, has lost its primary, or knows
    // only some of the keys. This one runs such a script anyway.
    @"allow-oom",
    @"allow-stale",
    @"allow-cross-slot-keys",
};

pub const Flags = std.EnumSet(Flag);

/// Called from time to time while Lua runs.
pub const Pauser = struct {
    context: *anyopaque,
    /// Look after others. Returns whether the script has to end.
    mustEnd: *const fn (*anyopaque) bool,
};

/// What the code of a library has registered, or what is wrong with it.
pub const Registry = struct {
    arena: Allocator,
    functions: std.ArrayList(libraries.Function) = .empty,
    problem: []const u8 = "",
};

/// What a script needs of the server.
pub const Host = struct {
    context: *anyopaque,
    /// Run a command and return its reply, which may be an error, for the protocol that the
    /// script has chosen. The reply stays valid until the next call.
    call: *const fn (*anyopaque, words: []const []const u8, is_resp3: bool) []const u8,
    /// Whether the user of the script may run the command. Null if there is no such command.
    mayCall: *const fn (*anyopaque, words: []const []const u8) ?bool,
    /// See `Pauser`.
    pause: *const fn (*anyopaque) bool,
};

pub const Engine = struct {
    gpa: Allocator,
    state: *lua.lua_State,
    scratch: ArenaAllocator,
    /// The functions of the prelude that run a script and the code of a library.
    run_ref: c_int,
    load_ref: c_int,
    /// Of the script that runs.
    host: ?Host = null,
    pauser: ?Pauser = null,
    /// Of the library that is loaded.
    registry: ?*Registry = null,
    /// Whether the script that runs gets replies in RESP3.
    is_resp3: bool = false,
    random: Random = .{},
    /// The least that Lua has had since the last step of `collect`.
    memory_kept: u64 = 0,

    pub fn create(gpa: Allocator) !*Engine {
        const state = lua.luaL_newstate() orelse return error.OutOfMemory;
        errdefer lua.lua_close(state);
        const self = try gpa.create(Engine);
        errdefer gpa.destroy(self);
        self.* = .{
            .gpa = gpa,
            .state = state,
            .scratch = .init(gpa),
            .run_ref = undefined,
            .load_ref = undefined,
        };
        try self.prepare();
        return self;
    }

    pub fn destroy(self: *Engine) void {
        lua.lua_close(self.state);
        self.scratch.deinit();
        self.gpa.destroy(self);
    }

    /// How much memory Lua has, which it does not get from `gpa`.
    pub fn memoryBytes(self: *const Engine) u64 {
        const kilobytes = lua.lua_gc(self.state, lua.LUA_GCCOUNT, 0);
        const rest = lua.lua_gc(self.state, lua.LUA_GCCOUNTB, 0);
        return @as(u64, @intCast(kilobytes)) * 1024 + @as(u64, @intCast(rest));
    }

    fn prepare(self: *Engine) !void {
        const state = self.state;
        _ = lua.luaJIT_setmode(state, 0, lua.LUAJIT_MODE_ENGINE);
        for ([_]*const fn (*lua.lua_State) callconv(.c) c_int{
            lua.luaopen_base, lua.luaopen_table, lua.luaopen_string,
            lua.luaopen_math, lua.luaopen_bit,   lua.luaopen_debug,
        }) |open| {
            lua.lua_pushcclosure(state, open, 0);
            if (lua.lua_pcall(state, 0, 0, 0) != lua.LUA_OK) return error.OutOfMemory;
        }

        const prelude = @embedFile("prelude.lua");
        const status = lua.luaL_loadbufferx(state, prelude, prelude.len, "=prelude", "t");
        if (status != lua.LUA_OK) return self.failPrelude();
        self.pushNatives();
        if (lua.lua_pcall(state, 1, 3, 0) != lua.LUA_OK) return self.failPrelude();
        self.load_ref = lua.luaL_ref(state, lua.LUA_REGISTRYINDEX);
        self.run_ref = lua.luaL_ref(state, lua.LUA_REGISTRYINDEX);
        // Functions that are compiled from now on see only this
        lua.lua_replace(state, lua.LUA_GLOBALSINDEX);
    }

    fn failPrelude(self: *Engine) error{ OutOfMemory, PreludeFailed } {
        const message = native.stringAt(self.state, -1) orelse "no message";
        std.log.err("scripts: {s}", .{message});
        return error.PreludeFailed;
    }

    fn pushNatives(self: *Engine) void {
        const state = self.state;
        lua.lua_createtable(state, 0, 0);
        lua.lua_pushlightuserdata(state, null);
        lua.lua_setfield(state, -2, "null");
        lua.lua_pushstring(state, version_mod.redis);
        lua.lua_setfield(state, -2, "version");
        lua.lua_pushnumber(state, version_mod.redis_number);
        lua.lua_setfield(state, -2, "version_number");
        lua_cjson.register(state, &self.scratch);
        lua_cmsgpack.register(state, &self.scratch);
        lua_struct.register(state, &self.scratch);
        native.register(state, &self.scratch, "math_random", mathRandom);
        native.register(state, &self.scratch, "math_randomseed", mathRandomSeed);
        native.register(state, &self.scratch, "redis_call", redisCall);
        native.register(state, &self.scratch, "redis_acl_check_cmd", redisMayCall);
        native.register(state, &self.scratch, "redis_sha1hex", redisDigest);
        native.register(state, &self.scratch, "redis_log", redisLog);
        native.register(state, &self.scratch, "redis_setresp", redisSetResp);
        native.register(state, &self.scratch, "engine_pause", pause);
        native.register(state, &self.scratch, "engine_register", registerFunction);
    }

    /// A script that has been compiled or a function of a library, as a number in the registry of
    /// Lua.
    pub const Function = enum(c_int) { _ };

    pub fn release(self: *Engine, function: Function) void {
        lua.luaL_unref(self.state, lua.LUA_REGISTRYINDEX, @backingInt(function));
    }

    /// Compile a script. If it is wrong, `problem` says what is, until Lua runs again.
    pub fn compile(
        self: *Engine,
        code: []const u8,
        problem: *[]const u8,
    ) error{InvalidScript}!Function {
        const status = lua.luaL_loadbufferx(self.state, code.ptr, code.len, "@user_script", "t");
        if (status != lua.LUA_OK) {
            problem.* = native.stringAt(self.state, -1) orelse "no message";
            lua.lua_pop(self.state, 1);
            return error.InvalidScript;
        }
        return @fromBackingInt(@intCast(lua.luaL_ref(self.state, lua.LUA_REGISTRYINDEX)));
    }

    /// Run the code of a library, which may do little else than register functions. If it fails,
    /// `registry` says why, and what it has registered until then still has to be released.
    pub fn loadLibrary(
        self: *Engine,
        code: []const u8,
        registry: *Registry,
        pauser: ?Pauser,
    ) error{ InvalidLibrary, OutOfMemory }!void {
        const state = self.state;
        std.debug.assert(self.host == null);
        std.debug.assert(lua.lua_gettop(state) == 0);
        self.registry = registry;
        self.pauser = pauser;
        defer self.registry = null;
        defer self.pauser = null;
        defer lua.lua_settop(state, 0);

        lua.lua_rawgeti(state, lua.LUA_REGISTRYINDEX, self.load_ref);
        var kind: []const u8 = "compiling function";
        if (lua.luaL_loadbufferx(state, code.ptr, code.len, "@user_function", "t") == lua.LUA_OK) {
            kind = "registering functions";
            if (lua.lua_pcall(state, 1, 1, 0) != lua.LUA_OK) {
                _ = lua.lua_sethook(state, null, 0, 0);
            } else if (lua.lua_isnil(state, -1)) return;
        }
        const problem = native.stringAt(state, -1) orelse "no message";
        const message = "Error {s}: {s}";
        registry.problem = try std.fmt.allocPrint(registry.arena, message, .{ kind, problem });
        return error.InvalidLibrary;
    }

    pub const Script = struct {
        function: Function,
        /// For messages: the digest of a script or the name of a function.
        name: []const u8,
        /// Whether it belongs to a library. Then it gets the keys and arguments when it is called.
        is_function: bool,
        /// Whether it is no more than one line.
        is_line: bool,
        keys: []const []const u8,
        arguments: []const []const u8,
    };

    /// Run a script and write its result into `reply`. Returns whether that is the error of a
    /// command that it has called.
    pub fn run(self: *Engine, script: Script, host: Host, reply: *Reply) Allocator.Error!bool {
        const state = self.state;
        std.debug.assert(self.host == null); // no script runs another
        std.debug.assert(lua.lua_gettop(state) == 0);
        self.host = host;
        self.pauser = .{ .context = host.context, .mustEnd = host.pause };
        self.is_resp3 = false;
        defer self.host = null;
        defer self.pauser = null;
        defer {
            lua.lua_settop(state, 0);
            self.collect();
        }

        lua.lua_rawgeti(state, lua.LUA_REGISTRYINDEX, self.run_ref);
        lua.lua_rawgeti(state, lua.LUA_REGISTRYINDEX, @backingInt(script.function));
        pushTexts(state, script.keys);
        pushTexts(state, script.arguments);
        lua.lua_pushboolean(state, @intFromBool(script.is_function));
        // The prelude catches the errors of the script, so there are only those of Lua here, like a
        // lack of memory. Then the prelude has not cleared up.
        if (lua.lua_pcall(state, 4, 2, 0) != lua.LUA_OK) {
            _ = lua.lua_sethook(state, null, 0, 0);
            try self.writeError(reply, script);
            return false;
        }
        const is_from_command = self.isFromCommand();
        const is_answer = lua.lua_toboolean(state, -2) != 0;
        try if (is_answer) self.writeValue(reply, 0) else self.writeError(reply, script);
        return is_from_command;
    }

    /// Free what the scripts have left behind. Lua does that by itself, little by little, but not
    /// after a script has stopped it. A step starts it again.
    fn collect(self: *Engine) void {
        const memory = self.memoryBytes();
        self.memory_kept = @min(self.memory_kept, memory);
        const kilobytes = (memory - self.memory_kept) / 1024;
        if (kilobytes < 256) return;
        _ = lua.lua_gc(self.state, lua.LUA_GCSTEP, @intCast(@min(kilobytes, 1024)));
        self.memory_kept = self.memoryBytes();
    }

    /// Whether the value on top of the stack is an error that the server has answered with.
    fn isFromCommand(self: *Engine) bool {
        const state = self.state;
        if (!lua.lua_istable(state, -1)) return false;
        if (!self.pushField("ignore_error_stats_update", lua.LUA_TBOOLEAN)) return false;
        defer lua.lua_pop(state, 1);
        return lua.lua_toboolean(state, -1) != 0;
    }

    fn pushTexts(state: *lua.lua_State, texts: []const []const u8) void {
        lua.lua_createtable(state, @intCast(texts.len), 0);
        for (texts, 1..) |text, place| {
            lua.lua_pushlstring(state, text.ptr, text.len);
            lua.lua_rawseti(state, -2, @intCast(place));
        }
    }

    // From Lua to a client --------------------------------------------------------------------

    /// Write the error on top of the stack: what the prelude knows of it, or a text of Lua.
    fn writeError(self: *Engine, reply: *Reply, script: Script) Allocator.Error!void {
        const state = self.state;
        var message = std.ArrayList(u8).empty;
        defer message.deinit(self.gpa);
        if (!lua.lua_istable(state, -1)) {
            const text = native.stringAt(state, -1) orelse "execution failure";
            try message.print(self.gpa, "ERR {s}", .{text});
            return writeLine(reply, '-', message.items);
        }
        const index = lua.lua_gettop(state);
        lua.lua_getfield(state, index, "err");
        lua.lua_getfield(state, index, "source");
        lua.lua_getfield(state, index, "line");
        const text = native.stringAt(state, index + 1) orelse "ERR unknown error";
        try message.print(self.gpa, "{s} script: {s}", .{ text, script.name });
        if (native.stringAt(state, index + 2)) |source| {
            const line = lua.lua_tonumber(state, index + 3);
            try message.print(self.gpa, ", on {s}:{d}.", .{ source, line });
        } else {
            // LuaJIT forgets who has made the last call of a function
            const source = if (script.is_function) "@user_function" else "@user_script";
            const line = if (script.is_line) ":1" else "";
            try message.print(self.gpa, ", on {s}{s}.", .{ source, line });
        }
        try writeLine(reply, '-', message.items);
    }

    /// Write the value on top of the stack and take it from there.
    fn writeValue(self: *Engine, reply: *Reply, depth: u32) Allocator.Error!void {
        const state = self.state;
        defer lua.lua_pop(state, 1);
        switch (lua.lua_type(state, -1)) {
            lua.LUA_TSTRING => try reply.text(native.stringAt(state, -1).?),
            lua.LUA_TNUMBER => try reply.integer(toInteger(lua.lua_tonumber(state, -1))),
            lua.LUA_TBOOLEAN => {
                const value = lua.lua_toboolean(state, -1) != 0;
                if (self.is_resp3) return reply.boolean(value);
                return if (value) reply.integer(1) else reply.nothing();
            },
            lua.LUA_TTABLE => {
                if (depth == native.nesting_max or lua.lua_checkstack(state, 4) == 0) {
                    return writeLine(reply, '-', "ERR reached lua stack limit");
                }
                try self.writeTable(reply, depth + 1);
            },
            else => try reply.nothing(),
        }
    }

    /// Write the table on top of the stack: as what its field says, or as an array.
    fn writeTable(self: *Engine, reply: *Reply, depth: u32) Allocator.Error!void {
        const state = self.state;
        if (self.pushField("err", lua.LUA_TSTRING)) {
            defer lua.lua_pop(state, 1);
            return writeLine(reply, '-', native.stringAt(state, -1).?);
        }
        if (self.pushField("ok", lua.LUA_TSTRING)) {
            defer lua.lua_pop(state, 1);
            return writeLine(reply, '+', native.stringAt(state, -1).?);
        }
        if (self.pushField("double", lua.LUA_TNUMBER)) {
            defer lua.lua_pop(state, 1);
            return reply.double(lua.lua_tonumber(state, -1));
        }
        for ([_][:0]const u8{ "map", "set" }) |name| {
            if (!self.pushField(name, lua.LUA_TTABLE)) continue;
            defer lua.lua_pop(state, 1);
            return self.writePairs(reply, name[0] == 'm', depth);
        }
        if (self.pushField("big_number", lua.LUA_TSTRING)) {
            defer lua.lua_pop(state, 1);
            const digits = native.stringAt(state, -1).?;
            return if (reply.is_resp3) writeLine(reply, '(', digits) else reply.text(digits);
        }
        if (self.pushField("verbatim_string", lua.LUA_TTABLE)) {
            defer lua.lua_pop(state, 1);
            if (try self.writeVerbatim(reply)) return;
        }
        try self.writeArray(reply, depth);
    }

    /// Push a field of the table on top of the stack, if it has that type.
    fn pushField(self: *Engine, name: [:0]const u8, kind: c_int) bool {
        lua.lua_pushstring(self.state, name.ptr);
        lua.lua_rawget(self.state, -2);
        if (lua.lua_type(self.state, -1) == kind) return true;
        lua.lua_pop(self.state, 1);
        return false;
    }

    /// Write the table on top of the stack as a map, or its keys as a set.
    fn writePairs(
        self: *Engine,
        reply: *Reply,
        is_map: bool,
        depth: u32,
    ) Allocator.Error!void {
        const state = self.state;
        var count: u64 = 0;
        lua.lua_pushnil(state);
        while (lua.lua_next(state, -2) != 0) : (count += 1) lua.lua_pop(state, 1);
        try if (is_map) reply.map(count) else reply.set(count);
        lua.lua_pushnil(state);
        while (lua.lua_next(state, -2) != 0) {
            // A copy of the key, which the next step needs as it is
            lua.lua_pushvalue(state, -2);
            try self.writeValue(reply, depth);
            if (is_map) try self.writeValue(reply, depth) else lua.lua_pop(state, 1);
        }
    }

    fn writeVerbatim(self: *Engine, reply: *Reply) Allocator.Error!bool {
        const state = self.state;
        if (!self.pushField("string", lua.LUA_TSTRING)) return false;
        defer lua.lua_pop(state, 1);
        const text = native.stringAt(state, -1).?;
        lua.lua_pushvalue(state, -2);
        defer lua.lua_pop(state, 1);
        if (!self.pushField("format", lua.LUA_TSTRING)) return false;
        defer lua.lua_pop(state, 1);
        const format = native.stringAt(state, -1).?;
        if (!reply.is_resp3) {
            try reply.text(text);
            return true;
        }
        // A format has always three letters
        var letters = "   ".*;
        const len = @min(format.len, letters.len);
        @memcpy(letters[0..len], format[0..len]);
        try reply.bytes.print(reply.gpa, "={d}\r\n{s}:{s}\r\n", .{ text.len + 4, letters, text });
        return true;
    }

    /// Write the values of the table on top of the stack from the first to the last before a hole.
    fn writeArray(self: *Engine, reply: *Reply, depth: u32) Allocator.Error!void {
        const state = self.state;
        var count: c_int = 0;
        while (true) : (count += 1) {
            lua.lua_rawgeti(state, -1, count + 1);
            defer lua.lua_pop(state, 1);
            if (lua.lua_isnil(state, -1)) break;
        }
        try reply.array(@intCast(count));
        var place: c_int = 1;
        while (place <= count) : (place += 1) {
            lua.lua_rawgeti(state, -1, place);
            try self.writeValue(reply, depth);
        }
    }
};

/// Write an error or a status, which has only one line.
fn writeLine(reply: *Reply, kind: u8, text: []const u8) Allocator.Error!void {
    try reply.bytes.append(reply.gpa, kind);
    const start = reply.bytes.items.len;
    try reply.bytes.appendSlice(reply.gpa, text);
    for (reply.bytes.items[start..]) |*byte| {
        if (byte.* == '\r' or byte.* == '\n') byte.* = ' ';
    }
    try reply.bytes.appendSlice(reply.gpa, "\r\n");
}

/// As in C on x86: without the fraction, and the smallest integer for what does not fit.
fn toInteger(value: f64) i64 {
    if (value >= -0x1p63 and value < 0x1p63) return @intFromFloat(value);
    return std.math.minInt(i64);
}

fn engineOf(self: *Native) *Engine {
    const scratch: *ArenaAllocator =
        @ptrCast(@alignCast(lua.lua_touserdata(self.state, lua.lua_upvalueindex(1))));
    return @alignCast(@fieldParentPtr("scratch", scratch));
}

// From the server to Lua ----------------------------------------------------------------------

/// redis_call(word, ...): whether the answer is an error, and the answer.
fn redisCall(self: *Native) native.Error!c_int {
    const engine = engineOf(self);
    const words = readWords(self) catch |err| switch (err) {
        error.Failed => return pushError(self, self.message),
        error.OutOfMemory => return err,
    };
    const host = engine.host orelse {
        return pushError(self, "no command can run now");
    };
    var reader: ReplyReader = .{
        .native = self,
        .bytes = host.call(host.context, words, engine.is_resp3),
        .is_resp3 = engine.is_resp3,
    };
    const is_error = reader.bytes.len > 0 and reader.bytes[0] == '-';
    lua.lua_pushboolean(self.state, @intFromBool(is_error));
    try reader.value(0);
    return 2;
}

fn pushError(self: *Native, problem: []const u8) native.Error!c_int {
    lua.lua_pushboolean(self.state, 1);
    pushErrorTable(self, try std.fmt.allocPrint(self.arena, "ERR {s}", .{problem}));
    return 2;
}

/// The error of a command is a table. The flag says that the server has counted it already.
fn pushErrorTable(self: *Native, message: []const u8) void {
    lua.lua_createtable(self.state, 0, 2);
    self.pushText(message);
    lua.lua_setfield(self.state, -2, "err");
    lua.lua_pushboolean(self.state, 1);
    lua.lua_setfield(self.state, -2, "ignore_error_stats_update");
}

/// The arguments as the words of a command.
fn readWords(self: *Native) native.Error![]const []const u8 {
    if (self.count == 0) {
        const message = "Please specify at least one argument for this redis lib call";
        return self.fail(message, .{});
    }
    const words = try self.arena.alloc([]const u8, @intCast(self.count));
    for (words, 1..) |*word, index| {
        const place: c_int = @intCast(index);
        word.* = switch (lua.lua_type(self.state, place)) {
            lua.LUA_TNUMBER => try formatArgument(self.arena, lua.lua_tonumber(self.state, place)),
            lua.LUA_TSTRING => native.stringAt(self.state, place).?,
            else => return self.fail("Lua redis lib command arguments must be " ++
                "strings or integers", .{}),
        };
    }
    return words;
}

/// As Redis does since version 7.2: a number without a fraction has no exponent if it fits, and
/// others have as few digits as tell them apart.
fn formatArgument(arena: Allocator, value: f64) Allocator.Error![]const u8 {
    if (@trunc(value) == value and @abs(value) < 0x1p62) {
        return std.fmt.allocPrint(arena, "{d}", .{@as(i64, @intFromFloat(value))});
    }
    return numbers.allocDouble(arena, value);
}

/// Makes values for Lua of the reply to a command.
const ReplyReader = struct {
    native: *Native,
    bytes: []const u8,
    index: usize = 0,
    is_resp3: bool,

    /// What stands before the next line break.
    fn line(self: *ReplyReader) []const u8 {
        const rest = self.bytes[self.index..];
        const len = std.mem.find(u8, rest, "\r\n") orelse rest.len;
        self.index = @min(self.bytes.len, self.index + len + "\r\n".len);
        return rest[0..len];
    }

    fn text(self: *ReplyReader, len: usize) []const u8 {
        const start = self.index;
        const end = @min(self.bytes.len, start + len);
        self.index = @min(self.bytes.len, end + "\r\n".len);
        return self.bytes[start..end];
    }

    /// Push the next value of the reply.
    fn value(self: *ReplyReader, depth: u32) native.Error!void {
        const state = self.native.state;
        if (depth == native.nesting_max) return self.native.fail("stack overflow", .{});
        try self.native.makeRoom(4);
        const head = self.line();
        if (head.len == 0) return self.native.fail("no reply", .{});
        const rest = head[1..];
        switch (head[0]) {
            '+' => self.pushTable("ok", rest),
            '-' => pushErrorTable(self.native, rest),
            '(' => self.pushTable("big_number", rest),
            ':' => {
                const integer = std.fmt.parseInt(i64, rest, 10) catch 0;
                lua.lua_pushnumber(state, @floatFromInt(integer));
            },
            '#' => lua.lua_pushboolean(state, @intFromBool(std.mem.eql(u8, rest, "t"))),
            ',' => {
                lua.lua_createtable(state, 0, 1);
                lua.lua_pushnumber(state, std.fmt.parseFloat(f64, rest) catch 0);
                lua.lua_setfield(state, -2, "double");
            },
            '$', '*', '=', '~', '>', '%' => |kind| {
                const len = std.fmt.parseInt(i64, rest, 10) catch -1;
                if (len < 0) return self.pushNothing();
                try self.sized(kind, @intCast(len), depth);
            },
            else => self.pushNothing(),
        }
    }

    /// There is nothing: a nil would end an array, so in RESP2 it is `false`.
    fn pushNothing(self: *ReplyReader) void {
        if (self.is_resp3) return lua.lua_pushnil(self.native.state);
        lua.lua_pushboolean(self.native.state, 0);
    }

    fn sized(self: *ReplyReader, kind: u8, len: usize, depth: u32) native.Error!void {
        const state = self.native.state;
        switch (kind) {
            '$' => self.native.pushText(self.text(len)),
            '=' => self.pushVerbatim(self.text(len)),
            '%', '~' => {
                lua.lua_createtable(state, 0, 1);
                lua.lua_createtable(state, 0, std.math.lossyCast(c_int, len));
                for (0..len) |_| try self.pair(kind == '%', depth);
                lua.lua_setfield(state, -2, if (kind == '%') "map" else "set");
            },
            else => {
                lua.lua_createtable(state, std.math.lossyCast(c_int, len), 0);
                for (0..len) |index| {
                    try self.value(depth + 1);
                    lua.lua_rawseti(state, -2, @intCast(index + 1));
                }
            },
        }
    }

    /// Put the next key into the table on top of the stack, with its value if there is one.
    fn pair(self: *ReplyReader, has_value: bool, depth: u32) native.Error!void {
        const state = self.native.state;
        try self.value(depth + 1);
        if (has_value) try self.value(depth + 1) else lua.lua_pushboolean(state, 1);
        // Lua takes no nil for a key. There is none in any reply.
        if (lua.lua_isnil(state, -2)) return lua.lua_pop(state, 2);
        lua.lua_rawset(state, -3);
    }

    fn pushTable(self: *ReplyReader, name: [:0]const u8, words: []const u8) void {
        lua.lua_createtable(self.native.state, 0, 1);
        self.native.pushText(words);
        lua.lua_setfield(self.native.state, -2, name.ptr);
    }

    /// A text with a format of three letters and a colon in front.
    fn pushVerbatim(self: *ReplyReader, words: []const u8) void {
        const state = self.native.state;
        const format_len = @min(words.len, 3);
        lua.lua_createtable(state, 0, 1);
        lua.lua_createtable(state, 0, 2);
        self.native.pushText(words[0..format_len]);
        lua.lua_setfield(state, -2, "format");
        self.native.pushText(words[@min(words.len, format_len + 1)..]);
        lua.lua_setfield(state, -2, "string");
        lua.lua_setfield(state, -2, "verbatim_string");
    }
};

fn redisMayCall(self: *Native) native.Error!c_int {
    const words = try readWords(self);
    const host = engineOf(self).host orelse return self.fail("no command can run now", .{});
    const is_allowed = host.mayCall(host.context, words) orelse
        return self.fail("Invalid command passed to redis.acl_check_cmd()", .{});
    lua.lua_pushboolean(self.state, @intFromBool(is_allowed));
    return 1;
}

fn redisDigest(self: *Native) native.Error!c_int {
    const text = native.stringAt(self.state, 1) orelse "";
    self.pushText(&digest(text));
    return 1;
}

/// The SHA1 digest of a text, in hex.
pub fn digest(text: []const u8) [40]u8 {
    var bytes: [std.crypto.hash.Sha1.digest_length]u8 = undefined;
    std.crypto.hash.Sha1.hash(text, &bytes, .{});
    return std.fmt.bytesToHex(bytes, .lower);
}

fn redisLog(self: *Native) native.Error!c_int {
    if (lua.lua_isnumber(self.state, 1) == 0) {
        return self.fail("First argument must be a number (log level).", .{});
    }
    const level = std.math.lossyCast(i64, lua.lua_tonumber(self.state, 1));
    if (level < 0 or level > 3) return self.fail("Invalid debug level.", .{});
    var message = std.ArrayList(u8).empty;
    var index: c_int = 2;
    while (index <= self.count) : (index += 1) {
        const text = native.stringAt(self.state, index) orelse continue;
        if (index > 2) try message.append(self.arena, ' ');
        try message.appendSlice(self.arena, text);
    }
    switch (level) {
        0, 1 => std.log.debug("(script) {s}", .{message.items}),
        2 => std.log.info("(script) {s}", .{message.items}),
        else => std.log.warn("(script) {s}", .{message.items}),
    }
    return 0;
}

fn redisSetResp(self: *Native) native.Error!c_int {
    const version = toInteger(lua.lua_tonumber(self.state, 1));
    if (version != 2 and version != 3) return self.fail("RESP version must be 2 or 3.", .{});
    engineOf(self).is_resp3 = version == 3;
    return 0;
}

/// engine_register(name, description or nil, function, flag, ...)
fn registerFunction(self: *Native) native.Error!c_int {
    const registry = engineOf(self).registry.?;
    const name = try self.text(1);
    if (libraries.functionNameProblem(registry.functions.items, name)) |problem| {
        return self.fail("{s}", .{problem});
    }
    var flags: Flags = .empty;
    var index: c_int = 4;
    while (index <= self.count) : (index += 1) {
        flags.insert(std.meta.stringToEnum(Flag, try self.text(index)) orelse
            return self.fail("unknown flag given", .{}));
    }
    const has_description = !lua.lua_isnil(self.state, 2);
    const arena = registry.arena;
    const new = try registry.functions.addOne(arena);
    errdefer _ = registry.functions.pop();
    new.* = .{
        .name = try arena.dupe(u8, name),
        .description = if (has_description) try arena.dupe(u8, try self.text(2)) else null,
        .flags = flags,
        .reference = undefined,
    };
    lua.lua_pushvalue(self.state, 3);
    new.reference = @fromBackingInt(@intCast(lua.luaL_ref(self.state, lua.LUA_REGISTRYINDEX)));
    return 0;
}

fn pause(self: *Native) native.Error!c_int {
    const has_to_end = if (engineOf(self).pauser) |found| found.mustEnd(found.context) else false;
    lua.lua_pushboolean(self.state, @intFromBool(has_to_end));
    return 1;
}

// Random numbers --------------------------------------------------------------------------------

/// The generator `drand48` of C. After the same seed a script gets the same numbers as in Redis.
const Random = struct {
    state: u48 = 0x1234_abcd_330e,

    fn seed(self: *Random, value: i32) void {
        self.state = @as(u48, @as(u32, @bitCast(value))) << 16 | 0x330e;
    }

    /// From 0 to less than 1.
    fn next(self: *Random) f64 {
        self.state = self.state *% 0x5deece66d +% 0xb;
        const bits: u31 = @intCast(self.state >> 17);
        const limit = std.math.maxInt(i32);
        return @as(f64, @floatFromInt(bits % limit)) / limit;
    }
};

/// random(), random(most) or random(least, most)
fn mathRandom(self: *Native) native.Error!c_int {
    const fraction = engineOf(self).random.next();
    if (self.count > 2) return self.fail("wrong number of arguments", .{});
    if (self.count == 0) {
        lua.lua_pushnumber(self.state, fraction);
        return 1;
    }
    const least = if (self.count == 2) try toInt(self, 1) else 1;
    const most = try toInt(self, self.count);
    if (least > most) return self.failArgument(self.count, "interval is empty");
    const span: f64 = @floatFromInt(@as(i64, most) - least + 1);
    lua.lua_pushnumber(self.state, @floor(fraction * span) + @as(f64, @floatFromInt(least)));
    return 1;
}

fn mathRandomSeed(self: *Native) native.Error!c_int {
    engineOf(self).random.seed(try toInt(self, 1));
    return 0;
}

/// As a conversion in C does it: what does not fit loses its higher bits.
fn toInt(self: *Native, index: c_int) native.Error!i32 {
    return @truncate(toInteger(try self.number(index)));
}
