//! The libraries of FUNCTION LOAD: Lua code whose first line names it, and which registers
//! functions for FCALL when it runs.
//!
//! They are data like the keys: they are in every snapshot, and the commands that change them are
//! in the log and go to the replicas.
//!
//! Allocation: a library has an arena of its own. Lua holds the functions.

const std = @import("std");
const clock = @import("../utils/clock.zig");
const engine_mod = @import("engine.zig");

const Allocator = std.mem.Allocator;
const ArenaAllocator = std.heap.ArenaAllocator;
const Engine = engine_mod.Engine;

/// How long the code of a library may run before it has registered its functions.
const load_time_max_ms = 500;

const name_problem = "Library names can only contain letters, numbers, or underscores(_) " ++
    "and must be at least one character long";

pub const Function = struct {
    name: []const u8,
    description: ?[]const u8,
    flags: engine_mod.Flags,
    reference: Engine.Function,
};

pub const Library = struct {
    arena: ArenaAllocator,
    name: []const u8,
    /// With the first line.
    code: []const u8,
    functions: []const Function,

    fn destroy(self: *Library, engine: *Engine) void {
        for (self.functions) |function| engine.release(function.reference);
        var arena = self.arena;
        arena.deinit(); // `self` is in there
    }
};

/// Says what is wrong if a library cannot be loaded.
pub const Problem = struct {
    arena: Allocator,
    text: []const u8 = "",

    pub const Error = error{ Refused, OutOfMemory };

    pub fn fail(self: *Problem, comptime format: []const u8, args: anytype) Error {
        self.text = try std.fmt.allocPrint(self.arena, format, args);
        return error.Refused;
    }
};

pub const LibraryStore = struct {
    gpa: Allocator,
    /// By their names.
    libraries: std.StringArrayHashMapUnmanaged(*Library) = .empty,
    /// The functions of all libraries.
    functions: std.StringHashMapUnmanaged(*const Function) = .empty,

    pub fn deinit(self: *LibraryStore, engine: ?*Engine) void {
        // Without an engine there was never a library
        if (engine) |found| self.clear(found);
        self.libraries.deinit(self.gpa);
        self.functions.deinit(self.gpa);
        self.* = undefined;
    }

    pub fn clear(self: *LibraryStore, engine: *Engine) void {
        for (self.libraries.values()) |library| library.destroy(engine);
        self.libraries.clearRetainingCapacity();
        self.functions.clearRetainingCapacity();
    }

    /// Returns whether there was such a library.
    pub fn remove(self: *LibraryStore, engine: *Engine, name: []const u8) bool {
        const entry = self.libraries.fetchOrderedRemove(name) orelse return false;
        for (entry.value.functions) |function| {
            std.debug.assert(self.functions.remove(function.name));
        }
        entry.value.destroy(engine);
        return true;
    }

    /// Load the library with that code and return its name. If `replaces`, it takes the place of
    /// the one that has the name. If anything is wrong, all stays as it is.
    pub fn load(
        self: *LibraryStore,
        engine: *Engine,
        io: std.Io,
        code: []const u8,
        replaces: bool,
        problem: *Problem,
    ) Problem.Error![]const u8 {
        const name = try readName(code, problem);
        if (!replaces and self.libraries.contains(name)) {
            return problem.fail("Library '{s}' already exists", .{name});
        }
        var deadline: Deadline = .{ .io = io, .end_ms = clock.awake_ms(io) + load_time_max_ms };
        const library = try create(self.gpa, engine, name, code, &deadline, problem);
        errdefer library.destroy(engine);
        try self.add(engine, &.{library}, true, problem);
        return library.name;
    }

    /// Load several libraries, all or none. If `is_alone`, no other one stays.
    pub fn loadAll(
        self: *LibraryStore,
        engine: *Engine,
        codes: []const []const u8,
        replaces: bool,
        is_alone: bool,
        problem: *Problem,
    ) Problem.Error!void {
        const libraries = try problem.arena.alloc(*Library, codes.len);
        var count: usize = 0;
        errdefer for (libraries[0..count]) |library| library.destroy(engine);
        for (codes) |code| {
            const name = try readName(code, problem);
            for (libraries[0..count]) |other| if (std.mem.eql(u8, other.name, name)) {
                return problem.fail("Library '{s}' already exists", .{name});
            };
            libraries[count] = try create(self.gpa, engine, name, code, null, problem);
            count += 1;
        }
        if (!is_alone) return self.add(engine, libraries, replaces, problem);

        var others: LibraryStore = .{ .gpa = self.gpa };
        std.mem.swap(LibraryStore, self, &others);
        errdefer {
            self.libraries.deinit(self.gpa);
            self.functions.deinit(self.gpa);
            self.* = others;
        }
        try self.add(engine, libraries, false, problem);
        others.deinit(engine);
    }

    /// Take over `added`, whose names differ from each other.
    fn add(
        self: *LibraryStore,
        engine: *Engine,
        added: []const *Library,
        replaces: bool,
        problem: *Problem,
    ) Problem.Error!void {
        var functions_count: u32 = 0;
        for (added) |library| {
            if (!replaces and self.libraries.contains(library.name)) {
                return problem.fail("Library {s} already exists", .{library.name});
            }
            functions_count += @intCast(library.functions.len);
        }
        // From here on nothing fails that has changed anything
        try self.libraries.ensureUnusedCapacity(self.gpa, added.len);
        try self.functions.ensureUnusedCapacity(self.gpa, functions_count);
        for (added, 0..) |library, index| {
            for (library.functions) |function| {
                if (self.isTaken(function.name, added, index)) {
                    return problem.fail("Function {s} already exists", .{function.name});
                }
            }
        }
        for (added) |library| _ = self.remove(engine, library.name);
        for (added) |library| {
            self.libraries.putAssumeCapacityNoClobber(library.name, library);
            for (library.functions) |*function| {
                self.functions.putAssumeCapacityNoClobber(function.name, function);
            }
        }
    }

    /// Whether a function has that name and will still be there once `added` is: one of the first
    /// `index` of those, or of a library that none of them replaces.
    fn isTaken(
        self: *const LibraryStore,
        name: []const u8,
        added: []const *Library,
        index: usize,
    ) bool {
        for (added[0..index]) |library| if (hasFunction(library, name)) return true;
        if (!self.functions.contains(name)) return false;
        for (added) |library| {
            const replaced = self.libraries.get(library.name) orelse continue;
            if (hasFunction(replaced, name)) return false;
        }
        return true;
    }
};

fn hasFunction(library: *const Library, name: []const u8) bool {
    for (library.functions) |function| if (std.mem.eql(u8, function.name, name)) return true;
    return false;
}

/// The name in the first line of a library: "#!lua name=mylib".
fn readName(code: []const u8, problem: *Problem) Problem.Error![]const u8 {
    if (!std.mem.startsWith(u8, code, "#!")) {
        return problem.fail("Missing library metadata", .{});
    }
    const line_len = std.mem.findScalar(u8, code, '\n') orelse
        return problem.fail("Invalid library metadata", .{});
    var parts = std.mem.tokenizeAny(u8, code[0..line_len], " \t\r\x0b\x0c");
    const engine_name = parts.next().?["#!".len..];

    var name: ?[]const u8 = null;
    while (parts.next()) |part| {
        if (!std.ascii.startsWithIgnoreCase(part, "name=")) {
            return problem.fail("Invalid metadata value given: {s}", .{part});
        }
        if (name != null) {
            const message = "Invalid metadata value, name argument was given multiple times";
            return problem.fail(message, .{});
        }
        name = part["name=".len..];
    }
    const found = name orelse return problem.fail("Library name was not given", .{});
    if (!isName(found)) return problem.fail(name_problem, .{});
    if (!std.ascii.eqlIgnoreCase(engine_name, "lua")) {
        return problem.fail("Engine '{s}' not found", .{engine_name});
    }
    return found;
}

fn isName(text: []const u8) bool {
    for (text) |byte| if (!std.ascii.isAlphanumeric(byte) and byte != '_') return false;
    return text.len > 0;
}

const Deadline = struct {
    io: std.Io,
    end_ms: i64,

    pub fn hasPassed(context: *anyopaque) bool {
        const self: *Deadline = @ptrCast(@alignCast(context));
        return clock.awake_ms(self.io) >= self.end_ms;
    }
};

/// Run the code of a library, which registers its functions. What is loaded from a file or comes
/// from the primary has no deadline: it was loaded before.
fn create(
    gpa: Allocator,
    engine: *Engine,
    name: []const u8,
    code: []const u8,
    deadline: ?*Deadline,
    problem: *Problem,
) Problem.Error!*Library {
    var arena = ArenaAllocator.init(gpa);
    errdefer arena.deinit();
    var registry: engine_mod.Registry = .{ .arena = arena.allocator() };
    errdefer for (registry.functions.items) |function| engine.release(function.reference);

    // The line break stays, so that the numbers of the lines are right in messages
    const line_len = std.mem.findScalar(u8, code, '\n').?;
    const pauser: ?engine_mod.Pauser = if (deadline) |found|
        .{ .context = found, .mustEnd = Deadline.hasPassed }
    else
        null;
    engine.loadLibrary(code[line_len..], &registry, pauser) catch |err| switch (err) {
        error.InvalidLibrary => return problem.fail("{s}", .{registry.problem}),
        error.OutOfMemory => return error.OutOfMemory,
    };
    if (registry.functions.items.len == 0) return problem.fail("No functions registered", .{});

    const library = try arena.allocator().create(Library);
    library.* = .{
        .arena = undefined,
        .name = try arena.allocator().dupe(u8, name),
        .code = try arena.allocator().dupe(u8, code),
        .functions = registry.functions.items,
    };
    library.arena = arena;
    return library;
}

/// Why a library cannot have a function with that name, or null if it can.
pub fn functionNameProblem(functions: []const Function, name: []const u8) ?[]const u8 {
    if (!isName(name)) return name_problem;
    for (functions) |function| {
        if (std.mem.eql(u8, function.name, name)) return "Function already exists in the library";
    }
    return null;
}
