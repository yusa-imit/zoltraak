//! The scripts and libraries that the server knows, and what runs of them.
//!
//! Scripts are kept until SCRIPT FLUSH or the end of the server, as in Redis. A client that sends
//! only the digest of a script has to be ready to send the script itself. Libraries are data, see
//! `libraries.zig`.
//!
//! Allocation: with `gpa`. Lua holds the compiled scripts.

const std = @import("std");
const engine_mod = @import("engine.zig");
const LibraryStore = @import("libraries.zig").LibraryStore;

const Allocator = std.mem.Allocator;
const Engine = engine_mod.Engine;

pub const Digest = [40]u8;

pub const Script = struct {
    function: Engine.Function,
    digest: Digest,
    /// Whether it is no more than one line.
    is_line: bool,
    /// What its first line says, if that starts with "#!".
    flags: ?engine_mod.Flags,
};

/// What others may want to know of a script that runs, or tell it.
pub const Running = struct {
    /// If it is a function: its name, the command that has called it, and when it began.
    called: ?struct { name: []const u8, words: []const []const u8, start_ms: i64 },
    has_written: bool = false,
    /// Whether it has to end as soon as possible.
    is_killed: bool = false,
};

pub const ScriptStore = struct {
    gpa: Allocator,
    scripts: std.AutoHashMapUnmanaged(Digest, Script) = .empty,
    libraries: LibraryStore,
    /// There is none before the first script.
    engine: ?*Engine = null,
    running: ?*Running = null,

    pub fn init(gpa: Allocator) ScriptStore {
        return .{ .gpa = gpa, .libraries = .{ .gpa = gpa } };
    }

    pub fn deinit(self: *ScriptStore) void {
        self.scripts.deinit(self.gpa);
        self.libraries.deinit(self.engine);
        if (self.engine) |engine| engine.destroy();
        self.* = undefined;
    }

    pub fn getEngine(self: *ScriptStore) !*Engine {
        if (self.engine) |engine| return engine;
        const engine = try Engine.create(self.gpa);
        self.engine = engine;
        return engine;
    }

    /// The script with that digest, whose letters may be in upper case.
    pub fn find(self: *const ScriptStore, digest: []const u8) ?Script {
        if (digest.len != @sizeOf(Digest)) return null;
        var lower: Digest = undefined;
        return self.scripts.get(std.ascii.lowerString(&lower, digest)[0..@sizeOf(Digest)].*);
    }

    pub fn add(self: *ScriptStore, script: Script) Allocator.Error!void {
        try self.scripts.put(self.gpa, script.digest, script);
    }

    /// Forget all scripts. None runs now.
    pub fn flush(self: *ScriptStore) void {
        std.debug.assert(self.running == null);
        var scripts = self.scripts.valueIterator();
        while (scripts.next()) |script| self.engine.?.release(script.function);
        self.scripts.clearAndFree(self.gpa);
    }
};
