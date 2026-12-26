//! The scripts that the server knows, and the one that runs.
//!
//! They are kept until SCRIPT FLUSH or the end of the server, as in Redis. A client that sends
//! only the digest of a script has to be ready to send the script itself.
//!
//! Allocation: with `gpa`. Lua holds the compiled scripts.

const std = @import("std");
const engine_mod = @import("engine.zig");

const Allocator = std.mem.Allocator;
const Engine = engine_mod.Engine;

pub const Digest = [40]u8;

pub const Script = struct {
    function: Engine.Function,
    digest: Digest,
    /// Whether it is no more than one line.
    is_line: bool,
    /// What its first line says, if that starts with "#!".
    flags: ?std.EnumSet(Flag),
};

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

/// What others may want to know of a script that runs, or tell it.
pub const Running = struct {
    has_written: bool = false,
    /// Whether it has to end as soon as possible.
    is_killed: bool = false,
};

pub const ScriptStore = struct {
    gpa: Allocator,
    scripts: std.AutoHashMapUnmanaged(Digest, Script) = .empty,
    /// There is none before the first script.
    engine: ?*Engine = null,
    running: ?*Running = null,

    pub fn init(gpa: Allocator) ScriptStore {
        return .{ .gpa = gpa };
    }

    pub fn deinit(self: *ScriptStore) void {
        self.scripts.deinit(self.gpa);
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
        self.scripts.clearAndFree(self.gpa);
        if (self.engine) |engine| engine.destroy();
        self.engine = null;
    }
};
