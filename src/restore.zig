//! Brings the data back when the server starts, and opens the append-only log for what follows.
//!
//! The log leads to all the data by itself, so other files only count while there is none: the
//! `appendonly.aof` of an older version, or else `dump.rdb`, which may come from a Redis. The
//! server does not start if it cannot read one of them: it would seem to work, with data missing,
//! and write over what might still be saved.
//!
//! The users come from a file of their own, which ACL SAVE writes.
//!
//! Allocation: a snapshot or an older file is read into memory as a whole, the log is not.

const std = @import("std");
const acl = @import("commands/acl.zig");
const aof = @import("storage/aof.zig");
const aof_directory = @import("storage/aof_directory.zig");
const aof_file = @import("storage/aof_file.zig");
const command_keys = @import("commands/command_keys.zig");
const persistence = @import("storage/persistence.zig");
const Map = @import("storage/key_map.zig").Map;
const redis_file = @import("storage/redis_file.zig");
const removed_types = @import("storage/removed_types.zig");
const repair = @import("repair.zig");
const RespValue = @import("protocol/parser.zig").RespValue;
const Server = @import("server.zig").Server;
const Storage = @import("storage/memory.zig").Storage;
const TxState = @import("commands/strings.zig").TxState;
const wal = @import("strata").wal;

const Aof = aof.Aof;
const Directory = aof_directory.Directory;
const Persistence = persistence.Persistence;
const Value = @import("storage/memory.zig").Value;

/// Take the users from the file that the server was started with, if there is one. Logs the reason
/// if it fails: a server without its users would let in everybody.
pub fn restoreUsers(server: *Server) !void {
    const path = server.config.acl_path orelse return;
    var arena_state = std.heap.ArenaAllocator.init(server.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    try server.state.config.setAtStart("aclfile", path);
    var problems: std.Io.Writer.Allocating = .init(arena);
    const storage = &server.databases[0];
    const registry = &server.client_registry;
    const writer = &problems.writer;
    const is_loaded = acl.loadFile(arena, storage, registry, null, path, writer) catch |err| {
        std.log.err("could not read the users from {s}: {t}", .{ path, err });
        return err;
    };
    if (is_loaded) return;
    std.log.err("{s}", .{problems.written()});
    return error.InvalidUsers;
}

/// Fill the empty databases of `server` from the files in the current directory. Logs the reason
/// if it fails.
pub fn restore(server: *Server) !void {
    const path = aof.default_path;
    try refuseLogOfRedis(server.io);
    if (repair.isUnfinished(server.io)) {
        std.log.err("There is no {s}, as a repair has ended before it was done. Finish it with " ++
            "--repair-log.", .{path});
        return error.RepairUnfinished;
    }
    const directory = Directory.open(server.io, path, .{}) catch |err| {
        switch (err) {
            error.WouldBlock => std.log.err(
                "{s} is in use by another server. Start each one in its own directory.",
                .{path},
            ),
            else => std.log.err("could not open {s}: {t}", .{ path, err }),
        }
        return err;
    };
    const is_new = fillFrom(server, directory) catch |err| {
        directory.close(server.io);
        return err;
    };
    if (!is_new) return checkOldFile(server);
    // From now on the log has the data. The copy of the old file is only for the user.
    if (aof_file.exists(server.io)) try aof_file.remove(server.io);
}

/// A Redis has its log in a directory of the same name, with a list of its files.
pub fn refuseLogOfRedis(io: std.Io) !void {
    const path = aof.default_path;
    const directory = std.Io.Dir.cwd().openDir(io, path, .{ .iterate = true }) catch return;
    defer directory.close(io);
    var is_of_redis = false;
    var it = directory.iterate();
    while (try it.next(io)) |entry| {
        // Version 0.3.0 has begun its own log beside that of the Redis
        if (std.mem.startsWith(u8, entry.name, "snapshot-")) return;
        if (std.mem.endsWith(u8, entry.name, ".manifest")) is_of_redis = true;
    }
    if (is_of_redis) return failForRedis(path);
}

fn failForRedis(path: []const u8) anyerror {
    std.log.err("{s} is the log of a Redis, which cannot be read. Let that Redis SAVE, and " ++
        "start here in a directory that has nothing but its {s}.", .{
        path, persistence.default_path,
    });
    return error.LogOfRedis;
}

/// Open the log in `directory`, which belongs to `server` after that, and stays the caller's if it
/// fails. Returns whether the log is new, with the data of older files.
fn fillFrom(server: *Server, directory: Directory) !bool {
    const io = server.io;
    const path = aof.default_path;
    var problem: std.Io.Writer.Allocating = .init(server.allocator);
    defer problem.deinit();
    const is_restored = restoreLog(server, io, directory, &problem.writer) catch |err| {
        std.log.err("{s}{s}: {t}", .{ path, problem.written(), err });
        return err;
    };
    if (is_restored) return false;
    try restoreFiles(server);
    server.aof = Aof.begin(server.allocator, io, directory, server.databases) catch |err| {
        std.log.err("could not write {s}: {t}", .{ path, err });
        return err;
    };
    return true;
}

/// Load the snapshot of the log, run the commands after it and keep the log open. Returns false
/// if no server has ever been ready with this directory, which then stays the caller's, as it does
/// after an error. Then `problem` has the rest of a sentence that begins with the name of the
/// directory. `io` is for the log only.
pub fn restoreLog(
    server: *Server,
    io: std.Io,
    directory: Directory,
    problem: *std.Io.Writer,
) !bool {
    const gpa = server.allocator;
    var place: ?aof_directory.Place = null;
    const overview = directory.look(io, gpa, &place) catch |err| {
        try tellDamage(place, problem);
        return err;
    };
    var start = overview.start orelse return false;
    const snapshot = directory.readSnapshot(io, gpa, start.lsn) catch |err| {
        if (!overview.was_ready) return false;
        try problem.writeAll(" has a snapshot that cannot be read" ++ advice);
        return err;
    };
    defer gpa.free(snapshot);
    start.snapshot_len = snapshot.len;
    if (!overview.was_ready) Persistence.check(snapshot) catch return false;

    // Keys that have expired since are still needed: a command may have used one before
    server.turn.clock.stopped_ms = start.time_ms;
    defer server.turn.clock.go();
    const key_count = Persistence.loadFromBytes(server.databases, snapshot) catch |err| {
        // Of what is not damaged the user has been told, and has nothing to repair
        if (err != error.RemovedType) try problem.writeAll(" has a damaged snapshot" ++ advice);
        return err;
    };
    var replay: Replay = undefined;
    try replay.init(server, null);
    defer replay.deinit();
    try directory.replay(io, gpa, start.lsn, replay.target());
    replay.logFailures(aof.default_path);
    std.log.info("restored {d} keys and {d} commands from {s}", .{
        key_count, replay.count, aof.default_path,
    });
    if (overview.torn) |torn| std.log.warn(
        "the log in {s} ended in the middle of a write: removed the last {d} bytes of {s}",
        .{ aof.default_path, overview.torn_len, &segmentName(torn) },
    );
    server.aof = Aof.resumeLog(gpa, io, directory, start, server.databases) catch |err| {
        try problem.writeAll(" cannot be written to");
        return err;
    };
    return true;
}

pub fn segmentName(place: aof_directory.Place) [wal.segment.name_size]u8 {
    var name: [wal.segment.name_size]u8 = undefined;
    wal.segment.format_name(place.segment_index, &name);
    return name;
}

/// How each message about a damaged log goes on.
const advice = ", so the server does not start. In the same directory, `zoltraak --check-log` " ++
    "says what can be kept, and `zoltraak --repair-log` keeps it";

fn tellDamage(place: ?aof_directory.Place, problem: *std.Io.Writer) !void {
    if (place) |found| if (found.segment_index > 0) {
        try problem.print("/{s} is damaged after byte {d}", .{
            &segmentName(found), found.offset,
        });
        return problem.writeAll(advice);
    };
    try problem.writeAll(" is damaged" ++ advice);
}

/// The log has the data, so there should be no file of an older version. If a server has stopped
/// just before it deleted the one that it had taken over, do it now. Any other file may be newer
/// than the log, and only the user can tell which one counts.
fn checkOldFile(server: *Server) !void {
    if (!aof_file.exists(server.io)) return;
    if (try aof_file.isCopied(server.io, server.allocator)) return aof_file.remove(server.io);
    std.log.err("{s} and {s} both have data, so the server does not start. " ++
        "Move the one away that has not the newest.", .{
        aof_file.default_path, aof.default_path,
    });
    return error.TwoLogs;
}

/// There is no log yet. Take the data from the files that an older version has left, if there are
/// any.
fn restoreFiles(server: *Server) !void {
    const io = server.io;
    const path = aof_file.default_path;
    const file = aof_file.openFile(io, path) catch |err| {
        switch (err) {
            error.WouldBlock => std.log.err(
                "{s} is in use by another server. Start each one in its own directory.",
                .{path},
            ),
            else => std.log.err("could not open {s}: {t}", .{ path, err }),
        }
        return err;
    } orelse return loadSnapshot(server);
    defer file.close(io);

    const data = readAll(server, file) catch |err| {
        std.log.err("could not read {s}: {t}", .{ path, err });
        return err;
    };
    defer server.allocator.free(data);
    if (data.len == 0) return loadSnapshot(server);
    // No version of Zoltraak has written a file that begins so
    const select = "*2\r\n$6\r\nSELECT\r\n";
    if (redis_file.isOne(data) or std.mem.startsWith(u8, data, select)) return failForRedis(path);

    var reader = aof_file.Reader{ .data = data };
    const base = reader.base() catch |err| return failDamaged(err, 0);
    if (base) |found| return restoreFile(server, reader, found);
    const stat = try file.stat(io);
    try restoreOldFiles(server, data, stat.mtime.nanoseconds);
}

fn readAll(server: *Server, file: std.Io.File) ![]u8 {
    const len = std.math.cast(usize, try file.length(server.io)) orelse return error.OutOfMemory;
    const data = try server.allocator.alloc(u8, len);
    errdefer server.allocator.free(data);
    if (try file.readPositionalAll(server.io, data, 0) != len) return error.EndOfStream;
    return data;
}

fn failDamaged(err: anyerror, offset: usize) anyerror {
    std.log.err("{s} is damaged after byte {d}, so the server does not start. " ++
        "Cut the file there to keep what comes before.", .{ aof_file.default_path, offset });
    return err;
}

fn loadSnapshot(server: *Server) !void {
    const path = persistence.default_path;
    const count = Persistence.load(server.databases, path, server.allocator) catch |err| {
        std.log.err("could not load {s}: {t}", .{ path, err });
        return err;
    };
    if (count > 0) std.log.info("loaded {d} keys from {s}", .{ count, path });
    keepFileOfRedis(server.io) catch |err| {
        std.log.err("could not give {s} a second name: {t}", .{ path, err });
        return err;
    };
}

/// The next SAVE will replace a file that a Redis has made. Let it stay there under another name.
fn keepFileOfRedis(io: std.Io) !void {
    const path = persistence.default_path;
    const cwd = std.Io.Dir.cwd();
    const file = cwd.openFile(io, path, .{}) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
    defer file.close(io);
    var start: [64]u8 = undefined;
    const start_len = try file.readPositionalAll(io, &start, 0);
    if (!redis_file.isOne(start[0..start_len]) or redis_file.isOwn(start[0..start_len])) return;

    const stat = try file.stat(io);
    for (1..100) |number| {
        var buffer: [64]u8 = undefined;
        var writer: std.Io.Writer = .fixed(&buffer);
        try writer.print("{s}.redis", .{path});
        if (number > 1) try writer.print("{d}", .{number});
        const name = writer.buffered();
        cwd.hardLink(path, cwd, name, io, .{}) catch |err| switch (err) {
            error.PathAlreadyExists => {
                // The server has ended before its own log was there
                const found = cwd.statFile(io, name, .{}) catch continue;
                if (found.inode == stat.inode) return;
                continue;
            },
            // Not every file system has such names
            else => try cwd.copyFile(path, cwd, name, io, .{}),
        };
        return std.log.info("{s} is from a Redis: it stays there as {s}", .{ path, name });
    }
}

/// Load the snapshot that the file starts with and run the commands after it.
fn restoreFile(server: *Server, reader: aof_file.Reader, base: aof_file.Base) !void {
    const path = aof_file.default_path;
    const extent = aof_file.extent(reader);
    if (extent.reason == .damaged) return failDamaged(error.InvalidAof, extent.end);
    std.log.info("{s} is from an older version: converting it", .{path});
    try persistence.replaceFile(server.io, aof_file.copy_path, reader.data);

    server.turn.clock.stopped_ms = base.time_ms;
    defer server.turn.clock.go();
    const key_count = Persistence.loadFromBytes(server.databases, base.snapshot) catch |err|
        return failDamaged(err, 0);
    var replay: Replay = undefined;
    try replay.init(server, null);
    defer replay.deinit();
    try replay.run(.{ .data = reader.data[0..extent.end], .pos = reader.pos });
    replay.logFailures(path);
    std.log.info("restored {d} keys and {d} commands from {s}", .{
        key_count, replay.count, path,
    });
    if (extent.reason == .cut) std.log.warn(
        "{s} ended in the middle of a write: left out the last {d} bytes",
        .{ path, reader.data.len - extent.end },
    );
}

/// Runs commands that have already run once.
pub const Replay = struct {
    server: *Server,
    client_id: u64,
    tx: TxState,
    /// For one command at a time.
    arena_state: std.heap.ArenaAllocator,
    /// The time of the next command, if it is known.
    time_ms: ?i64 = null,
    /// See `restoreOldFiles`.
    old_keys: ?*OldKeys,
    count: u64 = 0,
    failed_count: u64 = 0,

    pub fn init(self: *Replay, server: *Server, old_keys: ?*OldKeys) !void {
        const gpa = server.allocator;
        const name = aof.default_path;
        self.* = .{
            .server = server,
            .client_id = try server.client_registry.registerPrimaryLink(name, -1, ""),
            .tx = .init(gpa),
            .arena_state = .init(gpa),
            .old_keys = old_keys,
        };
    }

    pub fn deinit(self: *Replay) void {
        self.server.client_registry.unregisterClient(self.client_id);
        self.tx.deinit();
        self.arena_state.deinit();
    }

    fn target(self: *Replay) aof_directory.Target {
        return .{ .context = self, .run = runOne };
    }

    fn runOne(context: *anyopaque, commands: []const u8) anyerror!void {
        const self: *Replay = @ptrCast(@alignCast(context));
        return self.runRecord(commands);
    }

    pub fn runRecord(self: *Replay, commands: []const u8) !void {
        return self.run(.{ .data = commands });
    }

    fn run(self: *Replay, reader_start: aof_file.Reader) !void {
        const arena = self.arena_state.allocator();
        var reader = reader_start;
        while (try reader.next()) |record| {
            const word_count = switch (record) {
                .time_ms => |value| {
                    self.time_ms = value;
                    continue;
                },
                .command => |word_count| word_count,
            };
            defer _ = self.arena_state.reset(.retain_capacity);
            const words = try arena.alloc(RespValue, word_count);
            for (words) |*word| word.* = .{ .bulk_string = try reader.word() };
            const name = words[0].bulk_string;
            // `extent` has checked that each transaction is there as a whole
            if (std.mem.eql(u8, name, "MULTI") or std.mem.eql(u8, name, "EXEC")) continue;
            try self.runCommand(arena, words);
        }
    }

    fn runCommand(self: *Replay, arena: std.mem.Allocator, words: []RespValue) !void {
        const name = words[0].bulk_string;
        if (self.old_keys != null and std.ascii.eqlIgnoreCase(name, "FLUSHALL")) {
            // It left the other databases alone then
            words[0].bulk_string = "FLUSHDB";
        }
        const key = if (words.len > 1) words[1].bulk_string else "";
        if (removed_types.hasCommand(name)) return removed_types.refuseCommand(name, key);
        const command: RespValue = .{ .array = words };
        const server = self.server;
        const time: Server.RunTime = if (self.time_ms) |time_ms| .{ .ms = time_ms } else .now;
        // A group has the turn already
        const reply = if (server.repl.group != null)
            try server.applyInTurn(arena, command, &self.tx, self.client_id, time)
        else
            try server.applyCommand(arena, command, &self.tx, self.client_id, time);
        if (std.mem.startsWith(u8, reply, "-" ++ removed_types.refusal)) {
            return removed_types.refuseCommand(name, key);
        }
        if (std.mem.startsWith(u8, reply, "-")) {
            if (self.failed_count == 0) std.log.warn("a restored {s} failed: {s}", .{
                name, std.mem.trimEnd(u8, reply, "\r\n"),
            });
            self.failed_count += 1;
        }
        if (self.old_keys) |keys| try keys.drop(arena, words);
        if (!std.mem.eql(u8, name, "SELECT")) self.count += 1;
    }

    pub fn logFailures(self: *const Replay, path: []const u8) void {
        if (self.failed_count == 0) return;
        std.log.warn("{d} commands from {s} failed", .{ self.failed_count, path });
    }
};

/// Files of version 0.2.14 and before. That append-only file was not started again when a snapshot
/// was saved, so the commands of both are partly the same. It has no database numbers, no times,
/// and lacks the commands that the version did not log, whose keys only a snapshot can have.
///
/// So take each key from the newer file that has it, and the commands for database 0.
fn restoreOldFiles(server: *Server, data: []const u8, aof_time_ns: i96) !void {
    const io = server.io;
    const path = aof_file.default_path;
    std.log.info("{s} is from an older version: converting it", .{path});
    try persistence.replaceFile(io, aof_file.copy_path, data);
    const found = aof_file.extent(.{ .data = data });
    if (found.reason != .complete) std.log.warn(
        "{s} is damaged after byte {d} of {d}: only what comes before is restored",
        .{ path, found.end, data.len },
    );

    const snapshot_time_ns = try keepOldSnapshot(server);
    const database = &server.databases[0];
    var old_keys = OldKeys{ .storage = database, .data = .init(database.allocator) };
    if (snapshot_time_ns < aof_time_ns) {
        try loadSnapshot(server);
        std.mem.swap(Map, &old_keys.data, &database.data.map);
    }
    var replay: Replay = undefined;
    try replay.init(server, &old_keys);
    defer replay.deinit();
    try replay.run(.{ .data = data[0..found.end] });
    replay.logFailures(path);
    std.log.info("restored {d} commands from {s}", .{ replay.count, path });
    try old_keys.giveBack();
    if (snapshot_time_ns >= aof_time_ns) try loadSnapshot(server);
}

/// Copy the snapshot of an older version, as the next SAVE will replace it. Returns when it was
/// saved, or 0 if there is none.
fn keepOldSnapshot(server: *Server) !i96 {
    const path = persistence.default_path;
    const cwd = std.Io.Dir.cwd();
    const file = cwd.openFile(server.io, path, .{}) catch |err| switch (err) {
        error.FileNotFound => return 0,
        else => return err,
    };
    defer file.close(server.io);
    const data = try readAll(server, file);
    defer server.allocator.free(data);
    try persistence.replaceFile(server.io, path ++ ".v1", data);
    return (try file.stat(server.io)).mtime.nanoseconds;
}

/// The keys of an older snapshot, put aside while the commands of a newer file run from the first
/// one on. These commands have made some of the keys already, which must not be there twice.
const OldKeys = struct {
    storage: *Storage,
    data: Map,

    /// Drop the keys that `command`, which has just run, has made or deleted.
    fn drop(self: *OldKeys, arena: std.mem.Allocator, command: []const RespValue) !void {
        const deletes = for ([_][]const u8{ "DEL", "UNLINK", "GETDEL" }) |name| {
            if (std.ascii.eqlIgnoreCase(command[0].bulk_string, name)) break true;
        } else false;
        for (try namedKeys(arena, command)) |key| {
            if (!deletes and !self.storage.data.contains(key)) continue;
            var entry = self.data.fetchRemove(key) orelse continue;
            self.free(entry.key, &entry.value);
        }
        for ([_][]const u8{ "FLUSHALL", "FLUSHDB" }) |name| {
            if (!std.ascii.eqlIgnoreCase(command[0].bulk_string, name)) continue;
            var it = self.data.iterator();
            while (it.next()) |entry| self.free(entry.key_ptr.*, entry.value_ptr);
            const gpa = self.data.gpa;
            self.data.deinit();
            self.data = .init(gpa);
        }
    }

    fn free(self: *OldKeys, key: []const u8, value: *Value) void {
        self.storage.allocator.free(key);
        value.deinit(self.storage.allocator);
    }

    /// Put the keys that are left back into the database.
    fn giveBack(self: *OldKeys) !void {
        var it = self.data.iterator();
        while (it.next()) |entry| {
            if (self.storage.data.contains(entry.key_ptr.*)) {
                self.free(entry.key_ptr.*, entry.value_ptr);
            } else try self.storage.data.put(entry.key_ptr.*, entry.value_ptr.*);
        }
        self.data.deinit();
    }
};

fn namedKeys(arena: std.mem.Allocator, command: []const RespValue) ![]const []const u8 {
    const words = try arena.alloc([]const u8, command.len);
    for (words, command) |*word, value| word.* = value.bulk_string;
    const places = try command_keys.find(arena, words);
    const keys = try arena.alloc([]const u8, places.len);
    for (keys, places) |*key, place| key.* = words[place.index];
    return keys;
}
