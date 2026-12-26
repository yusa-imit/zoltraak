//! Brings the data back when the server starts, and opens the append-only file for what follows.
//!
//! `appendonly.aof` leads to all the data by itself, so `dump.rdb` only counts while there is no
//! such file. The server does not start if it cannot read one of them: it would seem to work, with
//! data missing, and write over what might still be saved.
//!
//! Allocation: a file is read into memory as a whole.

const std = @import("std");
const aof = @import("storage/aof.zig");
const command_table = @import("commands/command.zig");
const persistence = @import("storage/persistence.zig");
const KeyMap = @import("storage/key_map.zig").KeyMap;
const RespValue = @import("protocol/parser.zig").RespValue;
const Server = @import("server.zig").Server;
const Storage = @import("storage/memory.zig").Storage;
const TxState = @import("commands/strings.zig").TxState;

const Persistence = persistence.Persistence;
const Value = @import("storage/memory.zig").Value;

/// Appended to the names of the files of an older version, which are kept.
const old_suffix = ".v1";

/// Fill the empty databases of `server` from the files in the current directory. Logs the reason
/// if it fails.
pub fn restore(server: *Server) !void {
    const io = server.io;
    const file = aof.openFile(io, aof.default_path) catch |err| {
        switch (err) {
            error.WouldBlock => std.log.err(
                "{s} is in use by another server. Start each one in its own directory.",
                .{aof.default_path},
            ),
            else => std.log.err("could not open {s}: {t}", .{ aof.default_path, err }),
        }
        return err;
    } orelse return startFile(server);
    var file_kept = false;
    defer if (!file_kept) file.close(io);

    const data = readAll(server, file) catch |err| {
        std.log.err("could not read {s}: {t}", .{ aof.default_path, err });
        return err;
    };
    defer server.allocator.free(data);
    if (data.len == 0) return startFile(server);

    var reader = aof.Reader{ .data = data };
    const base = reader.base() catch |err| return failDamaged(err, 0);
    if (base) |found| {
        try restoreFile(server, reader, found, file);
        file_kept = true;
    } else {
        const stat = try file.stat(io);
        try restoreOldFiles(server, data, stat.mtime.nanoseconds);
        try createFile(server);
    }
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
        "Cut the file there to keep what comes before.", .{ aof.default_path, offset });
    return err;
}

/// There is no append-only file yet: begin one with the data of `dump.rdb`, if there is any.
fn startFile(server: *Server) !void {
    try loadSnapshot(server);
    try createFile(server);
}

fn loadSnapshot(server: *Server) !void {
    const path = persistence.default_path;
    const count = Persistence.load(server.databases, path, server.allocator) catch |err| {
        std.log.err("could not load {s}: {t}", .{ path, err });
        return err;
    };
    if (count > 0) std.log.info("loaded {d} keys from {s}", .{ count, path });
}

fn createFile(server: *Server) !void {
    const path = aof.default_path;
    server.aof = aof.Aof.create(server.allocator, server.io, path, server.databases) catch |err| {
        std.log.err("could not write {s}: {t}", .{ path, err });
        return err;
    };
}

/// Load the snapshot that `file` starts with, run the commands after it and keep the file open.
fn restoreFile(server: *Server, reader: aof.Reader, base: aof.Base, file: std.Io.File) !void {
    const extent = aof.extent(reader);
    if (extent.reason == .damaged) return failDamaged(error.InvalidAof, extent.end);

    // Keys that have expired since are still needed: a command may have used one before
    server.turn.clock.stopped_ms = base.time_ms;
    defer server.turn.clock.go();
    const path = aof.default_path;
    const key_count = Persistence.loadFromBytes(
        server.databases,
        base.snapshot,
        server.allocator,
    ) catch |err| return failDamaged(err, 0);
    const command_count = try replay(server, .{
        .data = reader.data[0..extent.end],
        .pos = reader.pos,
    }, null);
    std.log.info("restored {d} keys and {d} commands from {s}", .{
        key_count, command_count, path,
    });

    if (extent.reason == .cut) {
        std.log.warn("{s} ended in the middle of a write: removed the last {d} bytes", .{
            path, reader.data.len - extent.end,
        });
    }
    const gpa = server.allocator;
    server.aof = aof.Aof.resumeFile(gpa, server.io, path, file, extent.end) catch |err| {
        std.log.err("could not go on with {s}: {t}", .{ path, err });
        return err;
    };
}

/// Run the commands that `reader_start` finds and return how many there were.
fn replay(server: *Server, reader_start: aof.Reader, old_keys: ?*OldKeys) !u64 {
    const gpa = server.allocator;
    const client_id = try server.client_registry.registerPrimaryLink(aof.default_path, -1, "");
    defer server.client_registry.unregisterClient(client_id);
    var tx = TxState.init(gpa);
    defer tx.deinit();
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var reader = reader_start;
    var time_ms: ?i64 = null;
    var count: u64 = 0;
    var failed_count: u64 = 0;
    while (try reader.next()) |record| {
        const word_count = switch (record) {
            .time_ms => |value| {
                time_ms = value;
                continue;
            },
            .command => |word_count| word_count,
        };
        defer _ = arena_state.reset(.retain_capacity);
        const words = try arena.alloc(RespValue, word_count);
        for (words) |*word| word.* = .{ .bulk_string = try reader.word() };
        const name = words[0].bulk_string;
        // `extent` has checked that each transaction is there as a whole
        if (std.mem.eql(u8, name, "MULTI") or std.mem.eql(u8, name, "EXEC")) continue;

        const reply = try server.applyCommand(arena, .{ .array = words }, &tx, client_id, time_ms);
        if (std.mem.startsWith(u8, reply, "-")) {
            if (failed_count == 0) std.log.warn("{s} from {s} failed: {s}", .{
                name, aof.default_path, std.mem.trimEnd(u8, reply, "\r\n"),
            });
            failed_count += 1;
        }
        if (old_keys) |keys| try keys.drop(arena, words);
        if (!std.mem.eql(u8, name, "SELECT")) count += 1;
    }
    if (failed_count > 0) std.log.warn("{d} commands from {s} failed", .{
        failed_count, aof.default_path,
    });
    return count;
}

/// Files of version 0.2.14 and before. That append-only file was not started again when a snapshot
/// was saved, so the commands of both are partly the same. It has no database numbers, no times,
/// and lacks the commands that the version did not log, whose keys only a snapshot can have.
///
/// So take each key from the newer file that has it, and the commands for database 0.
fn restoreOldFiles(server: *Server, data: []const u8, aof_time_ns: i96) !void {
    const io = server.io;
    std.log.info("{s} is from an older version: converting it", .{aof.default_path});
    try persistence.replaceFile(io, aof.default_path ++ old_suffix, data);
    const found = aof.extent(.{ .data = data });
    const reader = aof.Reader{ .data = data[0..found.end] };
    if (found.reason != .complete) std.log.warn(
        "{s} is damaged after byte {d} of {d}: only what comes before is restored",
        .{ aof.default_path, found.end, data.len },
    );

    const snapshot_time_ns = try keepOldSnapshot(server);
    const database = &server.databases[0];
    var old_keys = OldKeys{ .storage = database, .data = .init(database.allocator) };
    if (snapshot_time_ns < aof_time_ns) {
        try loadSnapshot(server);
        std.mem.swap(KeyMap.Map, &old_keys.data, &database.data.map);
    }
    const count = try replay(server, reader, &old_keys);
    std.log.info("restored {d} commands from {s}", .{ count, aof.default_path });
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
    try persistence.replaceFile(server.io, path ++ old_suffix, data);
    return (try file.stat(server.io)).mtime.nanoseconds;
}

/// The keys of an older snapshot, put aside while the commands of a newer file run from the first
/// one on. These commands have made some of the keys already, which must not be there twice.
const OldKeys = struct {
    storage: *Storage,
    data: KeyMap.Map,

    /// Drop the keys that `command`, which has just run, has made or deleted.
    fn drop(self: *OldKeys, arena: std.mem.Allocator, command: []const RespValue) !void {
        const deletes = for ([_][]const u8{ "DEL", "UNLINK", "GETDEL" }) |name| {
            if (std.ascii.eqlIgnoreCase(command[0].bulk_string, name)) break true;
        } else false;
        for (try namedKeys(arena, command)) |key| {
            if (!deletes and !self.storage.exists(key)) continue;
            var entry = self.data.fetchRemove(key) orelse continue;
            self.free(entry.key, &entry.value);
        }
        for ([_][]const u8{ "FLUSHALL", "FLUSHDB" }) |name| {
            if (!std.ascii.eqlIgnoreCase(command[0].bulk_string, name)) continue;
            var it = self.data.iterator();
            while (it.next()) |entry| self.free(entry.key_ptr.*, entry.value_ptr);
            self.data.clearRetainingCapacity();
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
            const place = try self.storage.data.getOrPut(entry.key_ptr.*);
            if (place.found_existing) {
                self.free(entry.key_ptr.*, entry.value_ptr);
            } else place.value_ptr.* = entry.value_ptr.*;
        }
        self.data.deinit();
    }
};

/// The words of `command` that are keys. Where only the command itself knows, that is every word.
pub fn namedKeys(
    arena: std.mem.Allocator,
    command: []const RespValue,
) ![]const []const u8 {
    const words = try arena.alloc([]const u8, command.len);
    for (words, command) |*word, value| word.* = value.bulk_string;
    const info = for (&command_table.ALL_COMMANDS) |*info| {
        if (std.ascii.eqlIgnoreCase(info.name, words[0])) break info;
    } else return words[1..];
    if (info.first_key == 0) return words[1..];

    var keys = std.ArrayList([]const u8).empty;
    var index: usize = @intCast(info.first_key);
    const end = if (info.last_key < 0)
        words.len -| @as(usize, @intCast(-info.last_key - 1))
    else
        @min(words.len, @max(index, @as(usize, @intCast(info.last_key))) + 1);
    while (index < end) : (index += @intCast(@max(info.step, 1))) {
        try keys.append(arena, words[index]);
    }
    return keys.items;
}
