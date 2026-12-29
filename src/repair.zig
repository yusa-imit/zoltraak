//! What to do about a damaged append-only log, for somebody whose server does not start:
//!
//!     zoltraak --check-log --dir DATA     says where the damage is and what can be kept
//!     zoltraak --repair-log --dir DATA    keeps that
//!
//! The data is a snapshot and the commands after it. So what can be kept is the newest snapshot
//! that is whole, and the commands after it as far as none is missing. Those behind a gap may
//! need what was in it, and would lead to data that never was.
//!
//! A repair makes a new directory, and the damaged one only gets another name:
//!
//!   appendonlydir.new          made first. A server never uses it
//!   appendonlydir.damaged      the old one, as soon as the new one is whole and on the disk
//!
//! Then the new one gets its name. If the repair ends just before that, there is none, and a server
//! would begin with nothing. So `restore.zig` refuses that, and the next repair goes on there.
//!
//! Allocation: the data as a server has it, and one file of the log at a time.

const std = @import("std");
const aof = @import("storage/aof.zig");
const aof_directory = @import("storage/aof_directory.zig");
const aof_file = @import("storage/aof_file.zig");
const log_walk = @import("storage/log_walk.zig");
const persistence = @import("storage/persistence.zig");
const restore = @import("restore.zig");
const Server = @import("server.zig").Server;
const Utc = @import("utils/dates.zig").Utc;
const wal = @import("strata").wal;

const Allocator = std.mem.Allocator;
const Directory = aof_directory.Directory;
const Io = std.Io;
const Lsn = aof_directory.Lsn;
const Persistence = persistence.Persistence;
const Place = aof_directory.Place;
const Walk = log_walk.Walk;

pub const Task = enum { check, repair };

const path = aof.default_path;
/// Where a repair puts the new log until it is done.
pub const new_path = path ++ ".new";

/// Do the task with the log in the current directory, for a server that has no data yet. Returns
/// whether a server can start here now. Whatever there is to say goes to `out`.
pub fn run(server: *Server, task: Task, out: *Io.Writer) !bool {
    const io = server.io;
    const cwd = Io.Dir.cwd();
    try restore.refuseLogOfRedis(io);
    cwd.access(io, path, .{}) catch |err| switch (err) {
        error.FileNotFound => return finishOther(server, task, out),
        else => return err,
    };
    const directory = Directory.open(io, path, .{}) catch |err| switch (err) {
        error.WouldBlock => {
            try out.print("{s} is in use by a server. Stop that one first.\n", .{path});
            return false;
        },
        else => return err,
    };
    defer directory.close(io);
    const state = try stateOf(server, directory);
    try state.tell(out);
    if (state.isGood()) return true;

    var found = try Found.look(server, directory) orelse {
        try out.print("No snapshot in it is whole, and without one its commands do not lead to " ++
            "the data.\nA replica, or a copy of the directory, has the data. Else move {s} " ++
            "away: then the server begins with {s}, as the last SAVE has left it, or with " ++
            "nothing.\n", .{ path, persistence.default_path });
        return false;
    };
    if (task == .check) {
        try found.tell(out);
        try out.print("`zoltraak --repair-log` does that, and gives the damaged files another " ++
            "name.\n", .{});
        return false;
    }
    const key_count = try rebuild(server, directory, &found);
    var name_buffer: [64]u8 = undefined;
    const old_name = try putInPlace(io, &name_buffer);
    try found.tell(out);
    try out.print("Repaired: {s} has {d} keys now. The damaged files are in {s}.\n", .{
        path, key_count, old_name,
    });
    return true;
}

/// There is no log, but perhaps a repair has ended just before it was there.
fn finishOther(server: *Server, task: Task, out: *Io.Writer) !bool {
    const io = server.io;
    if (!isUnfinished(io)) {
        try out.print("There is no {s} here. Say with --dir where the data is.\n", .{path});
        return false;
    }
    {
        const directory = try Directory.open(io, new_path, .{});
        defer directory.close(io);
        const state = try stateOf(server, directory);
        if (state != .whole) {
            try out.print("There is no {s} here, only a {s}, which is not whole.\n", .{
                path, new_path,
            });
            return false;
        }
    }
    if (task == .check) {
        try out.print("A repair has ended before it was done. `zoltraak --repair-log` " ++
            "finishes it.\n", .{});
        return false;
    }
    try Io.Dir.cwd().renamePreserve(new_path, Io.Dir.cwd(), path, io);
    try persistence.syncDirectoryOf(io, path);
    try out.print("A repair had ended before it was done. Now {s} is there again.\n", .{path});
    return true;
}

/// Whether a repair has put the damaged log away, and not yet the new one in its place.
pub fn isUnfinished(io: Io) bool {
    const cwd = Io.Dir.cwd();
    cwd.access(io, new_path, .{}) catch return false;
    cwd.access(io, path, .{}) catch |err| return err == error.FileNotFound;
    return false;
}

/// How a server finds the log.
const State = union(enum) {
    /// A server starts with it.
    whole: aof_directory.Overview,
    /// No server has been ready with it, so the next one begins it again.
    empty,
    /// The first byte that is wrong. It is null if files are missing.
    damaged_log: ?Place,
    damaged_snapshot: Lsn,

    fn isGood(self: State) bool {
        return self == .whole or self == .empty;
    }

    fn tell(self: State, out: *Io.Writer) !void {
        switch (self) {
            .empty => try out.print("{s} is new: no server has been ready with it.\n", .{path}),
            .whole => |overview| {
                try out.print("{s} is whole.\n", .{path});
                const torn = overview.torn orelse return;
                try out.print("Its last write has not come to the disk as a whole, as after a " ++
                    "power failure. The server leaves out these {d} bytes of {s}.\n", .{
                    overview.torn_len, &restore.segmentName(torn),
                });
            },
            .damaged_log => |place| {
                const found = place orelse {
                    return out.print("{s} lacks some of its files.\n", .{path});
                };
                try out.print("{s}/{s} is damaged after byte {d}.\n", .{
                    path, &restore.segmentName(found), found.offset,
                });
            },
            .damaged_snapshot => |lsn| {
                var name: [aof_directory.snapshot_name_len]u8 = undefined;
                try out.print("{s}/{s} is damaged.\n", .{
                    path, aof_directory.snapshotName(&name, lsn),
                });
            },
        }
    }
};

fn stateOf(server: *Server, directory: Directory) !State {
    const io = server.io;
    const gpa = server.allocator;
    var place: ?Place = null;
    const overview = directory.look(io, gpa, &place) catch |err| switch (err) {
        error.ChecksumMismatch, error.Corrupted, error.InvalidAof => {
            if (place) |found| if (found.segment_index > 0) return .{ .damaged_log = found };
            return .{ .damaged_log = try firstDamage(io, gpa, directory) };
        },
        else => return err,
    };
    const start = overview.start orelse return .empty;
    if (try hasWholeSnapshot(io, gpa, directory, start.lsn)) return .{ .whole = overview };
    return if (overview.was_ready) .{ .damaged_snapshot = start.lsn } else .empty;
}

/// Where a file of the log is damaged so that not even its beginning fits, or null if none is.
fn firstDamage(io: Io, gpa: Allocator, directory: Directory) !?Place {
    var walk: Walk = try .init(io, gpa, directory.dir);
    defer walk.deinit();
    while (try walk.next()) |step| switch (step) {
        .frame => {},
        .gap => |gap| if (gap.is_damage) return gap.place,
    };
    return null;
}

fn hasWholeSnapshot(io: Io, gpa: Allocator, directory: Directory, lsn: Lsn) !bool {
    const snapshot = directory.readSnapshot(io, gpa, lsn) catch |err| switch (err) {
        error.FileNotFound => return false,
        else => return err,
    };
    defer gpa.free(snapshot);
    Persistence.check(snapshot) catch return false;
    return true;
}

/// Some commands, without those that only say how to run the others.
const Commands = struct {
    count: u64 = 0,
    /// When the last one ran.
    time_ms: ?i64 = null,

    fn ending(self: *const Commands) []const u8 {
        return if (self.count == 1) "" else "s";
    }

    fn add(self: *Commands, record: []const u8) !void {
        var reader: aof_file.Reader = .{ .data = record };
        while (try reader.next()) |item| switch (item) {
            .time_ms => |time_ms| self.time_ms = time_ms,
            .command => |word_count| {
                const name = try reader.word();
                for (1..word_count) |_| _ = try reader.word();
                const is_other = for ([_][]const u8{ "SELECT", "MULTI", "EXEC" }) |other| {
                    if (std.mem.eql(u8, name, other)) break true;
                } else false;
                if (!is_other) self.count += 1;
            },
        };
    }
};

/// What a damaged log still has.
const Found = struct {
    /// Of the newest snapshot that is whole.
    snapshot_lsn: Lsn,
    /// When that was made, or null if the log does not say so any more.
    time_ms: ?i64,
    /// The commands before this LSN can be kept.
    end_lsn: Lsn,
    kept: Commands = .{},
    /// Those that can be read, but not be kept.
    lost: Commands = .{},
    /// Whether some are gone that cannot be read.
    has_gap: bool,

    /// Null if no snapshot is whole.
    fn look(server: *Server, directory: Directory) !?Found {
        const io = server.io;
        const gpa = server.allocator;
        const snapshot_lsn = try newestSnapshot(io, gpa, directory) orelse return null;
        var self: Found = .{
            .snapshot_lsn = snapshot_lsn,
            .time_ms = null,
            // Until its start has been found, nobody knows whether something is missing there
            .end_lsn = snapshot_lsn,
            .has_gap = false,
        };
        try self.findEnd(io, gpa, directory);
        if (self.time_ms == null) self.has_gap = true;
        var records: Records = try .init(io, gpa, directory);
        defer records.deinit();
        while (try records.next()) |record| {
            if (record.first_lsn < snapshot_lsn) continue;
            const commands = if (record.first_lsn < self.end_lsn) &self.kept else &self.lost;
            try commands.add(record.payload);
        }
        return self;
    }

    fn findEnd(self: *Found, io: Io, gpa: Allocator, directory: Directory) !void {
        var walk: Walk = try .init(io, gpa, directory.dir);
        defer walk.deinit();
        while (try walk.next()) |step| switch (step) {
            .frame => |frame| {
                if (frame.lsn != self.snapshot_lsn) continue;
                if (frame.frame_type != aof_directory.start_type) return;
                self.time_ms = aof_directory.startTime(frame.payload) catch return;
                self.end_lsn = wal.frame.lsn_limit;
            },
            .gap => |gap| {
                if (self.time_ms == null or !gap.isLoss()) continue;
                self.end_lsn = gap.from;
                self.has_gap = true;
                return;
            },
        };
    }

    fn tell(self: *const Found, out: *Io.Writer) !void {
        try out.writeAll("What can be kept: the snapshot");
        if (self.time_ms) |time_ms| try out.print(" of {f}", .{Utc{ .unix_ms = time_ms }});
        try out.print(" and {d} command{s} after it", .{ self.kept.count, self.kept.ending() });
        if (self.kept.time_ms) |time_ms| try out.print(", until {f}", .{Utc{ .unix_ms = time_ms }});
        if (!self.has_gap) return out.writeAll(".\nNothing is lost.\n");
        try out.print(".\nWhat is lost: all that is missing there, and {d} command{s} after it", .{
            self.lost.count, self.lost.ending(),
        });
        if (self.lost.time_ms) |time_ms| try out.print(", until {f}", .{Utc{ .unix_ms = time_ms }});
        try out.writeAll(". A replica, or a copy of the directory, may still have them.\n");
    }
};

fn newestSnapshot(io: Io, gpa: Allocator, directory: Directory) !?Lsn {
    var newest: ?Lsn = null;
    var it = directory.dir.iterate();
    while (try it.next(io)) |entry| {
        const lsn = aof_directory.snapshotLsn(entry.name) orelse continue;
        if (newest != null and lsn < newest.?) continue;
        if (try hasWholeSnapshot(io, gpa, directory, lsn)) newest = lsn;
    }
    return newest;
}

/// The records of commands that are whole, in order, past all damage.
const Records = struct {
    walk: Walk,
    joiner: wal.Joiner,

    fn init(io: Io, gpa: Allocator, directory: Directory) !Records {
        return .{
            .walk = try .init(io, gpa, directory.dir),
            .joiner = .init(gpa, std.math.maxInt(usize) / 4),
        };
    }

    fn deinit(self: *Records) void {
        self.walk.deinit();
        self.joiner.deinit();
    }

    fn next(self: *Records) !?wal.long_record.Record {
        while (try self.walk.next()) |step| switch (step) {
            .frame => |frame| {
                const record = self.joiner.take(frame) catch |err| switch (err) {
                    error.Corrupted => continue, // The rest of one whose beginning is missing
                    else => return err,
                } orelse continue;
                if (record.frame_type == .record) return record;
            },
            // What comes later may be the end of another record
            .gap => |gap| if (gap.isLoss()) {
                self.joiner.joined = 0;
            },
        };
        return null;
    }
};

/// Bring the server to the data that has been found, and write a new log of it. Returns how many
/// keys there are.
fn rebuild(server: *Server, directory: Directory, found: *const Found) !u64 {
    const io = server.io;
    const gpa = server.allocator;
    {
        const snapshot = try directory.readSnapshot(io, gpa, found.snapshot_lsn);
        defer gpa.free(snapshot);
        // Keys that have expired since are still needed: a command may have used one before
        if (found.time_ms) |time_ms| server.turn.clock.stopped_ms = time_ms;
        defer server.turn.clock.go();
        _ = try Persistence.loadFromBytes(server.databases, snapshot);
        var replay: restore.Replay = undefined;
        try replay.init(server, null);
        defer replay.deinit();
        var records: Records = try .init(io, gpa, directory);
        defer records.deinit();
        while (try records.next()) |record| {
            if (record.first_lsn < found.snapshot_lsn) continue;
            if (record.first_lsn >= found.end_lsn) break;
            try replay.runRecord(record.payload);
        }
        replay.logFailures(path);
    }
    // An earlier repair may have ended in the middle of it
    try Io.Dir.cwd().deleteTree(io, new_path);
    const new_directory = try Directory.open(io, new_path, .{});
    const log = aof.Aof.begin(gpa, io, new_directory, server.databases) catch |err| {
        new_directory.close(io);
        return err;
    };
    log.close();
    var key_count: u64 = 0;
    for (server.databases) |*storage| key_count += storage.data.count();
    return key_count;
}

/// Give the damaged log another name and the new one its own. Returns the other name.
fn putInPlace(io: Io, buffer: []u8) ![]const u8 {
    const cwd = Io.Dir.cwd();
    for (1..100) |number| {
        var writer: Io.Writer = .fixed(buffer);
        try writer.print("{s}.damaged", .{path});
        if (number > 1) try writer.print("{d}", .{number});
        cwd.renamePreserve(path, cwd, writer.buffered(), io) catch |err| switch (err) {
            error.PathAlreadyExists => continue,
            else => return err,
        };
        try cwd.renamePreserve(new_path, cwd, path, io);
        try persistence.syncDirectoryOf(io, path);
        return writer.buffered();
    }
    return error.PathAlreadyExists;
}
