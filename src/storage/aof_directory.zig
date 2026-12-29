//! The files of the append-only log, whose records `aof.zig` writes:
//!
//!   lock                            held by the server that uses the directory
//!   snapshot-000000000000002a.rdb   every database at some time, see `persistence.zig`
//!   wal-00000003.log, ...           the log, see `wal` of strata
//!
//! The log is made of frames. Each has a checksum and a number that only grows, its LSN. There
//! are three kinds:
//!
//!   start        `#ZOLTRAAK-AOF:3\r\n#TS:<Unix ms>\r\n`. A snapshot goes with it, the one with
//!                this LSN in its name, made at this time. The data is that snapshot and all
//!                that comes later in the log.
//!   checkpoint   strata's. It names the start that counts: its snapshot is on the disk as a
//!                whole. All that is older can go then.
//!   commands     what one turn has changed, as `aof_file.Reader` reads it
//!
//! A start without a checkpoint is what a server has left that ended before its snapshot was
//! done. It is passed over, as the log leads to the same data without it. Only a new directory has
//! nothing before it. Then no server has ever been ready with it, and the next one begins again.
//!
//! Allocation: a snapshot is in memory as a whole, and so is each record.

const std = @import("std");
const DataCopy = @import("data_copy.zig").DataCopy;
const aof_file = @import("aof_file.zig");
const persistence = @import("persistence.zig");
const strata = @import("strata");

const Allocator = std.mem.Allocator;
const File = strata.file.file.File;
const Io = std.Io;
const assert = std.debug.assert;
const wal = strata.wal;

pub const Lsn = wal.frame.Lsn;

pub const start_type: wal.frame.Type = @fromBackingInt(128);
const start_header = "#ZOLTRAAK-AOF:3\r\n";

const lock_name = "lock";
const snapshot_format = "snapshot-{x:0>16}.rdb";
pub const snapshot_name_len = "snapshot-".len + 16 + ".rdb".len;

/// More than a server ever has, as a checkpoint deletes the old ones. It costs 16 bytes for each
/// while the log is read.
const segments_max: u32 = 1 << 16;

pub const Options = struct {
    sync_policy: strata.file.file.SyncPolicy = .full_fsync,
    /// A file of the log is not longer than this, unless a single record is.
    segment_bytes_max: u64 = 64 << 20,
};

/// Where to read from.
pub const Start = struct {
    lsn: Lsn,
    /// When its snapshot was made.
    time_ms: i64,
    /// A checkpoint names it. Else its snapshot may not be whole, or not on the disk.
    has_checkpoint: bool = false,
    /// Known once the snapshot has been read.
    snapshot_len: u64 = 0,
};

pub const Place = struct { segment_index: u32, offset: u64 };

pub const Overview = struct {
    /// Null if the directory is new.
    start: ?Start = null,
    /// Some server was ready with the directory: there is a checkpoint, or a command.
    was_ready: bool = false,
    /// The log ends in the middle of a frame that was being written, which begins here.
    torn: ?Place = null,
    /// How long the part of that frame is.
    torn_len: u64 = 0,
};

/// Takes the commands of a record, which are valid only during the call.
pub const Target = struct {
    context: *anyopaque,
    run: *const fn (context: *anyopaque, commands: []const u8) anyerror!void,
};

pub const Directory = struct {
    dir: Io.Dir,
    lock: Io.File,
    options: Options,

    /// Open the directory at `path`, which is made if it is not there. Fails with
    /// `error.WouldBlock` while another server has it.
    pub fn open(io: Io, path: []const u8, options: Options) !Directory {
        const cwd = Io.Dir.cwd();
        const dir = try cwd.createDirPathOpen(io, path, .{ .open_options = .{ .iterate = true } });
        errdefer dir.close(io);
        try persistence.syncDirectoryOf(io, path);
        return take(io, dir, options);
    }

    /// `open` for a directory that is open already, with leave to list it. It belongs to the
    /// result.
    pub fn take(io: Io, dir: Io.Dir, options: Options) !Directory {
        const lock = try dir.createFile(io, lock_name, .{
            .truncate = false,
            .lock = .exclusive,
            .lock_nonblocking = true,
        });
        return .{ .dir = dir, .lock = lock, .options = options };
    }

    pub fn close(self: Directory, io: Io) void {
        self.lock.close(io);
        self.dir.close(io);
    }

    pub fn writerOptions(self: Directory) wal.writer.Options {
        return .{
            .segments_max = segments_max,
            .sync_policy = self.options.sync_policy,
            .tail_rule = .synced_frames,
            .segment_bytes_max = self.options.segment_bytes_max,
        };
    }

    fn segmentOptions(self: Directory) wal.segment.Options {
        return .{
            .segments_max = segments_max,
            .sync_policy = self.options.sync_policy,
            .tail_rule = .synced_frames,
        };
    }

    /// Read the log without changing it. If it is damaged, `place` says where.
    pub fn look(self: Directory, io: Io, gpa: Allocator, place: *?Place) !Overview {
        place.* = null;
        var reader: wal.Reader = undefined;
        try reader.open(io, gpa, self.dir, self.segmentOptions());
        defer reader.deinit(io, gpa);
        var overview: Overview = .{};
        // The last start that has come, whether its snapshot is whole or not
        var latest: ?Start = null;
        var is_first = true;
        while (true) {
            const here = placeOf(&reader);
            if (place.* == null) place.* = here;
            const next = reader.next(io) catch |err| {
                // Perhaps it has gone on to the next file meanwhile
                const torn = placeOf(&reader);
                place.* = torn;
                if (err != error.TornWrite) return err;
                overview.torn = torn;
                overview.torn_len = reader.length - torn.offset;
                break;
            };
            const frame = next orelse break;
            if (frame.frame_type == .synced) continue;
            defer is_first = false;
            if (frame.frame_type == start_type) {
                errdefer place.* = here;
                const time_ms = try startTime(frame.payload);
                latest = .{ .lsn = frame.lsn, .time_ms = time_ms };
                if (is_first) overview.start = latest;
                continue;
            }
            overview.was_ready = true;
            if (frame.frame_type == .checkpoint) {
                const lsn = wal.frame.checkpoint_redo_lsn(frame.payload);
                // While old files are deleted, the first one left may begin with a checkpoint whose
                // start is gone. The one that they are deleted for comes later
                overview.start = null;
                if (latest == null or latest.?.lsn != lsn) continue;
                overview.start = latest;
                overview.start.?.has_checkpoint = true;
            }
        }
        if (overview.start == null and overview.was_ready) return error.InvalidAof;
        // The first file of the log is there before any snapshot. To begin again would delete that
        if (reader.live_count == 0 and reader.file_count == 0 and try self.hasSnapshot(io)) {
            return error.InvalidAof;
        }
        return overview;
    }

    fn hasSnapshot(self: Directory, io: Io) !bool {
        var it = self.dir.iterate();
        while (try it.next(io)) |entry| if (snapshotLsn(entry.name) != null) return true;
        return false;
    }

    /// Hand all commands from `start_lsn` on to `target`, or none if that is null. Then cut off
    /// the part of a frame that the log may end with.
    pub fn replay(self: Directory, io: Io, gpa: Allocator, start_lsn: ?Lsn, target: Target) !void {
        var replayer: Replayer = .{
            .joiner = .init(gpa, std.math.maxInt(usize) / 4),
            .target = if (start_lsn == null) null else target,
        };
        defer replayer.joiner.deinit();
        _ = wal.Recovery.replay(io, gpa, self.dir, replayer.apply(), .{
            .from_lsn = start_lsn orelse 0,
            .segment_options = self.segmentOptions(),
        }) catch |err| return replayer.problem orelse err;
    }

    /// Write the snapshot that goes with the start at `lsn`. It is on the disk when this returns.
    /// If it fails, nothing remains.
    pub fn writeSnapshot(self: Directory, io: Io, lsn: Lsn, snapshot: *DataCopy) !void {
        var name_buf: [snapshot_name_len]u8 = undefined;
        const file = try File.open(io, self.dir, snapshotName(&name_buf, lsn), .{
            .create = true,
            .truncate = true,
            .sync_policy = self.options.sync_policy,
        });
        errdefer self.deleteSnapshot(io, lsn);
        {
            defer file.close(io);
            const part = try std.heap.page_allocator.alloc(u8, 256 * 1024);
            defer std.heap.page_allocator.free(part);
            while (true) {
                const at = snapshot.len;
                const len = try snapshot.read(part);
                if (len == 0) break;
                try file.writeAtAll(io, part[0..len], at);
            }
            try file.sync(io);
        }
        try self.syncNames(io);
    }

    /// Bring to the disk which files there are. To sync a file only brings its bytes there.
    fn syncNames(self: Directory, io: Io) !void {
        const file: Io.File = .{ .handle = self.dir.handle, .flags = .{ .nonblocking = false } };
        try file.sync(io);
    }

    /// The caller owns the bytes. They may be damaged, see `Persistence.check`.
    pub fn readSnapshot(self: Directory, io: Io, gpa: Allocator, lsn: Lsn) ![]u8 {
        var name_buf: [snapshot_name_len]u8 = undefined;
        const file = try File.open(io, self.dir, snapshotName(&name_buf, lsn), .{
            .mode = .read_only,
            .sync_policy = self.options.sync_policy,
        });
        defer file.close(io);
        const len = std.math.cast(usize, try file.length(io)) orelse return error.OutOfMemory;
        const bytes = try gpa.alloc(u8, len);
        errdefer gpa.free(bytes);
        try file.readAtAll(io, bytes, 0);
        return bytes;
    }

    /// Delete a snapshot that no checkpoint names. If that fails it does no harm, and the next
    /// call of `deleteOthers` tries again.
    pub fn deleteSnapshot(self: Directory, io: Io, lsn: Lsn) void {
        var name_buf: [snapshot_name_len]u8 = undefined;
        const name = snapshotName(&name_buf, lsn);
        self.dir.deleteFile(io, name) catch |err| switch (err) {
            error.FileNotFound => {}, // There was not even room for its name
            else => std.log.warn("could not delete {s}: {t}", .{ name, err }),
        };
    }

    /// Delete every snapshot but the one that goes with the start at `lsn`.
    pub fn deleteOthers(self: Directory, io: Io, lsn: ?Lsn) !void {
        var kept_buf: [snapshot_name_len]u8 = undefined;
        const kept = if (lsn) |known| snapshotName(&kept_buf, known) else "";
        var has_deleted = false;
        var it = self.dir.iterate();
        while (try it.next(io)) |entry| {
            if (snapshotLsn(entry.name) == null) continue;
            if (std.mem.eql(u8, entry.name, kept)) continue;
            try self.dir.deleteFile(io, entry.name);
            has_deleted = true;
        }
        if (has_deleted) try self.syncNames(io);
    }
};

fn placeOf(reader: *const wal.Reader) Place {
    const position = reader.position();
    return .{ .segment_index = position.segment_index, .offset = position.offset };
}

pub fn snapshotName(buf: *[snapshot_name_len]u8, lsn: Lsn) []const u8 {
    return std.fmt.bufPrint(buf, snapshot_format, .{lsn}) catch |err| switch (err) {
        error.NoSpaceLeft => @panic("snapshot_name_len has room for every LSN"),
    };
}

/// The LSN of the start that a snapshot goes with, or null if the file is none.
pub fn snapshotLsn(name: []const u8) ?Lsn {
    if (name.len != snapshot_name_len or !std.mem.startsWith(u8, name, "snapshot-")) return null;
    if (!std.mem.endsWith(u8, name, ".rdb")) return null;
    return std.fmt.parseInt(Lsn, name["snapshot-".len..][0..16], 16) catch null;
}

/// The payload of a start.
pub fn startText(buf: *[64]u8, time_ms: i64) []const u8 {
    const format = start_header ++ aof_file.time_prefix ++ "{d}\r\n";
    return std.fmt.bufPrint(buf, format, .{time_ms}) catch |err| switch (err) {
        error.NoSpaceLeft => @panic("buf has room for every time"),
    };
}

pub fn startTime(payload: []const u8) !i64 {
    if (!std.mem.startsWith(u8, payload, start_header)) return error.InvalidAof;
    var reader: aof_file.Reader = .{ .data = payload[start_header.len..] };
    const record = (reader.next() catch return error.InvalidAof) orelse return error.InvalidAof;
    if (reader.pos != reader.data.len) return error.InvalidAof;
    return switch (record) {
        .time_ms => |time_ms| time_ms,
        .command => error.InvalidAof,
    };
}

/// Puts records that are in parts together and keeps the error of the target, which strata would
/// not pass on.
const Replayer = struct {
    joiner: wal.Joiner,
    target: ?Target,
    problem: ?anyerror = null,

    const vtable: wal.Apply.VTable = .{ .apply = applyFrame };

    fn apply(self: *Replayer) wal.Apply {
        return .{ .ptr = self, .vtable = &vtable };
    }

    fn applyFrame(ptr: *anyopaque, _: Io, frame: wal.Frame) wal.recovery.ApplyError!void {
        const self: *Replayer = @ptrCast(@alignCast(ptr));
        self.takeFrame(frame) catch |err| {
            self.problem = err;
            return error.Failed;
        };
    }

    fn takeFrame(self: *Replayer, frame: wal.Frame) !void {
        const target = self.target orelse return;
        const record = try self.joiner.take(frame) orelse return;
        if (record.frame_type != .record) return; // A start, whose snapshot is there already
        try target.run(target.context, record.payload);
    }
};
