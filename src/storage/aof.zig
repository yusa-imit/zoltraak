//! The append-only log: each command that changed data, so that everything a client got a reply
//! for is there again after a restart. `aof_directory.zig` says what the files are.
//!
//! A record has the commands of one turn, so that half of a transaction or script never counts:
//!
//!   #TS:<Unix ms>\r\n
//!   *2\r\n$6\r\nSELECT\r\n$1\r\n3\r\n
//!   *3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n
//!   ...
//!
//! Commands are RESP arrays. A `#TS` line gives the time of the commands after it and a SELECT
//! their database, both only when it changes.
//!
//! Now and then a new snapshot takes the place of the log, which would grow for ever: see
//! `Rewrite`.
//!
//! Only whoever has the turn may change anything here. `syncTo` and `writeRewrite` are for
//! everybody.
//!
//! Allocation: commands are collected in memory until `commit`. A snapshot is built there whole, in
//! pages of its own.

const std = @import("std");
const ListWriter = @import("../utils/list_writer.zig").ListWriter;
const Storage = @import("memory.zig").Storage;
const aof_directory = @import("aof_directory.zig");
const aof_file = @import("aof_file.zig");
const persistence = @import("persistence.zig");
const strata = @import("strata");

const Allocator = std.mem.Allocator;
const Directory = aof_directory.Directory;
const Lsn = aof_directory.Lsn;
const Persistence = persistence.Persistence;
const assert = std.debug.assert;
const wal = strata.wal;

/// The setting `appendfsync`: when a change is on the disk, so that it survives a power failure. If
/// only the server ends, no change is lost whatever this says.
pub const SyncMode = enum {
    /// About a second later at most.
    everysec,
    /// Before the client gets the reply.
    always,
    /// When the system thinks fit, which can take half a minute.
    no,
};

/// The settings `auto-aof-rewrite-percentage` and `auto-aof-rewrite-min-size`.
pub const RewriteLimits = struct {
    /// By how much of its snapshot the log may grow. 0 stands for no limit.
    percentage: u32 = 100,
    /// How long both together may be in any case.
    len_min: u64 = 64 << 20,

    fn areOver(self: RewriteLimits, base_len: u64, len: u64) bool {
        assert(len >= base_len);
        if (self.percentage == 0 or len <= self.len_min) return false;
        return (len - base_len) *| 100 >= base_len *| self.percentage;
    }
};

/// In the directory where the server was started.
pub const default_path = "appendonlydir";

/// A new snapshot on its way into the log. Only its begin and its end need the turn. Others change
/// data meanwhile, and what they do comes after the start in the log. If the server ends before it
/// is done, the snapshot before it still counts, with all of the log.
pub const Rewrite = struct {
    start_lsn: Lsn,
    snapshot: []u8,

    /// It is not for long. If it counted towards `maxmemory`, keys would have to go for it.
    const allocator = std.heap.page_allocator;

    pub fn deinit(self: Rewrite) void {
        allocator.free(self.snapshot);
    }
};

/// What INFO tells about the rewrites.
pub const Progress = struct {
    /// BGREWRITEAOF has asked for one that has not begun.
    is_wanted: bool = false,
    /// Since when one is under way.
    since_us: ?i64 = null,
    /// How long the last one took. Null if there was none.
    last_us: ?i64 = null,
    has_failed: bool = false,
};

pub const Aof = struct {
    gpa: Allocator,
    io: std.Io,
    directory: Directory,
    log: wal.Writer,
    segments: wal.Reclaim,
    /// The commands that `commit` will write.
    pending: std.ArrayList(u8) = .empty,
    /// Database and time of the last command. Null where a reader could not know them.
    database: ?u16 = null,
    time_ms: ?i64 = null,
    /// The log no longer leads to what is in the databases, so `commit` has to start it again.
    stale: bool = false,
    /// Something has changed since the last `commit`, whether that one worked or not.
    dirty: bool = false,
    /// The last `commit` failed. Until one succeeds the server refuses to change data.
    failing: bool = false,
    /// The last start, which has no snapshot if nothing has followed it.
    start_lsn: Lsn = 0,
    /// The start that counts, and how long its snapshot is.
    base_lsn: Lsn = 0,
    base_len: u64 = 0,
    progress: Progress = .{},
    /// Set for whoever does the rewrites when one is wanted.
    wanted: std.Io.Event = .unset,

    /// Start the log in the directory at `path` with a snapshot of `databases`. What was there
    /// before is gone afterwards.
    pub fn create(
        gpa: Allocator,
        io: std.Io,
        path: []const u8,
        databases: []Storage,
        options: aof_directory.Options,
    ) !*Aof {
        const directory = try Directory.open(io, path, options);
        errdefer directory.close(io);
        return begin(gpa, io, directory, databases);
    }

    /// `create` for a directory that is open. It belongs to the result, and stays the caller's if
    /// this fails.
    pub fn begin(gpa: Allocator, io: std.Io, directory: Directory, databases: []Storage) !*Aof {
        const nobody: aof_directory.Target = .{ .context = undefined, .run = undefined };
        try directory.replay(io, gpa, null, nobody);
        const self = try openLog(gpa, io, directory);
        errdefer self.destroy();
        // One of a server that did not get ready could be taken for the new one
        try directory.deleteOthers(io, null);
        try self.rewrite(databases);
        return self;
    }

    /// Go on with the log in `directory`, which has led to what is in `databases`, from `start_at`
    /// on. The directory belongs to the result, and stays the caller's if this fails.
    pub fn resumeLog(
        gpa: Allocator,
        io: std.Io,
        directory: Directory,
        start_at: aof_directory.Start,
        databases: []Storage,
    ) !*Aof {
        const self = try openLog(gpa, io, directory);
        errdefer self.destroy();
        if (start_at.has_checkpoint) {
            // A server may have ended before it had deleted what is older than its checkpoint
            _ = try self.segments.below(io, start_at.lsn);
            try directory.deleteOthers(io, start_at.lsn);
            self.base_lsn = start_at.lsn;
            self.base_len = start_at.snapshot_len;
        } else {
            // That server may have ended before the snapshot was on the disk
            try self.rewrite(databases);
        }
        return self;
    }

    fn openLog(gpa: Allocator, io: std.Io, directory: Directory) !*Aof {
        const self = try gpa.create(Aof);
        errdefer gpa.destroy(self);
        self.* = .{
            .gpa = gpa,
            .io = io,
            .directory = directory,
            .log = undefined,
            .segments = undefined,
        };
        try self.log.init(io, gpa, directory.dir, directory.writerOptions());
        self.segments = .init(&self.log);
        return self;
    }

    pub fn close(self: *Aof) void {
        self.log.sync(self.io) catch |err| {
            std.log.warn("could not sync the append-only log: {t}", .{err});
        };
        const directory = self.directory;
        const io = self.io;
        self.destroy();
        directory.close(io);
    }

    /// Free everything but the directory.
    fn destroy(self: *Aof) void {
        self.log.deinit(self.io, self.gpa);
        self.pending.deinit(self.gpa);
        self.gpa.destroy(self);
    }

    /// Note a command that has just changed `database`. It is in the log after `commit`.
    pub fn append(self: *Aof, database: u16, time_ms: i64, words: []const []const u8) void {
        self.dirty = true;
        if (self.stale) return;
        self.appendCommand(database, time_ms, words) catch |err| switch (err) {
            // Without this command the log is worth nothing, but a snapshot can take its place
            error.OutOfMemory => self.invalidate(),
        };
    }

    /// Note that the databases have changed in another way than by commands.
    pub fn invalidate(self: *Aof) void {
        self.stale = true;
        self.dirty = true;
    }

    fn appendCommand(
        self: *Aof,
        database: u16,
        time_ms: i64,
        words: []const []const u8,
    ) error{OutOfMemory}!void {
        assert(words.len > 0);
        const w = ListWriter.init(&self.pending, self.gpa);
        if (self.time_ms != time_ms) try w.print(aof_file.time_prefix ++ "{d}\r\n", .{time_ms});
        if (self.database != database) {
            var number_buf: [5]u8 = undefined;
            const number = std.fmt.bufPrint(&number_buf, "{d}", .{database}) catch |err| {
                switch (err) {
                    error.NoSpaceLeft => @panic("number_buf holds every u16"),
                }
            };
            try aof_file.writeCommand(w, &.{ "SELECT", number });
        }
        try aof_file.writeCommand(w, words);
        self.time_ms = time_ms;
        self.database = database;
    }

    /// Write the commands noted since the last call, as one record. If that fails they stay noted,
    /// and the next call tries again.
    pub fn commit(self: *Aof, databases: []Storage) !void {
        self.dirty = false;
        const result = if (self.stale) self.rewrite(databases) else self.writePending(databases);
        result catch |err| {
            if (!self.failing) std.log.warn("could not write to the append-only log: {t}", .{err});
            self.failing = true;
            return err;
        };
    }

    fn writePending(self: *Aof, databases: []Storage) !void {
        if (self.pending.items.len == 0) return;
        // A stopping server must not cancel this halfway
        const protection = self.io.swapCancelProtection(.blocked);
        defer _ = self.io.swapCancelProtection(protection);
        const commands: []const []const u8 = &.{self.pending.items};
        const part_bytes_max = wal.frame.part_bytes_max;
        const result =
            wal.long_record.append(&self.log, self.io, .record, commands, part_bytes_max);
        _ = result catch |err| {
            // A sync has failed, which `syncTo` has told somebody. The log takes nothing more, but
            // the databases still have what it may have lost.
            if (err == error.Failed) return self.rewrite(databases);
            return err;
        };
        self.written();
    }

    /// What `syncTo` has to bring to the disk so that everything until now is there.
    pub fn end(self: *const Aof) Lsn {
        return @atomicLoad(Lsn, &self.log.last_lsn, .acquire);
    }

    /// Whether everything up to `lsn`, from `end`, is on the disk.
    pub fn isSynced(self: *const Aof, lsn: Lsn) bool {
        return self.log.durable() >= lsn;
    }

    /// Return when everything up to `lsn`, from `end`, is on the disk. It need not be the turn of
    /// whoever calls this. Several who do so at once share one sync.
    ///
    /// After an error the log is worth nothing any more: see `invalidate`.
    pub fn syncTo(self: *Aof, lsn: Lsn) !void {
        const protection = self.io.swapCancelProtection(.blocked);
        defer _ = self.io.swapCancelProtection(protection);
        self.log.commit(self.io, lsn) catch |err| {
            // `Failed` is what everybody gets after the first one
            if (err != error.Failed) {
                std.log.warn("could not sync the append-only log: {t}", .{err});
            }
            return error.SyncFailed;
        };
    }

    /// Start the log again with a snapshot of `databases`, and delete what came before it. All
    /// others wait until it is on the disk.
    pub fn rewrite(self: *Aof, databases: []Storage) !void {
        const protection = self.io.swapCancelProtection(.blocked);
        defer _ = self.io.swapCancelProtection(protection);
        const begun = try self.startOver(databases);
        defer begun.deinit();
        try self.writeRewrite(begun);
        try self.adopt(begun);
        self.stale = false;
        self.written();
    }

    /// Begin what `rewrite` does as a whole. No command may be pending, so this is for between two
    /// turns of clients, and the log has to be in order.
    pub fn beginRewrite(self: *Aof, databases: []Storage) !Rewrite {
        assert(!self.failing and !self.stale);
        assert(self.pending.items.len == 0);
        const protection = self.io.swapCancelProtection(.blocked);
        defer _ = self.io.swapCancelProtection(protection);
        return self.startOver(databases);
    }

    /// Bring the snapshot to the disk, which takes the longest. If this fails nothing has changed.
    pub fn writeRewrite(self: *Aof, begun: Rewrite) !void {
        Persistence.seal(begun.snapshot);
        return self.directory.writeSnapshot(self.io, begun.start_lsn, begun.snapshot);
    }

    /// Let the snapshot count from now on, and delete what came before it. Returns false if another
    /// rewrite has begun since, as the log needed it at once. Then this one is of no use.
    pub fn finishRewrite(self: *Aof, begun: Rewrite) !bool {
        const protection = self.io.swapCancelProtection(.blocked);
        defer _ = self.io.swapCancelProtection(protection);
        if (self.start_lsn != begun.start_lsn) {
            self.directory.deleteSnapshot(self.io, begun.start_lsn);
            return false;
        }
        try self.adopt(begun);
        return true;
    }

    /// Whether the log has grown so long that a new snapshot should take its place.
    pub fn isOver(self: *const Aof, limits: RewriteLimits) bool {
        return limits.areOver(self.base_len, self.length());
    }

    /// How many bytes a server would have to read to start again.
    pub fn length(self: *const Aof) u64 {
        assert(self.log.next_lsn >= self.base_lsn);
        return self.base_len + (self.log.next_lsn - self.base_lsn);
    }

    /// The commands after this have to say their database and time, as if there were nothing
    /// before them.
    fn startOver(self: *Aof, databases: []Storage) !Rewrite {
        const snapshot = try Persistence.collect(databases, Rewrite.allocator);
        errdefer Rewrite.allocator.free(snapshot);
        const start_lsn = try self.appendStart(databases[0].nowMs());
        self.database = null;
        self.time_ms = null;
        return .{ .start_lsn = start_lsn, .snapshot = snapshot };
    }

    fn adopt(self: *Aof, begun: Rewrite) !void {
        const start_lsn = begun.start_lsn;
        const last_lsn = self.log.last_lsn;
        _ = self.segments.checkpoint(self.io, start_lsn) catch |err| {
            if (self.log.last_lsn == last_lsn) {
                self.directory.deleteSnapshot(self.io, start_lsn);
            } else {
                // Perhaps the next server starts there. If there are pending commands, the snapshot
                // has them, so they must not come after it.
                self.stale = true;
            }
            return err;
        };
        self.base_lsn = start_lsn;
        self.base_len = begun.snapshot.len;
        self.directory.deleteOthers(self.io, start_lsn) catch |err| {
            std.log.warn("could not delete an old snapshot: {t}", .{err});
        };
    }

    /// Begin a file of the log with a start. A full disk can fail each snapshot for a long time,
    /// and the log can only have so many files. So one with nothing but starts takes the next too.
    fn appendStart(self: *Aof, time_ms: i64) !Lsn {
        var text_buf: [64]u8 = undefined;
        const text = aof_directory.startText(&text_buf, time_ms);
        if (self.log.last_lsn != self.start_lsn or self.start_lsn == 0) {
            try self.log.start_segment(self.io);
        }
        const start_type = aof_directory.start_type;
        self.start_lsn = self.log.append(self.io, start_type, text) catch |err| lsn: {
            // A sync has failed since the last start
            if (err != error.Failed) return err;
            try self.log.start_segment(self.io);
            break :lsn try self.log.append(self.io, start_type, text);
        };
        return self.start_lsn;
    }

    fn written(self: *Aof) void {
        self.pending.clearRetainingCapacity();
        if (self.failing) std.log.info("the append-only log is up to date again", .{});
        self.failing = false;
    }
};

test "a log may grow by a part of its snapshot, and to some length in any case" {
    const limits: RewriteLimits = .{ .percentage = 50, .len_min = 1000 };
    try std.testing.expect(!limits.areOver(10, 1000));
    try std.testing.expect(limits.areOver(10, 1001));
    try std.testing.expect(limits.areOver(0, 1001));
    try std.testing.expect(!limits.areOver(2000, 2999));
    try std.testing.expect(limits.areOver(2000, 3000));
    try std.testing.expect(!limits.areOver(2000, 2000));
    const none: RewriteLimits = .{ .percentage = 0, .len_min = 0 };
    try std.testing.expect(!none.areOver(1, 1 << 40));
}
