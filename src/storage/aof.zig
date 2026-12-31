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
//! A server that is one of a group has no log of its own. The same records go into the log that the
//! group agrees on (`Sink`), each with its time and database, and all about files is not for it.
//!
//! Only whoever has the turn may change anything here. `syncTo`, `writeQueued` and `writeRewrite`
//! are for everybody. A turn ends with `commit`, or with `commitLater`, which leaves the write to
//! the log for after it: see `log_queue.zig`.
//!
//! Allocation: commands are collected in memory until they are in the log. A snapshot is built
//! there whole, in pages of its own.

const std = @import("std");
const DataCopy = @import("data_copy.zig").DataCopy;
const LogQueue = log_queue.LogQueue;
const ListWriter = @import("../utils/list_writer.zig").ListWriter;
const Storage = @import("memory.zig").Storage;
const aof_directory = @import("aof_directory.zig");
const aof_file = @import("aof_file.zig");
const log_queue = @import("log_queue.zig");
const strata = @import("strata");

const Allocator = std.mem.Allocator;
const Directory = aof_directory.Directory;
/// A place in the log.
pub const Lsn = aof_directory.Lsn;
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
    snapshot: DataCopy,

    pub fn deinit(self: *Rewrite) void {
        self.snapshot.deinit();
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
    /// How many there were, also those that failed, and how many of the last ones have.
    count: u64 = 0,
    failed_count: u64 = 0,
};

/// Where the records of a server go that is one of a group. See `group.zig`.
pub const Sink = struct {
    context: *anyopaque,
    /// Put a record behind all others. This does not wait. After an error the group will never have
    /// it, and what it says will be undone here.
    append: *const fn (*anyopaque, record: []const u8) error{NotRecorded}!void,
    /// A command has changed something, which will be in a record.
    note: *const fn (*anyopaque, database: u16, words: []const []const u8) void,
    /// It takes no longer record than that.
    record_len_max: u64,
    /// Something has changed and nobody can say what, so it has to be undone.
    fail: *const fn (*anyopaque) void,
};

pub const Aof = struct {
    gpa: Allocator,
    io: std.Io,
    place: Place,
    /// The commands that `commit` or `commitLater` will take.
    pending: std.ArrayList(u8) = .empty,
    /// Database and time of the last command. Null where a reader could not know them.
    database: ?u16 = null,
    time_ms: ?i64 = null,
    /// The time that the last start says.
    start_ms: ?i64 = null,
    /// The log no longer leads to what is in the databases, so `commit` has to start it again.
    stale: bool = false,
    /// Something has changed since the last `commit`, whether that one worked or not.
    dirty: bool = false,
    /// Grows whenever something changes, so that one can tell whether a command has done it.
    change_count: u64 = 0,
    /// The last `commit` failed. Until one succeeds the server refuses to change data.
    failing: bool = false,
    progress: Progress = .{},
    /// Set for whoever does the rewrites when one is wanted.
    wanted: std.Io.Event = .unset,

    const Place = union(enum) { files: Files, group: Sink };

    /// What only a server of its own has.
    const Files = struct {
        directory: Directory,
        /// Whoever appends to `log` has the lock of `queue`.
        log: wal.Writer,
        queue: LogQueue = .{},
        segments: wal.Reclaim,
        /// The last start, which has no snapshot if nothing has followed it.
        start_lsn: Lsn = 0,
        /// The start that counts, and how long its snapshot is.
        base_lsn: Lsn = 0,
        base_len: u64 = 0,
    };

    /// For a server that is one of a group.
    pub fn forGroup(gpa: Allocator, io: std.Io, sink: Sink) !*Aof {
        const self = try gpa.create(Aof);
        self.* = .{ .gpa = gpa, .io = io, .place = .{ .group = sink } };
        return self;
    }

    pub fn isInGroup(self: *const Aof) bool {
        return self.place == .group;
    }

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
            const files = &self.place.files;
            _ = try files.segments.below(io, start_at.lsn);
            try directory.deleteOthers(io, start_at.lsn);
            files.base_lsn = start_at.lsn;
            files.base_len = start_at.snapshot_len;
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
            .place = .{ .files = .{
                .directory = directory,
                .log = undefined,
                .segments = undefined,
            } },
        };
        const files = &self.place.files;
        try files.log.init(io, gpa, directory.dir, directory.writerOptions());
        files.segments = .init(&files.log);
        return self;
    }

    pub fn close(self: *Aof) void {
        if (self.isInGroup()) return self.destroy();
        const files = &self.place.files;
        files.log.sync(self.io) catch |err| {
            std.log.warn("could not sync the append-only log: {t}", .{err});
        };
        const directory = files.directory;
        const io = self.io;
        self.destroy();
        directory.close(io);
    }

    /// Free everything but the directory.
    fn destroy(self: *Aof) void {
        switch (self.place) {
            .files => |*files| {
                files.log.deinit(self.io, self.gpa);
                files.queue.deinit(self.gpa);
            },
            .group => {},
        }
        self.pending.deinit(self.gpa);
        self.gpa.destroy(self);
    }

    /// Note a command that has just changed `database`. It is in the log after `commit`.
    pub fn append(self: *Aof, database: u16, time_ms: i64, words: []const []const u8) void {
        self.noteChange();
        if (self.place == .group) self.place.group.note(self.place.group.context, database, words);
        if (self.stale) return;
        self.appendCommand(database, time_ms, words) catch |err| switch (err) {
            // Without this command the log is worth nothing, but a snapshot can take its place
            error.OutOfMemory => self.invalidate(),
        };
    }

    /// Note that the databases have changed in another way than by commands.
    pub fn invalidate(self: *Aof) void {
        self.stale = true;
        self.noteChange();
    }

    fn noteChange(self: *Aof) void {
        self.dirty = true;
        self.change_count += 1;
    }

    /// Note what time it is, as something has changed only because of that. For a group.
    pub fn appendTime(self: *Aof, time_ms: i64) void {
        assert(self.isInGroup());
        self.noteChange();
        if (self.stale) return;
        const w = ListWriter.init(&self.pending, self.gpa);
        w.print(aof_file.time_prefix ++ "{d}\r\n", .{time_ms}) catch return self.invalidate();
        self.time_ms = time_ms;
    }

    /// Whether what a command changes still fits into one record, with all that has been noted
    /// since the last `commit` and `queued_len` bytes that are to come before it. That is known
    /// before it runs, as nearly every command is recorded with the words that it has.
    pub fn hasRoomFor(self: *const Aof, queued_len: u64, words: []const []const u8) bool {
        const len_max = switch (self.place) {
            .files => return true,
            .group => |*sink| sink.record_len_max,
        };
        // With the time and the database
        return self.pending.items.len + queued_len + roomFor(words) + 1024 <= len_max;
    }

    /// The most that a command takes up in a record.
    pub fn roomFor(words: []const []const u8) u64 {
        var len: u64 = 0;
        for (words) |word| len += word.len + 16;
        return len;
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

    /// Write the commands noted since the last call, as one record, with all that is in the queue.
    /// If that fails they stay noted, and the next call tries again.
    pub fn commit(self: *Aof, databases: []Storage) !void {
        self.dirty = false;
        if (self.isInGroup()) return self.commitToGroup();
        const queue = &self.place.files.queue;
        queue.log.lockUncancelable(self.io);
        defer queue.log.unlock(self.io);
        const result = if (self.stale) self.startAgain(databases) else self.writePending(databases);
        result catch |err| {
            if (!self.failing) std.log.warn("could not write to the append-only log: {t}", .{err});
            self.failing = true;
            queue.needs_turn = true;
            return err;
        };
    }

    /// Leave the commands noted since the last call to `writeQueued`, which has to follow for the
    /// number that this returns. Until then what the databases have may be lost with this process,
    /// also if the commands of this turn have changed nothing. Returns null if that is not so.
    ///
    /// If only `commit` can bring the log in order this does nothing.
    pub fn commitLater(self: *Aof) error{NeedsTurn}!?u64 {
        assert(!self.isInGroup());
        const files = &self.place.files;
        if (self.stale or self.failing) return error.NeedsTurn;
        if (self.pending.items.len > 0) {
            files.queue.put(self.gpa, self.io, &self.pending) catch return error.NeedsTurn;
        }
        self.dirty = false;
        return if (files.queue.isEmpty()) null else files.queue.queued_count;
    }

    /// Whether there is anything in the queue that is not in the log.
    pub fn hasQueued(self: *const Aof) bool {
        return !self.isInGroup() and !self.place.files.queue.isEmpty();
    }

    /// Whether everything up to `number`, from `commitLater`, is in the log.
    pub fn isWritten(self: *const Aof, number: u64) bool {
        return self.place.files.queue.isWritten(number);
    }

    /// Return when everything up to `number`, from `commitLater`, is in the log. Whoever calls this
    /// must not have the turn. Several who do so at once share one write. After an error `commit`
    /// has to try again.
    pub fn writeQueued(self: *Aof, number: u64) error{NeedsTurn}!void {
        const files = &self.place.files;
        if (!files.queue.lockFor(self.io, number)) return;
        defer files.queue.log.unlock(self.io);
        if (files.queue.needs_turn) return error.NeedsTurn;
        const count = files.queue.take(self.io);
        assert(count >= number);
        self.appendRecord(&.{files.queue.taken.items}) catch {
            files.queue.needs_turn = true;
            return error.NeedsTurn;
        };
        files.queue.tookPlace(self.gpa, count);
    }

    fn commitToGroup(self: *Aof) error{NotRecorded}!void {
        const sink = &self.place.group;
        defer {
            // Whoever gets the next record may have none before it
            self.pending.clearRetainingCapacity();
            self.database = null;
            self.time_ms = null;
            self.stale = false;
        }
        if (self.stale) {
            sink.fail(sink.context);
            return error.NotRecorded;
        }
        if (self.pending.items.len == 0) return;
        return sink.append(sink.context, self.pending.items);
    }

    fn writePending(self: *Aof, databases: []Storage) !void {
        try self.writeAll(databases);
        self.written();
    }

    /// Write all that is noted and all that is in the queue.
    fn writeAll(self: *Aof, databases: []Storage) !void {
        const queue = &self.place.files.queue;
        const commands = [_][]const u8{
            queue.taken.items, queue.waiting.items, self.pending.items,
        };
        self.appendRecord(&commands) catch |err| {
            // A sync has failed, which `syncTo` has told somebody. The log takes nothing more, but
            // the databases still have what it may have lost.
            if (err == error.Failed) return self.startAgain(databases);
            return err;
        };
    }

    /// Append a record with all of `commands`, or none if there are none.
    fn appendRecord(self: *Aof, commands: []const []const u8) !void {
        for (commands) |part| {
            if (part.len > 0) break;
        } else return;
        // A stopping server must not cancel this halfway
        const protection = self.io.swapCancelProtection(.blocked);
        defer _ = self.io.swapCancelProtection(protection);
        const log = &self.place.files.log;
        const part_bytes_max = wal.frame.part_bytes_max;
        _ = try wal.long_record.append(log, self.io, .record, commands, part_bytes_max);
    }

    /// What `syncTo` has to bring to the disk so that everything until now is there.
    pub fn end(self: *const Aof) Lsn {
        return @atomicLoad(Lsn, &self.place.files.log.last_lsn, .acquire);
    }

    /// Whether everything up to `lsn`, from `end`, is on the disk.
    pub fn isSynced(self: *const Aof, lsn: Lsn) bool {
        return self.place.files.log.durable() >= lsn;
    }

    /// Return when everything up to `lsn`, from `end`, is on the disk. It need not be the turn of
    /// whoever calls this. Several who do so at once share one sync.
    ///
    /// After an error the log is worth nothing any more: see `invalidate`.
    pub fn syncTo(self: *Aof, lsn: Lsn) !void {
        const protection = self.io.swapCancelProtection(.blocked);
        defer _ = self.io.swapCancelProtection(protection);
        self.place.files.log.commit(self.io, lsn) catch |err| {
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
        const queue = &self.place.files.queue;
        queue.log.lockUncancelable(self.io);
        defer queue.log.unlock(self.io);
        errdefer queue.needs_turn = true;
        return self.startAgain(databases);
    }

    /// `rewrite` for whoever has the lock of the queue.
    fn startAgain(self: *Aof, databases: []Storage) !void {
        const protection = self.io.swapCancelProtection(.blocked);
        defer _ = self.io.swapCancelProtection(protection);
        var begun = try self.startOver(databases);
        defer begun.deinit();
        try self.writeRewrite(&begun);
        try self.adopt(&begun);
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
        const queue = &self.place.files.queue;
        queue.log.lockUncancelable(self.io);
        defer queue.log.unlock(self.io);
        errdefer queue.needs_turn = true;
        // The snapshot has what is in the queue, so that must not come after the start
        if (!queue.isEmpty()) {
            try self.writeAll(databases);
            self.written();
        }
        return self.startOver(databases);
    }

    /// Bring the snapshot to the disk, which takes the longest. If this fails nothing has changed.
    pub fn writeRewrite(self: *Aof, begun: *Rewrite) !void {
        return self.place.files.directory.writeSnapshot(self.io, begun.start_lsn, &begun.snapshot);
    }

    /// Let the snapshot count from now on, and delete what came before it. Returns false if another
    /// rewrite has begun since, as the log needed it at once. Then this one is of no use.
    pub fn finishRewrite(self: *Aof, begun: *const Rewrite) !bool {
        const protection = self.io.swapCancelProtection(.blocked);
        defer _ = self.io.swapCancelProtection(protection);
        const files = &self.place.files;
        files.queue.log.lockUncancelable(self.io);
        defer files.queue.log.unlock(self.io);
        if (files.start_lsn != begun.start_lsn) {
            files.directory.deleteSnapshot(self.io, begun.start_lsn);
            return false;
        }
        try self.adopt(begun);
        return true;
    }

    /// Whether the log has grown so long that a new snapshot should take its place.
    pub fn isOver(self: *const Aof, limits: RewriteLimits) bool {
        return limits.areOver(self.place.files.base_len, self.length());
    }

    /// How many bytes a server would have to read to start again.
    pub fn length(self: *const Aof) u64 {
        const files = &self.place.files;
        const next_lsn = @atomicLoad(Lsn, &files.log.next_lsn, .monotonic);
        assert(next_lsn >= files.base_lsn);
        return files.base_len + (next_lsn - files.base_lsn);
    }

    /// How long the snapshot is that the log starts with.
    pub fn baseLen(self: *const Aof) u64 {
        return self.place.files.base_len;
    }

    /// The commands after this have to say their database and time, as if there were nothing
    /// before them.
    fn startOver(self: *Aof, databases: []Storage) !Rewrite {
        var snapshot: DataCopy = try .take(databases, .snapshot);
        errdefer snapshot.deinit();
        // What has expired since the last command is still in the snapshot. A replica may get a
        // command for it yet, because its primary had it for longer
        const now_ms = databases[0].expiryMs();
        const time_ms = @min(now_ms, self.time_ms orelse self.start_ms orelse now_ms);
        const start_lsn = try self.appendStart(time_ms);
        self.start_ms = time_ms;
        self.database = null;
        self.time_ms = null;
        return .{ .start_lsn = start_lsn, .snapshot = snapshot };
    }

    fn adopt(self: *Aof, begun: *const Rewrite) !void {
        const files = &self.place.files;
        const start_lsn = begun.start_lsn;
        const last_lsn = files.log.last_lsn;
        _ = files.segments.checkpoint(self.io, start_lsn) catch |err| {
            if (files.log.last_lsn == last_lsn) {
                files.directory.deleteSnapshot(self.io, start_lsn);
            } else {
                // Perhaps the next server starts there. If there are pending commands, the snapshot
                // has them, so they must not come after it.
                self.stale = true;
            }
            return err;
        };
        files.base_lsn = start_lsn;
        files.base_len = begun.snapshot.len;
        files.directory.deleteOthers(self.io, start_lsn) catch |err| {
            std.log.warn("could not delete an old snapshot: {t}", .{err});
        };
    }

    /// Begin a file of the log with a start. A full disk can fail each snapshot for a long time,
    /// and the log can only have so many files. So one with nothing but starts takes the next too.
    fn appendStart(self: *Aof, time_ms: i64) !Lsn {
        const files = &self.place.files;
        var text_buf: [64]u8 = undefined;
        const text = aof_directory.startText(&text_buf, time_ms);
        if (files.log.last_lsn != files.start_lsn or files.start_lsn == 0) {
            try files.log.start_segment(self.io);
        }
        const start_type = aof_directory.start_type;
        files.start_lsn = files.log.append(self.io, start_type, text) catch |err| lsn: {
            // A sync has failed since the last start
            if (err != error.Failed) return err;
            try files.log.start_segment(self.io);
            break :lsn try files.log.append(self.io, start_type, text);
        };
        return files.start_lsn;
    }

    /// The log has everything.
    fn written(self: *Aof) void {
        log_queue.clear(self.gpa, &self.pending);
        self.place.files.queue.finish(self.gpa);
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
