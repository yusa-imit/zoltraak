//! The append-only file that the log of `aof.zig` has replaced: a snapshot of every database, and
//! after it each command that changed data since. The server still reads it, once, to take over the
//! data. Only tests write one.
//!
//!   #ZOLTRAAK-AOF:2\r\n
//!   #TS:<Unix ms>\r\n
//!   #BASE:<length>\r\n<snapshot, see `persistence.zig`>\r\n
//!   *3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n
//!   ...
//!
//! Commands are RESP arrays. A `#TS` line gives the time of the commands after it and a SELECT
//! their database, both only when it changes. The commands of one transaction or script stand
//! between MULTI and EXEC, so that half of them never count. The log has the same lines.
//!
//! Files of version 0.2.14 and before have no first line, no times and no databases.
//! `restore.zig` reads both kinds when the server starts.
//!
//! Allocation: commands are collected in memory until `commit`, a new file is built there whole.

const std = @import("std");
const ListWriter = @import("../utils/list_writer.zig").ListWriter;
const persistence = @import("persistence.zig");
const Persistence = persistence.Persistence;
const Storage = @import("memory.zig").Storage;

const Allocator = std.mem.Allocator;
const assert = std.debug.assert;

/// In the directory where the server was started.
pub const default_path = "appendonly.aof";

/// What the server leaves of it after it has taken over the data.
pub const copy_path = default_path ++ ".v1";

const header = "#ZOLTRAAK-AOF:2\r\n";
pub const time_prefix = "#TS:";
const base_prefix = "#BASE:";
const multi = "*1\r\n$5\r\nMULTI\r\n";
const exec = "*1\r\n$4\r\nEXEC\r\n";

pub const AofFile = struct {
    gpa: Allocator,
    io: std.Io,
    path: []const u8,
    /// Locked, so that no second server writes to it.
    file: std.Io.File,
    /// Where the next command goes. Behind it there can be the start of one that did not fit.
    file_len: u64,
    /// MULTI and then the commands that `commit` will write.
    pending: std.ArrayList(u8) = .empty,
    pending_count: u32 = 0,
    /// Database and time of the last command. Null where a reader could not know them.
    database: ?u16 = null,
    time_ms: ?i64 = null,
    /// The file no longer leads to what is in the databases, so `commit` has to replace it.
    stale: bool = false,
    /// Something has changed since the last `commit`, whether that one worked or not.
    dirty: bool = false,
    /// The last `commit` failed. Until one succeeds the server refuses to change data.
    failing: bool = false,
    /// Counts what `commit` has written. Changed only by whoever has the turn.
    written_count: std.atomic.Value(u64) = .init(0),
    /// How much of that is on the disk.
    synced_count: std.atomic.Value(u64) = .init(0),
    /// Held to sync the file, and to replace it. Whoever has it does not wait for the turn.
    sync_mutex: std.Io.Mutex = .init,
    /// The system could not bring the file to the disk. It forgets what it could not write, so the
    /// next sync would succeed without that. Only a new file helps.
    sync_failed: bool = false,

    /// Start a new file at `path` with a snapshot of `databases`. A file that is there already is
    /// replaced once the new one is on the disk. `path` must outlive the result.
    pub fn create(gpa: Allocator, io: std.Io, path: []const u8, databases: []Storage) !*AofFile {
        const self = try gpa.create(AofFile);
        errdefer gpa.destroy(self);
        self.* = .{ .gpa = gpa, .io = io, .path = path, .file = undefined, .file_len = 0 };
        self.file = try self.writeBase(databases);
        errdefer self.file.close(io);
        try persistence.syncDirectoryOf(io, path);
        return self;
    }

    /// Go on with `file`, from `openFile`, whose whole commands end at `file_len`. The caller
    /// keeps `file` if this fails.
    pub fn resumeFile(
        gpa: Allocator,
        io: std.Io,
        path: []const u8,
        file: std.Io.File,
        file_len: u64,
    ) !*AofFile {
        if (try file.length(io) != file_len) try file.setLength(io, file_len);
        const self = try gpa.create(AofFile);
        self.* = .{ .gpa = gpa, .io = io, .path = path, .file = file, .file_len = file_len };
        // The server that has written it may have ended before that was on the disk
        self.written_count.raw = 1;
        return self;
    }

    pub fn close(self: *AofFile) void {
        self.file.sync(self.io) catch |err| {
            std.log.warn("could not sync {s}: {t}", .{ self.path, err });
        };
        self.file.close(self.io);
        self.pending.deinit(self.gpa);
        self.gpa.destroy(self);
    }

    /// Note a command that has just changed `database`. It is in the file after `commit`.
    pub fn append(self: *AofFile, database: u16, time_ms: i64, words: []const []const u8) void {
        self.dirty = true;
        if (self.stale) return;
        self.appendRecord(database, time_ms, words) catch |err| switch (err) {
            // Without this command the file is worth nothing, but a snapshot can take its place
            error.OutOfMemory => self.invalidate(),
        };
    }

    /// Note that the databases have changed in another way than by commands.
    pub fn invalidate(self: *AofFile) void {
        self.stale = true;
        self.dirty = true;
    }

    fn appendRecord(
        self: *AofFile,
        database: u16,
        time_ms: i64,
        words: []const []const u8,
    ) error{OutOfMemory}!void {
        assert(words.len > 0);
        const w = ListWriter.init(&self.pending, self.gpa);
        if (self.pending_count == 0) try w.writeAll(multi);
        if (self.time_ms != time_ms) try w.print(time_prefix ++ "{d}\r\n", .{time_ms});
        if (self.database != database) {
            var number_buf: [5]u8 = undefined;
            const number = std.fmt.bufPrint(&number_buf, "{d}", .{database}) catch |err| {
                switch (err) {
                    error.NoSpaceLeft => @panic("number_buf holds every u16"),
                }
            };
            try writeCommand(w, &.{ "SELECT", number });
        }
        try writeCommand(w, words);
        self.time_ms = time_ms;
        self.database = database;
        self.pending_count += 1;
    }

    /// Write the commands noted since the last call, as one unit. If that fails they stay noted,
    /// and the next call tries again.
    pub fn commit(self: *AofFile, databases: []Storage) !void {
        self.dirty = false;
        const result = if (self.stale) self.rewrite(databases) else self.writePending();
        result catch |err| {
            if (!self.failing) std.log.warn("could not write to {s}: {t}", .{ self.path, err });
            self.failing = true;
            return err;
        };
    }

    fn writePending(self: *AofFile) !void {
        if (self.pending_count == 0) return;
        // A stopping server must not cancel this halfway
        const protection = self.io.swapCancelProtection(.blocked);
        defer _ = self.io.swapCancelProtection(protection);
        const single = self.pending_count == 1;
        const len = self.pending.items.len;
        if (!single) try self.pending.appendSlice(self.gpa, exec);
        errdefer self.pending.shrinkRetainingCapacity(len);
        const bytes = self.pending.items[if (single) multi.len else 0..];
        try self.file.writePositionalAll(self.io, bytes, self.file_len);
        self.file_len += bytes.len;
        _ = self.written_count.fetchAdd(1, .release);
        self.written();
    }

    /// Return when all that `written_count` stood for when it was `count` is on the disk. It need
    /// not be the turn of whoever calls this. Several who do so at once share one sync.
    ///
    /// After an error the file is worth nothing any more: see `invalidate`.
    pub fn syncTo(self: *AofFile, count: u64) !void {
        if (self.synced_count.load(.acquire) >= count) return;
        self.sync_mutex.lockUncancelable(self.io);
        defer self.sync_mutex.unlock(self.io);
        if (self.synced_count.load(.acquire) >= count) return;
        if (self.sync_failed) return error.SyncFailed;
        const protection = self.io.swapCancelProtection(.blocked);
        defer _ = self.io.swapCancelProtection(protection);
        const count_now = self.written_count.load(.acquire);
        self.file.sync(self.io) catch |err| {
            std.log.warn("could not sync {s}: {t}", .{ self.path, err });
            self.sync_failed = true;
            return error.SyncFailed;
        };
        self.synced_count.store(count_now, .release);
    }

    /// Replace the file with a snapshot of `databases`. Commands that run later go to the new one.
    pub fn rewrite(self: *AofFile, databases: []Storage) !void {
        const file = try self.writeBase(databases);
        self.sync_mutex.lockUncancelable(self.io);
        defer self.sync_mutex.unlock(self.io);
        self.file.close(self.io);
        self.file = file;
        self.database = null;
        self.time_ms = null;
        const count = self.written_count.load(.monotonic) + 1;
        self.written_count.store(count, .release);
        // If the old file comes back after a power failure, nothing that follows counts
        self.stale = true;
        self.sync_failed = true;
        try persistence.syncDirectoryOf(self.io, self.path);
        self.stale = false;
        self.sync_failed = false;
        self.synced_count.store(count, .release);
        self.written();
    }

    fn written(self: *AofFile) void {
        self.pending.clearRetainingCapacity();
        self.pending_count = 0;
        if (self.failing) std.log.info("{s} is up to date again", .{self.path});
        self.failing = false;
    }

    /// Write a file that holds nothing but a snapshot, put it at `path` and return it open. Until
    /// the rename the old file is as it was. The new one is on the disk under its name only after
    /// `syncDirectoryOf`.
    fn writeBase(self: *AofFile, databases: []Storage) !std.Io.File {
        const io = self.io;
        const snapshot = try Persistence.saveToBytes(databases, self.gpa);
        defer self.gpa.free(snapshot);
        var buf = std.ArrayList(u8).empty;
        defer buf.deinit(self.gpa);
        const w = ListWriter.init(&buf, self.gpa);
        try w.writeAll(header);
        try w.print(time_prefix ++ "{d}\r\n", .{databases[0].nowMs()});
        try w.print(base_prefix ++ "{d}\r\n", .{snapshot.len});
        try w.writeAll(snapshot);
        try w.writeAll("\r\n");

        const protection = io.swapCancelProtection(.blocked);
        defer _ = io.swapCancelProtection(protection);
        var tmp_buf: [512]u8 = undefined;
        const tmp_path = try std.fmt.bufPrint(&tmp_buf, "{s}.tmp", .{self.path});
        const cwd = std.Io.Dir.cwd();
        const file = try cwd.createFile(io, tmp_path, .{
            .read = true,
            .lock = .exclusive,
            .lock_nonblocking = true,
        });
        errdefer file.close(io);
        try file.writePositionalAll(io, buf.items, 0);
        try file.sync(io);
        try cwd.rename(tmp_path, cwd, self.path, io);
        self.file_len = buf.items.len;
        return file;
    }
};

pub fn exists(io: std.Io) bool {
    // If one cannot tell, opening it fails later with a better message
    std.Io.Dir.cwd().access(io, default_path, .{}) catch |err| return err != error.FileNotFound;
    return true;
}

/// Whether the copy is there and has the same bytes.
pub fn isCopied(io: std.Io, gpa: Allocator) !bool {
    const cwd = std.Io.Dir.cwd();
    const copy = cwd.readFileAlloc(io, copy_path, gpa, .unlimited) catch |err| switch (err) {
        error.FileNotFound => return false,
        else => return err,
    };
    defer gpa.free(copy);
    const data = try cwd.readFileAlloc(io, default_path, gpa, .unlimited);
    defer gpa.free(data);
    return std.mem.eql(u8, copy, data);
}

pub fn remove(io: std.Io) !void {
    try std.Io.Dir.cwd().deleteFile(io, default_path);
    try persistence.syncDirectoryOf(io, default_path);
}

/// Open the file at `path` for `AofFile.resumeFile`, or return null if there is none. Fails with
/// `error.WouldBlock` while another server has it.
pub fn openFile(io: std.Io, path: []const u8) !?std.Io.File {
    return std.Io.Dir.cwd().openFile(io, path, .{
        .mode = .read_write,
        .lock = .exclusive,
        .lock_nonblocking = true,
    }) catch |err| switch (err) {
        error.FileNotFound => null,
        else => err,
    };
}

pub fn writeCommand(w: ListWriter, words: []const []const u8) !void {
    try w.print("*{d}\r\n", .{words.len});
    for (words) |word| try w.print("${d}\r\n{s}\r\n", .{ word.len, word });
}

/// What a file starts with.
pub const Base = struct {
    /// When the snapshot was made.
    time_ms: i64,
    /// See `persistence.zig`.
    snapshot: []const u8,
};

/// Reads the bytes of a file. Slices that it returns point into them.
pub const Reader = struct {
    data: []const u8,
    pos: usize = 0,

    pub const Record = union(enum) {
        time_ms: i64,
        /// The number of words, which `word` returns one by one.
        command: usize,
    };

    pub const Error = error{
        /// The file ends in the middle of a record.
        EndOfStream,
        InvalidAof,
    };

    /// The snapshot that the file starts with and its time, or null if the file is from before
    /// there was one. Every other call comes after this one.
    pub fn base(self: *Reader) Error!?Base {
        assert(self.pos == 0);
        if (!std.mem.startsWith(u8, self.data, "#ZOLTRAAK-AOF:")) return null;
        if (!std.mem.startsWith(u8, self.data, header)) return error.InvalidAof;
        self.pos = header.len;
        const time_ms = try self.number(i64, time_prefix);
        const snapshot = try self.bytes(try self.number(u64, base_prefix));
        return .{ .time_ms = time_ms, .snapshot = snapshot };
    }

    /// The next record, or null at the end of the file.
    pub fn next(self: *Reader) Error!?Record {
        if (self.pos == self.data.len) return null;
        if (self.data[self.pos] == '#') return .{ .time_ms = try self.number(i64, time_prefix) };
        const count = try self.number(u32, "*");
        if (count == 0) return error.InvalidAof;
        // Shorter than one word per byte, so that nobody makes room for more than there can be
        if (count > self.data.len - self.pos) return error.EndOfStream;
        return .{ .command = count };
    }

    pub fn word(self: *Reader) Error![]const u8 {
        return self.bytes(try self.number(u32, "$"));
    }

    /// Read one line: `prefix` and a number.
    fn number(self: *Reader, comptime T: type, prefix: []const u8) Error!T {
        const rest = self.data[self.pos..];
        if (!std.mem.startsWith(u8, rest, prefix)) {
            return if (std.mem.startsWith(u8, prefix, rest)) error.EndOfStream else error.InvalidAof;
        }
        // No number that fits in 64 bits is longer than this
        const line = rest[prefix.len..@min(rest.len, prefix.len + 22)];
        const line_len = std.mem.find(u8, line, "\r\n") orelse {
            const digits_len = std.mem.findNone(u8, line, "-0123456789") orelse line.len;
            const cut = line.len < 22 and std.mem.startsWith(u8, "\r", line[digits_len..]);
            return if (cut) error.EndOfStream else error.InvalidAof;
        };
        const value = std.fmt.parseInt(T, line[0..line_len], 10) catch return error.InvalidAof;
        self.pos += prefix.len + line_len + 2;
        return value;
    }

    /// Read `len` bytes and the line end after them.
    fn bytes(self: *Reader, len: u64) Error![]const u8 {
        const rest = self.data[self.pos..];
        if (rest.len < 2 or rest.len - 2 < len) return error.EndOfStream;
        const end: usize = @intCast(len);
        if (!std.mem.eql(u8, rest[end..][0..2], "\r\n")) return error.InvalidAof;
        self.pos += end + 2;
        return rest[0..end];
    }
};

/// Where the whole commands of a file end, and why.
pub const Extent = struct {
    end: usize,
    /// At the end of the file, in the middle of a record or transaction that was being written,
    /// or before bytes that are no record at all.
    reason: enum { complete, cut, damaged },
};

/// Find out how much of a file is whole. `reader` stands after the base and stays there.
pub fn extent(reader: Reader) Extent {
    var r = reader;
    var end = r.pos;
    var in_transaction = false;
    while (true) {
        const name = (nextName(&r) catch |err| return .{
            .end = end,
            .reason = switch (err) {
                error.EndOfStream => .cut,
                error.InvalidAof => .damaged,
            },
        }) orelse return .{ .end = end, .reason = if (in_transaction) .cut else .complete };
        if (std.mem.eql(u8, name, "MULTI")) in_transaction = true;
        if (std.mem.eql(u8, name, "EXEC")) in_transaction = false;
        if (!in_transaction) end = r.pos;
    }
}

/// Skip one record and return the name of its command, which is empty for a time.
fn nextName(reader: *Reader) Reader.Error!?[]const u8 {
    switch (try reader.next() orelse return null) {
        .time_ms => return "",
        .command => |count| {
            const name = try reader.word();
            for (1..count) |_| _ = try reader.word();
            return name;
        },
    }
}
