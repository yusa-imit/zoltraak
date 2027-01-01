//! The append-only file that the log of `aof.zig` has replaced: a snapshot of every database, and
//! after it each command that changed data since. The server still reads it, once, to take over the
//! data, and never writes one.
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

const std = @import("std");
const ListWriter = @import("../utils/list_writer.zig").ListWriter;
const persistence = @import("persistence.zig");

const Allocator = std.mem.Allocator;
const assert = std.debug.assert;

/// In the directory where the server was started.
pub const default_path = "appendonly.aof";

/// What the server leaves of it after it has taken over the data.
pub const copy_path = default_path ++ ".v1";

const header = "#ZOLTRAAK-AOF:2\r\n";
pub const time_prefix = "#TS:";
const base_prefix = "#BASE:";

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

/// Open the file at `path`, or return null if there is none. Fails with `error.WouldBlock` while
/// another server has it.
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

pub fn writeTime(w: ListWriter, time_ms: i64) !void {
    const colon = time_prefix.len - 1;
    try w.writeAll(time_prefix[0..colon]);
    try w.writeNumber(time_prefix[colon], time_ms);
}

pub fn writeCommand(w: ListWriter, words: []const []const u8) !void {
    try w.writeNumber('*', words.len);
    for (words) |word| try w.writeText(word);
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
