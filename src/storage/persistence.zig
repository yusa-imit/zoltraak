//! Snapshots: every database of a server and its functions as one file or one byte string.
//!
//! The append-only log begins with one, and a primary sends one to each new replica. Up to version
//! 0.3.0 `dump.rdb` was one too. Now it has the format of Redis (`redis_file.zig`), and this one is
//! Zoltraak's own. Integers are little-endian:
//!
//!   MAGIC[8] = "ZOLTRAAK", VERSION[1]
//!   for each library of functions:
//!     0xF5, CODE
//!   for each database that has keys:
//!     0xFE, INDEX (see `writeLengthEncoded`)
//!     for each key:
//!       TYPE[1], EXPIRY, KEY, payload of the type
//!   0xFF
//!   CRC32[4] of everything before it
//!
//! `value_codec.zig` says what is in an EXPIRY, a KEY and a payload, and what the versions are.
//! CODE is a blob like KEY.
//!
//! Allocation: a snapshot is built and read in memory as a whole.

const std = @import("std");
const memory = @import("memory.zig");
const redis_file = @import("redis_file.zig");
const removed_types = @import("removed_types.zig");
const strata = @import("strata");
const value_codec = @import("value_codec.zig");
const Problem = @import("../scripting/libraries.zig").Problem;
const ListWriter = @import("../utils/list_writer.zig").ListWriter;

const Allocator = std.mem.Allocator;
const Reader = value_codec.Reader;
const Storage = memory.Storage;

/// The file of `SAVE`, in the directory where the server was started.
pub const default_path = "dump.rdb";

const magic = "ZOLTRAAK";
const library_marker: u8 = 0xF5;
const database_selector: u8 = 0xFE;
const end_marker: u8 = 0xFF;

/// Replace the file at `path` with `bytes`: write `<path>.tmp`, then rename it into place, so a
/// reader sees either the old or the new content, also after a power failure. The new one is on
/// the disk when this returns.
pub fn replaceFile(io: std.Io, path: []const u8, bytes: []const u8) !void {
    var tmp_buf: [512]u8 = undefined;
    const tmp_path = try std.fmt.bufPrint(&tmp_buf, "{s}.tmp", .{path});
    {
        const file = try createLike(io, path, tmp_path);
        defer file.close(io);
        try file.writeStreamingAll(io, bytes);
        try bringToDisk(io, file);
    }
    const cwd = std.Io.Dir.cwd();
    try cwd.rename(tmp_path, cwd, path, io);
    try syncDirectoryOf(io, path);
}

/// Go on when the bytes of `file` survive a power failure. On macOS a plain sync leaves them in the
/// memory of the disk, so this does what strata does for the log.
pub fn bringToDisk(io: std.Io, file: std.Io.File) !void {
    const same: strata.file.file.File = .{
        .handle = file,
        .sync_policy = .full_fsync,
        .direct = false,
    };
    try same.sync(io);
}

/// Create the file at `new_path`, which will take the place of the one at `path`. What only some
/// may read stays so: files with passwords come here too.
pub fn createLike(io: std.Io, path: []const u8, new_path: []const u8) !std.Io.File {
    const cwd = std.Io.Dir.cwd();
    const old: ?std.Io.File.Stat = cwd.statFile(io, path, .{}) catch |err| switch (err) {
        // The task hears it only once
        error.Canceled => return err,
        else => null,
    };
    const old_permissions = if (old) |stat| stat.permissions else null;
    const file = try cwd.createFile(io, new_path, .{
        .permissions = old_permissions orelse .default_file,
    });
    errdefer file.close(io);
    if (old_permissions) |permissions| try file.setPermissions(io, permissions);
    return file;
}

/// Bring the names in the directory of a file to the disk. To sync the file itself does not: after
/// a power failure a new file could be gone, or an old one back that it had replaced.
pub fn syncDirectoryOf(io: std.Io, path: []const u8) !void {
    const cwd = std.Io.Dir.cwd();
    const directory_path = std.fs.path.dirname(path) orelse ".";
    const directory = cwd.openFile(io, directory_path, .{}) catch |err| switch (err) {
        // One may allow new files and not that anyone reads it
        error.AccessDenied, error.PermissionDenied => return,
        else => return err,
    };
    defer directory.close(io);
    try directory.sync(io);
}

pub const Persistence = struct {
    /// Of what comes before it, at the end.
    pub const checksum_len = 4;

    /// Write all of `databases` to the file at `path`, which is replaced as a whole. A Redis can
    /// read it.
    pub fn save(databases: []Storage, path: []const u8, allocator: Allocator) !void {
        const saved = try redis_file.save(databases, allocator);
        defer allocator.free(saved.bytes);
        try replaceFile(databases[0].io, path, saved.bytes);
        for (databases) |*storage| storage.updateLastSaveTime();
        saved.counts.log();
    }

    /// Load the file at `path` into `databases` and return the number of keys. It is from `save`,
    /// from a Redis or from an older version. Returns 0 if there is no such file.
    pub fn load(databases: []Storage, path: []const u8, allocator: Allocator) !usize {
        const cwd = std.Io.Dir.cwd();
        const io = databases[0].io;
        const data = cwd.readFileAlloc(io, path, allocator, .unlimited) catch |err| switch (err) {
            error.FileNotFound => return 0,
            else => return err,
        };
        defer allocator.free(data);
        if (redis_file.isOne(data)) return redis_file.load(databases, data);
        return loadFromBytes(databases, data);
    }

    /// Build a snapshot of `databases`. The caller owns the bytes.
    pub fn saveToBytes(databases: []Storage, allocator: Allocator) ![]u8 {
        const bytes = try collect(databases, allocator);
        seal(bytes);
        return bytes;
    }

    /// `saveToBytes` without the checksum, for whoever has the turn. The rest needs no turn.
    pub fn collect(databases: []Storage, allocator: Allocator) ![]u8 {
        lockAll(databases);
        defer unlockAll(databases);
        var list = std.ArrayList(u8).empty;
        errdefer list.deinit(allocator);
        var whole: Whole = .init(allocator);
        defer whole.deinit();
        try write(databases, &list, allocator, whole.scratch.allocator(), &whole);
        try list.appendNTimes(allocator, 0, checksum_len);
        return list.toOwnedSlice(allocator);
    }

    /// Append everything but the checksum to `list`, which has its memory from `gpa`. After each
    /// part `parts.partIsDone(list)` may empty the list, and all that is in the memory of
    /// `scratch`. All databases have to be locked. This is not to use any other allocator, or a
    /// lock: see `data_copy.zig`.
    pub fn write(
        databases: []Storage,
        list: *std.ArrayList(u8),
        gpa: Allocator,
        scratch: Allocator,
        parts: anytype,
    ) !void {
        const w = ListWriter.init(list, gpa);
        try w.writeAll(magic);
        try w.writeByte(value_codec.version_current);
        for (databases[0].server.scripts.libraries.libraries.values()) |library| {
            try w.writeByte(library_marker);
            try value_codec.writeBlob(w, library.code);
        }
        // What has expired comes along, because a command of a primary may still find it. Whoever
        // reads it says what time counts
        const now = 0;
        for (databases, 0..) |*storage, index| {
            var selected = false;
            var it = storage.data.iterator();
            while (it.next()) |entry| {
                const value = entry.value_ptr;
                if (value.isExpired(now)) continue;
                if (!selected) {
                    try w.writeByte(database_selector);
                    try writeLengthEncoded(w, @intCast(index));
                    selected = true;
                }
                try w.writeByte(@backingInt(value_codec.TypeByte.of(value)));
                try value_codec.writeExpiry(w, value.getExpiration());
                try value_codec.writeBlob(w, entry.key_ptr.*);
                try value_codec.write(w, value, now, scratch);
                try parts.partIsDone(list);
            }
        }
        try w.writeByte(end_marker);
    }

    pub fn lockAll(databases: []Storage) void {
        for (databases) |*storage| storage.mutex.lockUncancelable(storage.io);
    }

    pub fn unlockAll(databases: []Storage) void {
        for (databases) |*storage| storage.mutex.unlock(storage.io);
    }

    /// Put the checksum into what `collect` has returned.
    pub fn seal(bytes: []u8) void {
        const payload = bytes[0 .. bytes.len - checksum_len];
        const checksum = std.hash.Crc32.hash(payload);
        std.mem.writeInt(u32, bytes[payload.len..][0..checksum_len], checksum, .little);
    }

    /// Whether `data` is a snapshot that has not changed since it was made, in a version that this
    /// server can read.
    pub fn check(data: []const u8) !void {
        if (data.len < magic.len + 1 + checksum_len) return error.InvalidRdbFile;
        const payload = data[0 .. data.len - checksum_len];
        const checksum = std.mem.readInt(u32, data[payload.len..][0..checksum_len], .little);
        if (checksum != std.hash.Crc32.hash(payload)) return error.RdbChecksumMismatch;
        if (!std.mem.startsWith(u8, payload, magic)) return error.InvalidRdbFile;
        const version = payload[magic.len];
        if (version == 0 or version > value_codec.version_current) {
            return error.UnsupportedRdbVersion;
        }
    }

    /// Load a snapshot into `databases` and return the number of keys. Keys that have expired are
    /// left out. The value of a key that is there already is replaced. Of functions, only those in
    /// the snapshot are there afterwards.
    pub fn loadFromBytes(databases: []Storage, data: []const u8) !usize {
        try check(data);
        const payload = data[0 .. data.len - 4];
        const version = payload[magic.len];
        var reader = Reader{ .data = payload, .pos = magic.len + 1, .version = version };

        return readDatabases(databases, &reader) catch |err| switch (err) {
            error.InvalidData => error.InvalidRdbFile,
            else => err,
        };
    }

    /// What `loadFromBytes` does to the functions if there are none in the snapshot.
    pub fn clearLibraries(databases: []Storage) !void {
        var arena_state = std.heap.ArenaAllocator.init(databases[0].allocator);
        defer arena_state.deinit();
        try loadLibraries(arena_state.allocator(), &databases[0], &.{});
    }

    fn readDatabases(databases: []Storage, reader: *Reader) !usize {
        const now = databases[0].expiryMs();
        var arena_state = std.heap.ArenaAllocator.init(databases[0].allocator);
        defer arena_state.deinit();
        const arena = arena_state.allocator();
        var codes: std.ArrayList([]const u8) = .empty;
        var keys_loaded: usize = 0;
        var removed: removed_types.Found = .{};
        var storage = &databases[0];
        while (true) {
            const byte = try reader.int(u8);
            if (byte == end_marker) break;
            if (byte == library_marker) {
                try codes.append(arena, try reader.blob());
                continue;
            }
            if (byte == database_selector) {
                const index = try readLengthEncoded(reader);
                if (index >= databases.len) return error.InvalidDatabaseIndex;
                storage = &databases[index];
                continue;
            }
            if (removed_types.nameOf(byte)) |type_name| {
                _ = try reader.expiry();
                removed.add(storage.index, type_name, try reader.blob());
                _ = try reader.blob();
                continue;
            }
            const type_byte = std.enums.fromInt(value_codec.TypeByte, byte) orelse
                return error.InvalidRdbFile;
            const expires_at = try reader.expiry();
            const key = try reader.blob();
            storage.destroyKey(key);
            var value = try value_codec.read(reader, type_byte, storage.allocator, .{
                .expires_at = expires_at,
                .integers_max = storage.setIntegersMax(),
            }) orelse continue;
            if (expires_at != null and expires_at.? <= now) {
                value.deinit(storage.allocator);
                continue;
            }
            errdefer value.deinit(storage.allocator);
            try storage.put(key, value);
            keys_loaded += 1;
        }
        try removed.refuse();
        try loadLibraries(arena, storage, codes.items);
        return keys_loaded;
    }
};

/// What `write` gets to have all of it in the list.
pub const Whole = struct {
    scratch: std.heap.ArenaAllocator,

    pub fn init(gpa: Allocator) Whole {
        return .{ .scratch = .init(gpa) };
    }

    pub fn deinit(self: *Whole) void {
        self.scratch.deinit();
    }

    pub fn partIsDone(self: *Whole, _: *std.ArrayList(u8)) !void {
        _ = self.scratch.reset(.{ .retain_with_limit = 64 * 1024 });
    }
};

/// Replace the functions of a server.
pub fn loadLibraries(arena: Allocator, storage: *Storage, codes: []const []const u8) !void {
    const scripts = &storage.server.scripts;
    if (codes.len == 0 and scripts.engine == null) return;
    const engine = try scripts.getEngine();
    var problem: Problem = .{ .arena = arena };
    scripts.libraries.loadAll(engine, codes, false, true, &problem) catch |err| {
        if (err == error.OutOfMemory) return err;
        std.log.warn("could not load a library of functions: {s}", .{problem.text});
        return error.InvalidRdbFile;
    };
}

/// Write a length the way Redis does, in 6, 14 or 32 bits.
fn writeLengthEncoded(w: ListWriter, value: u32) !void {
    if (value < 1 << 6) {
        try w.writeByte(@intCast(value));
    } else if (value < 1 << 14) {
        try w.writeInt(u16, @intCast(0x4000 | value), .big);
    } else {
        try w.writeByte(0x80);
        try w.writeInt(u32, value, .little);
    }
}

fn readLengthEncoded(reader: *Reader) !u32 {
    const first = try reader.int(u8);
    return switch (first >> 6) {
        0 => first,
        1 => @as(u32, first & 0x3F) << 8 | try reader.int(u8),
        2 => try reader.int(u32),
        else => error.InvalidRdbFile,
    };
}
