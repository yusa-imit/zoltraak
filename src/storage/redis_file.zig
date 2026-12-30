//! Every database of a server and its functions as a file of Redis (RDB). `SAVE`, `BGSAVE` and
//! `SHUTDOWN SAVE` write `dump.rdb` so, and a server without data of its own begins with it,
//! whoever has made it. Integers are little-endian unless `redis_values.zig` says otherwise, and so
//! does it of a length and a text:
//!
//!   "REDIS", VERSION[4] in digits
//!   for each library of functions:
//!     0xF5, CODE
//!   for each database that has keys:
//!     0xFE, INDEX
//!     for each key:
//!       0xFC, Unix milliseconds in 8 bytes, if it expires
//!       TYPE[1], KEY, what the type has
//!   0xFF
//!   CRC64[8] of everything before it
//!
//! Between them there may be fields, 0xFA, NAME, TEXT, which mean nothing to a Redis that does not
//! know the name. "zoltraak-ver" is there first and says who has made the file. "zoltraak-key" has
//! a key that Redis cannot hold as it is, in Zoltraak's own format (`value_codec.zig`): VERSION[1],
//! TYPE[1], EXPIRY, KEY, payload. Zoltraak loses nothing, and Redis loads all the others.
//!
//! What it reads may come from anyone.
//!
//! Allocation: a file is built and read in memory as a whole.

const std = @import("std");
const memory = @import("memory.zig");
const persistence = @import("persistence.zig");
const redis_values = @import("redis_values.zig");
const value_codec = @import("value_codec.zig");
const version = @import("../version.zig");
const ListWriter = @import("../utils/list_writer.zig").ListWriter;
const Persistence = persistence.Persistence;

const Allocator = std.mem.Allocator;
/// Of what comes before it, at the end.
pub const Checksum = std.hash.crc.@"CRC-64/REDIS";
const Storage = memory.Storage;
const Value = memory.Value;

const magic = "REDIS";
const start_len = magic.len + 4;
const name_of_maker = "zoltraak-ver";
const name_of_key = "zoltraak-key";
/// Comes right after the version.
const start_of_own = [_]u8{ @backingInt(Mark.field), name_of_maker.len } ++ name_of_maker;

/// The first byte of whatever is not a key that lasts.
const Mark = enum(u8) {
    /// Of a slot in a cluster: which one it is, and how many keys it has.
    slot = 0xF4,
    library = 0xF5,
    /// What a module has apart from its keys.
    module = 0xF7,
    /// How long ago somebody has used the next key.
    idle = 0xF8,
    frequency = 0xF9,
    field = 0xFA,
    /// How many keys the database has.
    sizes = 0xFB,
    expires_at_ms = 0xFC,
    expires_at_s = 0xFD,
    database = 0xFE,
    end = 0xFF,
    _,
};

/// Whether it is meant to be such a file.
pub fn isOne(data: []const u8) bool {
    return std.mem.startsWith(u8, data, magic);
}

/// Whether Zoltraak has made such a file.
pub fn isOwn(data: []const u8) bool {
    return data.len > start_len and std.mem.startsWith(u8, data[start_len..], start_of_own);
}

// ---- writing -----------------------------------------------------------------------------------

pub const Counts = struct {
    keys: usize = 0,
    /// Those of `keys` that Redis leaves out.
    own_keys: usize = 0,

    pub fn log(self: Counts) void {
        if (self.own_keys > 0) std.log.info("{f}", .{self});
    }

    pub fn format(self: Counts, writer: *std.Io.Writer) std.Io.Writer.Error!void {
        try writer.print("Redis would leave out {d} of the {d} keys in the file: it has no such " ++
            "values", .{ self.own_keys, self.keys });
    }
};

pub const Saved = struct { bytes: []u8, counts: Counts };

/// The caller owns the bytes.
pub fn save(databases: []Storage, gpa: Allocator) !Saved {
    Persistence.lockAll(databases);
    defer Persistence.unlockAll(databases);
    var list: std.ArrayList(u8) = .empty;
    errdefer list.deinit(gpa);
    var whole: persistence.Whole = .init(gpa);
    defer whole.deinit();
    const counts = try write(databases, &list, gpa, whole.scratch.allocator(), &whole);
    const checksum = Checksum.hash(list.items);
    try ListWriter.init(&list, gpa).writeInt(u64, checksum, .little);
    return .{ .bytes = try list.toOwnedSlice(gpa), .counts = counts };
}

/// Append everything but the checksum to `list`. See `Persistence.write`.
pub fn write(
    databases: []Storage,
    list: *std.ArrayList(u8),
    gpa: Allocator,
    scratch: Allocator,
    parts: anytype,
) !Counts {
    const w: ListWriter = .init(list, gpa);
    const now_ms = databases[0].nowMs();
    try w.print("{s}{d:0>4}", .{ magic, neededVersion(databases, now_ms) });
    try writeField(w, name_of_maker, version.own);
    for (databases[0].server.scripts.libraries.libraries.values()) |library| {
        try w.writeByte(@backingInt(Mark.library));
        try redis_values.writeString(w, library.code);
    }
    var counts: Counts = .{};
    for (databases, 0..) |*storage, index| {
        var is_selected = false;
        var it = storage.data.iterator();
        while (it.next()) |entry| {
            const value = entry.value_ptr;
            if (value.isExpired(now_ms)) continue;
            if (!is_selected) {
                try w.writeByte(@backingInt(Mark.database));
                try redis_values.writeLen(w, index);
                is_selected = true;
            }
            counts.keys += 1;
            if (redis_values.isWhole(value)) {
                try writeKey(w, entry.key_ptr.*, value, now_ms, scratch);
            } else {
                counts.own_keys += 1;
                try writeOwnKey(w, entry.key_ptr.*, value, now_ms, scratch);
            }
            try parts.partIsDone(list);
        }
    }
    try w.writeByte(@backingInt(Mark.end));
    return counts;
}

/// The lowest version that knows the types of all values, so that an older Redis can read the file.
fn neededVersion(databases: []Storage, now_ms: i64) u8 {
    var needed: u8 = 10;
    for (databases) |*storage| {
        var it = storage.data.iterator();
        while (it.next()) |entry| {
            const value_type = redis_values.Type.of(entry.value_ptr, now_ms) orelse continue;
            needed = @max(needed, value_type.version());
        }
    }
    return needed;
}

fn writeField(w: ListWriter, name: []const u8, text: []const u8) !void {
    try w.writeByte(@backingInt(Mark.field));
    try redis_values.writeString(w, name);
    try redis_values.writeString(w, text);
}

fn writeKey(
    w: ListWriter,
    key: []const u8,
    value: *const Value,
    now_ms: i64,
    scratch: Allocator,
) !void {
    if (value.getExpiration()) |expires_at| {
        try w.writeByte(@backingInt(Mark.expires_at_ms));
        try w.writeInt(i64, expires_at, .little);
    }
    try w.writeByte(@backingInt(redis_values.Type.of(value, now_ms).?));
    try redis_values.writeString(w, key);
    try redis_values.write(w, value, now_ms, scratch);
}

fn writeOwnKey(
    w: ListWriter,
    key: []const u8,
    value: *const Value,
    now_ms: i64,
    scratch: Allocator,
) !void {
    var bytes: std.ArrayList(u8) = .empty;
    defer bytes.deinit(scratch);
    const inner: ListWriter = .init(&bytes, scratch);
    try inner.writeByte(value_codec.version_current);
    try inner.writeByte(@backingInt(value_codec.TypeByte.of(value)));
    try value_codec.writeExpiry(inner, value.getExpiration());
    try value_codec.writeBlob(inner, key);
    try value_codec.write(inner, value, now_ms, scratch);
    try writeField(w, name_of_key, bytes.items);
}

// ---- reading -----------------------------------------------------------------------------------

/// Load a file into `databases` and return the number of keys. Keys that have expired are left out.
/// The value of a key that is there already is replaced. Of functions, only those in the file are
/// there afterwards. Logs what it cannot read. Then a part of the keys may be there.
pub fn load(databases: []Storage, data: []const u8) !usize {
    const gpa = databases[0].allocator;
    var arena_state: std.heap.ArenaAllocator = .init(gpa);
    defer arena_state.deinit();
    var scratch: std.heap.ArenaAllocator = .init(gpa);
    defer scratch.deinit();
    var loading: Loading = .{
        .databases = databases,
        .storage = &databases[0],
        .now_ms = databases[0].expiryMs(),
        .source = .{ .data = try contentOf(data), .arena = scratch.allocator() },
        .scratch = &scratch,
        .arena = arena_state.allocator(),
    };
    loading.run() catch |err| {
        const place = start_len + loading.source.pos;
        std.log.warn("stopped at byte {d} of a file of Redis", .{place});
        return err;
    };
    try persistence.loadLibraries(loading.arena, &databases[0], loading.codes.items);
    return loading.keys_count;
}

/// Whether nobody has changed the file since it was made.
pub fn check(data: []const u8) !void {
    _ = try contentOf(data);
}

/// What comes between the version and the checksum, if the file has not changed since it was made.
fn contentOf(data: []const u8) ![]const u8 {
    if (data.len <= start_len or !isOne(data)) return error.InvalidRdbFile;
    const file_version = std.fmt.parseInt(u16, data[magic.len..start_len], 10) catch
        return error.InvalidRdbFile;
    // Up to 2.6 there was none
    if (file_version < 5) return data[start_len..];
    if (data.len < start_len + 8) return error.InvalidRdbFile;
    const end = data.len - 8;
    const checksum = std.mem.readInt(u64, data[end..][0..8], .little);
    // 0 is what a Redis writes that has been told to go without
    if (checksum != 0 and checksum != Checksum.hash(data[0..end])) return error.RdbChecksumMismatch;
    return data[start_len..end];
}

const Loading = struct {
    databases: []Storage,
    /// The database that the next key is for.
    storage: *Storage,
    now_ms: i64,
    source: redis_values.Source,
    /// Has the memory of `source`, for one key at a time.
    scratch: *std.heap.ArenaAllocator,
    /// Has the memory of `codes`.
    arena: Allocator,
    codes: std.ArrayList([]const u8) = .empty,
    keys_count: usize = 0,

    fn run(self: *Loading) !void {
        const source = &self.source;
        var expires_at: ?i64 = null;
        while (true) {
            const byte = try source.int(u8, .little);
            switch (@as(Mark, @fromBackingInt(byte))) {
                .end => break,
                .expires_at_ms => expires_at = try source.time(),
                .expires_at_s => {
                    expires_at = @as(i64, 1000) * try source.int(u32, .little);
                },
                .idle => _ = try source.len(),
                .frequency => _ = try source.bytes(1),
                .sizes => for (0..2) |_| {
                    _ = try source.len();
                },
                .slot => for (0..3) |_| {
                    _ = try source.len();
                },
                .database => try self.select(try source.len()),
                .field => try self.readField(),
                .library => {
                    const code = try self.arena.dupe(u8, try source.string());
                    try self.codes.append(self.arena, code);
                },
                .module => try self.skipModule(),
                _ => {
                    try self.readKey(byte, expires_at);
                    expires_at = null;
                    _ = self.scratch.reset(.{ .retain_with_limit = 64 * 1024 });
                },
            }
        }
        if (source.pos != source.data.len) return error.InvalidData;
    }

    fn select(self: *Loading, index: u64) !void {
        if (index >= self.databases.len) {
            std.log.warn("a file of Redis has a database {d}, and there are only {d} here", .{
                index, self.databases.len,
            });
            return error.InvalidDatabaseIndex;
        }
        self.storage = &self.databases[@intCast(index)];
    }

    fn readKey(self: *Loading, byte: u8, expires_at: ?i64) !void {
        const key = try self.source.string();
        const shown: Quoted = .{ .key = key };
        const value_type = std.enums.fromInt(redis_values.Type, byte) orelse {
            // Both are values of modules
            if (byte == 6 or byte == 7) {
                const name = nameOfModule(try self.source.len());
                std.log.warn("a file of Redis has a key {f} of the module {s}, " ++
                    "whose values cannot be read", .{ shown, name });
            } else std.log.warn("a file of Redis has a key {f} of a type that is not known, {d}", .{
                shown, byte,
            });
            return error.UnsupportedValue;
        };
        const gpa = self.storage.allocator;
        const value = redis_values.read(&self.source, value_type, gpa, .{
            .expires_at = expires_at,
            .integers_max = self.storage.setIntegersMax(),
        }) catch |err| switch (err) {
            // Some versions have made them by mistake, and Redis leaves them out too
            error.EmptyValue => return,
            error.InvalidData => {
                std.log.warn("a file of Redis has a damaged value in the key {f}", .{shown});
                return err;
            },
            else => return err,
        };
        try self.keep(key, value);
    }

    /// Takes the value, also if it fails.
    fn keep(self: *Loading, key: []const u8, taken: Value) !void {
        const storage = self.storage;
        var value = taken;
        if (value.isExpired(self.now_ms)) return value.deinit(storage.allocator);
        errdefer value.deinit(storage.allocator);
        storage.destroyKey(key);
        try storage.put(key, value);
        self.keys_count += 1;
    }

    fn readField(self: *Loading) !void {
        const name = try self.source.string();
        const text = try self.source.string();
        if (!std.mem.eql(u8, name, name_of_key)) return;
        if (text.len < 2 or text[0] == 0 or text[0] > value_codec.version_current) {
            return error.UnsupportedRdbVersion;
        }
        const value_type = std.enums.fromInt(value_codec.TypeByte, text[1]) orelse
            return error.InvalidData;
        var reader: value_codec.Reader = .{ .data = text, .pos = 2, .version = text[0] };
        const expires_at = try reader.expiry();
        const key = try reader.blob();
        const value = try value_codec.read(&reader, value_type, self.storage.allocator, .{
            .expires_at = expires_at,
            .integers_max = self.storage.setIntegersMax(),
        }) orelse return;
        try self.keep(key, value);
    }

    fn skipModule(self: *Loading) !void {
        const source = &self.source;
        std.log.warn("a file of Redis has data of the module {s}, which is left out", .{
            nameOfModule(try source.len()),
        });
        // When it has been saved
        for (0..2) |_| _ = try source.len();
        while (true) switch (try source.len()) {
            0 => break,
            1, 2 => _ = try source.len(),
            3 => _ = try source.bytes(4),
            4 => _ = try source.bytes(8),
            5 => _ = try source.string(),
            else => return error.InvalidData,
        };
    }
};

const Quoted = struct {
    key: []const u8,

    const shown_max = 100;

    pub fn format(self: Quoted, writer: *std.Io.Writer) !void {
        const shown = self.key[0..@min(self.key.len, shown_max)];
        try writer.print("\"{f}\"", .{std.zig.fmtString(shown)});
        if (shown.len < self.key.len) try writer.writeAll("...");
    }
};

/// Its 9 letters are the upper 54 bits of a number, 6 for each. The rest is a version.
fn nameOfModule(id: u64) [9]u8 {
    const letters = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    var name: [9]u8 = undefined;
    for (&name, 1..) |*letter, place| {
        letter.* = letters[@as(u6, @truncate(id >> @intCast(64 - 6 * place)))];
    }
    return name;
}
