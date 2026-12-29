//! Files of a Redis: every part that one may have, and those that nobody can read.

const std = @import("std");
const testing = std.testing;
const change_bytes = @import("change_bytes.zig");
const zoltraak = @import("zoltraak");

const Crc64 = std.hash.crc.@"CRC-64/REDIS";
const redis_file = zoltraak.redis_file;
const Persistence = zoltraak.persistence.Persistence;
const ServerState = zoltraak.server_state.ServerState;
const Storage = zoltraak.storage.Storage;
const Value = zoltraak.storage.Value;

/// The databases of a server that takes no clients.
const Databases = struct {
    server: *ServerState,
    all: [10]Storage,

    /// `self` must stay where it is.
    fn init(self: *Databases) !void {
        self.server = try ServerState.create(testing.allocator, testing.io, 6379, "127.0.0.1");
        for (&self.all, 0..) |*storage, index| try storage.initInPlace(self.server, @intCast(index));
    }

    fn deinit(self: *Databases) void {
        for (&self.all) |*storage| storage.deinitInPlace();
        self.server.destroy();
    }

    fn clear(self: *Databases) !void {
        for (&self.all) |*storage| storage.destroyAll(.now);
        try Persistence.clearLibraries(&self.all);
    }
};

/// The caller owns the bytes.
fn makeFile(version: []const u8, parts: []const []const u8, checksum: ?u64) ![]u8 {
    const gpa = testing.allocator;
    const content = try std.mem.concat(gpa, u8, parts);
    defer gpa.free(content);
    var end: [8]u8 = undefined;
    const bytes = try std.mem.concat(gpa, u8, &.{ "REDIS", version, content, &end });
    const checked = bytes[0 .. bytes.len - 8];
    std.mem.writeInt(u64, bytes[checked.len..][0..8], checksum orelse Crc64.hash(checked), .little);
    return bytes;
}

/// The first of the letters of "ReJSON-RL", 6 bits for each, and version 1.
const module_id = "\x81\x45\xE2\x52\x38\xDF\x91\x2C\x01";
/// The year 2033, in seconds and in milliseconds.
const later_s = "\x00\x94\x35\x77";
const later_ms = "\x00\x20\x4A\xA9\xD1\x01\x00\x00";

test "every part of a file of a Redis has its place" {
    var databases: Databases = undefined;
    try databases.init();
    defer databases.deinit();
    const parts = [_][]const u8{
        "\xFA\x09redis-ver\x057.0.0", "\xFA\x07unknown\xC0\x01",
        // A module has kept a number, two floats, and a text
        "\xF7" ++ module_id ++ "\x02\x01" ++ "\x02\x05" ++ "\x03abcd" ++ "\x04abcdefgh" ++
            "\x05\x02hi" ++ "\x00",
        "\xFE\x00",                   "\xFB\x03\x01",
        "\xF4\x01\x02\x03",           "\x00\x01a\x01v",
        "\xFD" ++ later_s ++ "\x00\x01b\x01v", // seconds, up to 2.4
        "\xF8\x05\xFC" ++ later_ms ++ "\x00\x01c\x01v",
        "\xFE\x09\xF9\x07\x00\x01d\x01v", // the last one says how often it was used
        // It has expired, and the next one does not expire
        "\xFC\x01\x00\x00\x00\x00\x00\x00\x00\x00\x01e\x01v",
        "\x00\x01f\x01v",
        "\x01\x01g\x00", // an empty list
        "\xFF",
    };
    const file = try makeFile("0009", &parts, null);
    defer testing.allocator.free(file);
    const unchecked = try makeFile("0009", &parts, 0);
    defer testing.allocator.free(unchecked);
    const old = try makeFile("0002", &parts, null);
    defer testing.allocator.free(old);
    for ([_][]const u8{ file, unchecked, old[0 .. old.len - 8] }) |bytes| {
        try databases.clear();
        try testing.expect(redis_file.isOne(bytes));
        try testing.expect(!redis_file.isOwn(bytes));
        try testing.expectEqual(5, try redis_file.load(&databases.all, bytes));
        const first = &databases.all[0].data;
        const last = &databases.all[9].data;
        try testing.expectEqual(3, first.count());
        try testing.expectEqual(2, last.count());
        try testing.expectEqual(null, first.getPtr("a").?.getExpiration());
        try testing.expectEqual(2_000_000_000_000, first.getPtr("b").?.getExpiration().?);
        try testing.expectEqual(2_000_000_000_000, first.getPtr("c").?.getExpiration().?);
        try testing.expectEqual(null, last.getPtr("d").?.getExpiration());
        try testing.expectEqual(null, last.getPtr("f").?.getExpiration());
    }
}

test "a file of a Redis that cannot be read as a whole is refused" {
    var databases: Databases = undefined;
    try databases.init();
    defer databases.deinit();
    const Case = struct { []const u8, anyerror };
    for ([_]Case{
        .{ "\x07\x01k" ++ module_id ++ "\x00", error.UnsupportedValue },
        .{ "\x1C\x01k\x00", error.UnsupportedValue },
        .{ "\xF6\x01k", error.UnsupportedValue },
        .{ "\xFE\x0A", error.InvalidDatabaseIndex },
        .{ "\x00\x01k\x05v", error.InvalidData },
        .{ "\x02\x01k\x02\x01a\x01a", error.InvalidData },
        .{ "\xF7" ++ module_id ++ "\x02\x01\x06\x00", error.InvalidData },
        .{ "\xFA\x0Czoltraak-key\x02\x7F\x00", error.UnsupportedRdbVersion },
        .{ "\xFA\x0Czoltraak-key\x02\x04\x7F", error.InvalidData },
        .{ "\xF5\x04text", error.InvalidRdbFile },
        .{ "\xFFmore", error.InvalidData },
    }) |case| {
        errdefer std.debug.print("{x}\n", .{case[0]});
        const file = try makeFile("0010", &.{ case[0], "\xFF" }, null);
        defer testing.allocator.free(file);
        try testing.expectError(case[1], redis_file.load(&databases.all, file));
    }
    const file = try makeFile("0010", &.{"\x00\x01k\x01v\xFF"}, 1);
    defer testing.allocator.free(file);
    try testing.expectError(error.RdbChecksumMismatch, redis_file.load(&databases.all, file));
    try testing.expectError(error.InvalidRdbFile, redis_file.load(&databases.all, "REDIS"));
    try testing.expectError(error.InvalidRdbFile, redis_file.load(&databases.all, "REDIS00x0\xFF"));
}

test "a file of a Redis that someone has changed does no harm" {
    const gpa = testing.allocator;
    // It logs what it cannot read, which is nearly all of this
    const log_level = testing.log_level;
    testing.log_level = .err;
    defer testing.log_level = log_level;
    var databases: Databases = undefined;
    try databases.init();
    defer databases.deinit();
    const redis: []const u8 = @embedFile("files/redis-7.0.15.rdb");
    try testing.expectEqual(10, try redis_file.load(&databases.all, redis));
    const root = try zoltraak.json_value.JsonNode.parse(gpa, "{\"a\":[1,2.5,\"text\"]}");
    const json: Value = .{ .json = .{ .root = root, .expires_at = null, .allocator = gpa } };
    try databases.all[1].data.put(try gpa.dupe(u8, "json"), json);
    const saved = try redis_file.save(&databases.all, gpa);
    defer gpa.free(saved.bytes);
    try testing.expectEqual(11, saved.counts.keys);
    try testing.expectEqual(1, saved.counts.own_keys);
    try testing.expect(redis_file.isOwn(saved.bytes));

    var random_state: std.Random.DefaultPrng = .init(testing.random_seed);
    const random = random_state.random();
    for ([_][]const u8{ redis, saved.bytes }) |file| {
        // Every cut takes the end away, if nothing else
        const start_len = "REDIS0010".len;
        for (start_len..file.len - "\xFF".len - 8) |len| {
            const cut = try makeFile("0010", &.{file[start_len..len]}, null);
            defer gpa.free(cut);
            try databases.clear();
            try testing.expect(std.meta.isError(redis_file.load(&databases.all, cut)));
        }
        for (0..500) |_| {
            const changed = try gpa.dupe(u8, file);
            defer gpa.free(changed);
            const checked = changed[0 .. changed.len - 8];
            change_bytes.change(random, checked[start_len..]);
            std.mem.writeInt(u64, changed[checked.len..][0..8], Crc64.hash(checked), .little);
            try databases.clear();
            _ = redis_file.load(&databases.all, changed) catch continue;
            // What was taken can be saved like anything else
            const again = try redis_file.save(&databases.all, gpa);
            defer gpa.free(again.bytes);
            _ = try redis_file.load(&databases.all, again.bytes);
        }
    }
}
