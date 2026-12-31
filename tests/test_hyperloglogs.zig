//! The commands that count different elements, with what Redis answers.

const std = @import("std");
const testing = std.testing;
const answers = @import("answers.zig");
const running_server = @import("running_server.zig");
const zoltraak = @import("zoltraak");

const Persistence = zoltraak.persistence.Persistence;
const Running = running_server.Running;
const Storage = zoltraak.storage.Storage;

const invalid = "WRONGTYPE Key is not a valid HyperLogLog string value.";
const wrong_type = "WRONGTYPE Operation against a key holding the wrong kind of value";

test "elements are counted once" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try answers.expect(client, &.{
        .{ "PFADD a", "1" },
        .{ "PFADD a", "0" },
        .{ "PFCOUNT a", "0" },
        .{ "TYPE a", "string" },
        .{ "PFADD a x y z x", "1" },
        .{ "PFADD a x z", "0" },
        .{ "PFCOUNT a", "3" },
        .{ "PFADD b z v", "1" },
        .{ "PFCOUNT a b none", "4" },
        .{ "PFCOUNT none", "0" },
        .{ "EXISTS none", "0" },
        .{ "PFMERGE c a none b", "OK" },
        .{ "PFCOUNT c", "4" },
        // What a destination has counted stays in it, and so does its expiry
        .{ "PFADD d 1 2", "1" },
        .{ "EXPIRE d 100", "1" },
        .{ "PFMERGE d a", "OK" },
        .{ "PFCOUNT d", "5" },
        .{ "TTL d", "100" },
        .{ "PFMERGE d", "OK" },
        .{ "PFCOUNT d", "5" },
        .{ "PFMERGE new", "OK" },
        .{ "EXISTS new", "1" },
        .{ "SET s text", "OK" },
        .{ "RPUSH l a", "1" },
        .{ "PFADD s a", invalid },
        .{ "PFCOUNT a s", invalid },
        .{ "PFMERGE s a", invalid },
        .{ "PFADD l a", wrong_type },
        .{ "PFCOUNT l", wrong_type },
        .{ "PFMERGE e a l", wrong_type },
        .{ "EXISTS e", "0" },
        .{ "PFADD", "ERR wrong number of arguments for 'pfadd' command" },
        .{ "COPY a f", "1" },
        .{ "PFADD f more", "1" },
        .{ "PFCOUNT a", "3" },
        .{ "PFCOUNT f", "4" },
    });
}

test "a snapshot of an older version counts right again" {
    // Nearly all ranks were 37 in version 2. Version 3 had them right, with another hash than now
    for ([_]u8{ 2, 3 }) |version| try expectRightCount(version);
}

fn expectRightCount(version: u8) !void {
    const gpa = testing.allocator;
    const storage = try Storage.init(gpa, testing.io, 6379, "127.0.0.1");
    defer storage.deinit();
    const count = 25_000;
    var set = try zoltraak.storage.HyperLogLog.init(gpa);
    set.hash = .old;
    for (0..count) |number| _ = set.add(std.mem.asBytes(&number));
    if (version == 2) for (set.registers) |*rank| if (rank.* > 0) {
        rank.* = 37;
    };
    try storage.put("h", .{ .hyperloglog = .{ .data = set, .expires_at = null } });
    const bytes = try Persistence.saveToBytes(storage[0..1], gpa);
    defer gpa.free(bytes);
    const version_place = "ZOLTRAAK".len;
    try testing.expectEqual(4, bytes[version_place]);
    bytes[version_place] = version;
    // The byte that says which hash it is comes after the registers, before the end and 4 bytes
    const place = bytes.len - 6;
    try testing.expectEqual(1, bytes[place]);
    bytes[place] = bytes[place + 1];
    const end = bytes.len - 5;
    std.mem.writeInt(u32, bytes[end..][0..4], std.hash.Crc32.hash(bytes[0..end]), .little);

    const loaded = try Storage.init(gpa, testing.io, 6379, "127.0.0.1");
    defer loaded.deinit();
    try testing.expectEqual(1, try Persistence.loadFromBytes(loaded[0..1], bytes[0 .. bytes.len - 1]));
    const data = (try loaded.find("h", .hyperloglog)).?.data;
    try testing.expectApproxEqRel(count, @as(f64, @floatFromInt(data.count())), 0.03);
    for (0..count) |number| _ = data.add(std.mem.asBytes(&number));
    try testing.expectApproxEqRel(count, @as(f64, @floatFromInt(data.count())), 0.03);
}

test "it is a string too, as in Redis" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try answers.expect(client, &.{
        .{ "PFADD a x y z", "1" },
        .{ "EXPIRE a 100", "1" },
        .{ "GETRANGE a 0 3", "HYLL" },
        .{ "TTL a", "100" },
        // Reading it changes nothing
        .{ "PFCOUNT a", "3" },
        .{ "PFADD a x", "0" },
        .{ "PFADD a v", "1" },
        .{ "EVAL return(redis.call('SET','copy',redis.call('GET','a'))) 0", "OK" },
        .{ "PFCOUNT copy", "4" },
        .{ "PFADD copy w", "1" },
        .{ "PFCOUNT copy a", "5" },
        .{ "EVAL return(#redis.call('MGET','a')[1]==redis.call('STRLEN','a')) 0", "1" },
        .{ "INCR a", "ERR value is not an integer or out of range" },
        // One with something more at its end is none any more
        .{ "EVAL return(redis.call('APPEND','copy','more')>16) 0", "1" },
        .{ "PFCOUNT copy", invalid },
        .{ "PFADD copy w", invalid },
        .{ "SET short HYLL", "OK" },
        .{ "PFCOUNT short", invalid },
        .{ "EVAL return(redis.call('GETDEL','a'):sub(1,4)) 0", "HYLL" },
        .{ "EXISTS a", "0" },
    });
}
