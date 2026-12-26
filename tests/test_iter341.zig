const std = @import("std");
const zoltraak = @import("zoltraak");

const Storage = zoltraak.storage.Storage;
const RespValue = zoltraak.protocol.RespValue;
const PubSub = zoltraak.pubsub.PubSub;
const keys_cmds = zoltraak.keys_commands;
const streams_cmds = zoltraak.streams_commands;

// Iteration 341: SORT/XPENDING non-existent key response fixes
//
// Redis returns *0\r\n (empty array) for SORT on a non-existent key.
// Previously: *-1\r\n (null array) was returned instead.
//
// Redis XPENDING (summary form) on a non-existent key returns NOGROUP error.
// Redis XPENDING (extended form) on a non-existent key returns empty array.
// Previously: *-1\r\n (null array) was returned for both.

test "XPENDING - extended form on non-existent key returns empty array" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const args = [_]RespValue{
        .{ .bulk_string = "XPENDING" },
        .{ .bulk_string = "nonexistentstream" },
        .{ .bulk_string = "mygroup" },
        .{ .bulk_string = "-" },
        .{ .bulk_string = "+" },
        .{ .bulk_string = "10" },
    };
    const result = try streams_cmds.cmdXpending(allocator, storage, &args);
    defer allocator.free(result);

    // Extended form: non-existent key → empty array *0\r\n
    try std.testing.expectEqualStrings("*0\r\n", result);
}

test "XPENDING - summary form on non-existent key returns NOGROUP error" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const args = [_]RespValue{
        .{ .bulk_string = "XPENDING" },
        .{ .bulk_string = "nonexistentstream" },
        .{ .bulk_string = "mygroup" },
    };
    const result = try streams_cmds.cmdXpending(allocator, storage, &args);
    defer allocator.free(result);

    // Summary form: non-existent key → NOGROUP error
    try std.testing.expect(std.mem.startsWith(u8, result, "-NOGROUP"));
    try std.testing.expect(std.mem.indexOf(u8, result, "mygroup") != null);
    try std.testing.expect(std.mem.indexOf(u8, result, "nonexistentstream") != null);
}
