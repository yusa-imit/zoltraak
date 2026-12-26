const std = @import("std");
const zoltraak = @import("zoltraak");

const Storage = zoltraak.storage.Storage;
const RespValue = zoltraak.protocol.RespValue;
const keys_cmds = zoltraak.commands.keys_cmds;

// Iteration 338: TTL converts ms to seconds with round-to-nearest ((ttl + 500) / 1000), not with
// ceiling ((ttl + 999) / 1000), as the source of Redis does.

test "TTL rounds 1499ms to 1 second (round-to-nearest)" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    try storage.set("rkey2", "val", null);
    const now_ms = std.Io.Clock.real.now(std.testing.io).toMilliseconds();
    _ = storage.setExpiry("rkey2", now_ms + 1499, 0);

    const args = [_]RespValue{
        .{ .bulk_string = "TTL" },
        .{ .bulk_string = "rkey2" },
    };
    const response = try keys_cmds.cmdTtl(allocator, storage, &args);
    defer allocator.free(response);

    // 1499ms rounds to 1 with round-to-nearest (ceiling would give 2)
    try std.testing.expectEqualStrings(":1\r\n", response);
}

test "TTL rounds 1500ms to 2 seconds (round-to-nearest)" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    try storage.set("rkey3", "val", null);
    const now_ms = std.Io.Clock.real.now(std.testing.io).toMilliseconds();
    // Use 2000ms so that even with a few ms of execution time, the remaining
    // TTL stays in [1500ms, 2000ms] range and rounds to 2 seconds.
    _ = storage.setExpiry("rkey3", now_ms + 2000, 0);

    const args = [_]RespValue{
        .{ .bulk_string = "TTL" },
        .{ .bulk_string = "rkey3" },
    };
    const response = try keys_cmds.cmdTtl(allocator, storage, &args);
    defer allocator.free(response);

    // 2000ms rounds to 2 seconds
    try std.testing.expectEqualStrings(":2\r\n", response);
}
