const std = @import("std");
const zoltraak = @import("zoltraak");

const Storage = zoltraak.storage.Storage;
const RespValue = zoltraak.protocol.RespValue;
const PubSub = zoltraak.pubsub.PubSub;
const ClientRegistry = zoltraak.ClientRegistry;

test "MULTI/EXEC - queued commands execute correctly with WRONGTYPE error mid-transaction" {
    const allocator = std.testing.allocator;

    // Use an arena for the tx (simulating self.allocator in server)
    // and std.testing.allocator for storage
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    try storage.set("mystr", "hello", null);

    var ps = PubSub.init(allocator);
    defer ps.deinit();

    const commands = zoltraak.commands;
    var tx = commands.TxState.init(allocator);
    defer tx.deinit();

    var registry = ClientRegistry.init(allocator, std.testing.io);
    defer registry.deinit();
    const client_id = try registry.registerClient("127.0.0.1:11111", 42, "127.0.0.1:6379");

    var script_store = commands.ScriptStore.init(allocator);
    defer script_store.deinit();

    // MULTI
    {
        const multi_args = [_]RespValue{.{ .bulk_string = "MULTI" }};
        const multi_cmd = RespValue{ .array = &multi_args };
        const r = try commands.executeCommand(
            allocator, storage, multi_cmd, null, &ps, 0, &tx, null, 6379,
            null, null, &registry, client_id, &script_store, null,
            @as([]Storage, &.{}), 0,
        );
        defer allocator.free(r);
        try std.testing.expectEqualStrings("+OK\r\n", r);
    }
    try std.testing.expect(tx.active);

    // Queue: GET mystr
    {
        const get_args = [_]RespValue{
            .{ .bulk_string = "GET" },
            .{ .bulk_string = "mystr" },
        };
        const get_cmd = RespValue{ .array = &get_args };
        const r = try commands.executeCommand(
            allocator, storage, get_cmd, null, &ps, 0, &tx, null, 6379,
            null, null, &registry, client_id, &script_store, null,
            @as([]Storage, &.{}), 0,
        );
        defer allocator.free(r);
        try std.testing.expectEqualStrings("+QUEUED\r\n", r);
    }

    // Queue: LPUSH mystr a  (WRONGTYPE — mystr is a string, not a list)
    {
        const lpush_args = [_]RespValue{
            .{ .bulk_string = "LPUSH" },
            .{ .bulk_string = "mystr" },
            .{ .bulk_string = "a" },
        };
        const lpush_cmd = RespValue{ .array = &lpush_args };
        const r = try commands.executeCommand(
            allocator, storage, lpush_cmd, null, &ps, 0, &tx, null, 6379,
            null, null, &registry, client_id, &script_store, null,
            @as([]Storage, &.{}), 0,
        );
        defer allocator.free(r);
        try std.testing.expectEqualStrings("+QUEUED\r\n", r);
    }

    // EXEC — should return array with 2 results without panicking
    {
        const exec_args = [_]RespValue{.{ .bulk_string = "EXEC" }};
        const exec_cmd = RespValue{ .array = &exec_args };
        const r = try commands.executeCommand(
            allocator, storage, exec_cmd, null, &ps, 0, &tx, null, 6379,
            null, null, &registry, client_id, &script_store, null,
            @as([]Storage, &.{}), 0,
        );
        defer allocator.free(r);

        // Result: *2\r\n + bulk_string "hello" + WRONGTYPE error
        try std.testing.expect(std.mem.startsWith(u8, r, "*2\r\n"));
        try std.testing.expect(std.mem.indexOf(u8, r, "hello") != null);
        try std.testing.expect(std.mem.indexOf(u8, r, "WRONGTYPE") != null);
    }

    // tx.active should be false after EXEC
    try std.testing.expect(!tx.active);
}

test "MULTI/EXEC - empty transaction returns empty array" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    var ps = PubSub.init(allocator);
    defer ps.deinit();

    const commands = zoltraak.commands;
    var tx = commands.TxState.init(allocator);
    defer tx.deinit();

    var registry = ClientRegistry.init(allocator, std.testing.io);
    defer registry.deinit();
    const client_id = try registry.registerClient("127.0.0.1:11111", 42, "127.0.0.1:6379");

    var script_store = commands.ScriptStore.init(allocator);
    defer script_store.deinit();

    // MULTI
    {
        const multi_args = [_]RespValue{.{ .bulk_string = "MULTI" }};
        const multi_cmd = RespValue{ .array = &multi_args };
        const r = try commands.executeCommand(
            allocator, storage, multi_cmd, null, &ps, 0, &tx, null, 6379,
            null, null, &registry, client_id, &script_store, null,
            @as([]Storage, &.{}), 0,
        );
        defer allocator.free(r);
        try std.testing.expectEqualStrings("+OK\r\n", r);
    }

    // EXEC with no queued commands
    {
        const exec_args = [_]RespValue{.{ .bulk_string = "EXEC" }};
        const exec_cmd = RespValue{ .array = &exec_args };
        const r = try commands.executeCommand(
            allocator, storage, exec_cmd, null, &ps, 0, &tx, null, 6379,
            null, null, &registry, client_id, &script_store, null,
            @as([]Storage, &.{}), 0,
        );
        defer allocator.free(r);
        try std.testing.expectEqualStrings("*0\r\n", r);
    }
}
