// Iteration 374: Sailor v2.56.0 migration + Redis compatibility fixes
//
// CLIENT NO-EVICT / NO-TOUCH: calling with no argument returned current status
// (non-standard). Redis 7.x requires exactly one argument (ON or OFF). Fixed
// by changing `args.len > 2` to `args.len != 2` and removing the no-arg branch.

const std = @import("std");
const testing = std.testing;
const zoltraak = @import("zoltraak");

const Storage = zoltraak.storage.Storage;
const RespValue = zoltraak.protocol.RespValue;
const ClientRegistry = zoltraak.ClientRegistry;
const commands = zoltraak.commands;
const PubSub = zoltraak.pubsub.PubSub;
const scripting = zoltraak.scripting_storage;
const transactions_mod = zoltraak.transactions_commands;

fn execCmd(
    allocator: std.mem.Allocator,
    storage: *Storage,
    client_registry: *ClientRegistry,
    client_id: u64,
    ps: *PubSub,
    args: []const []const u8,
) ![]const u8 {
    var resp_args = try allocator.alloc(RespValue, args.len);
    defer allocator.free(resp_args);
    for (args, 0..) |a, i| resp_args[i] = .{ .bulk_string = a };
    const cmd = RespValue{ .array = resp_args };
    var tx = transactions_mod.TxState.init(allocator);
    defer tx.deinit();
    var script_store = scripting.ScriptStore.init(allocator);
    defer script_store.deinit();
    var databases = [_]Storage{storage.*};
    return commands.executeCommand(
        allocator,
        storage,
        cmd,
        null,
        ps,
        0,
        &tx,
        null,
        6379,
        null,
        null,
        client_registry,
        client_id,
        &script_store,
        null,
        &databases,
        1,
    );
}

// ─── CLIENT NO-EVICT arity fix ────────────────────────────────────────────────

test "iter374 - CLIENT NO-EVICT with no arg returns arity error" {
    const allocator = testing.allocator;
    var storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();
    var registry = ClientRegistry.init(allocator, std.testing.io);
    defer registry.deinit();
    const client_id = try registry.registerClient("127.0.0.1:9101", 10, "127.0.0.1:6379");
    var ps = PubSub.init(allocator);
    defer ps.deinit();

    const result = try execCmd(allocator, storage, &registry, client_id, &ps, &.{ "CLIENT", "NO-EVICT" });
    defer allocator.free(result);

    try testing.expect(result[0] == '-');
    try testing.expect(std.mem.indexOf(u8, result, "ERR wrong number") != null);
}

test "iter374 - CLIENT NO-EVICT ON returns OK" {
    const allocator = testing.allocator;
    var storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();
    var registry = ClientRegistry.init(allocator, std.testing.io);
    defer registry.deinit();
    const client_id = try registry.registerClient("127.0.0.1:9102", 10, "127.0.0.1:6379");
    var ps = PubSub.init(allocator);
    defer ps.deinit();

    const result = try execCmd(allocator, storage, &registry, client_id, &ps, &.{ "CLIENT", "NO-EVICT", "ON" });
    defer allocator.free(result);

    try testing.expectEqualStrings("+OK\r\n", result);
}

test "iter374 - CLIENT NO-EVICT with extra arg returns arity error" {
    const allocator = testing.allocator;
    var storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();
    var registry = ClientRegistry.init(allocator, std.testing.io);
    defer registry.deinit();
    const client_id = try registry.registerClient("127.0.0.1:9103", 10, "127.0.0.1:6379");
    var ps = PubSub.init(allocator);
    defer ps.deinit();

    const result = try execCmd(allocator, storage, &registry, client_id, &ps, &.{ "CLIENT", "NO-EVICT", "ON", "EXTRA" });
    defer allocator.free(result);

    try testing.expect(result[0] == '-');
    try testing.expect(std.mem.indexOf(u8, result, "ERR wrong number") != null);
}

// ─── CLIENT NO-TOUCH arity fix ───────────────────────────────────────────────

test "iter374 - CLIENT NO-TOUCH with no arg returns arity error" {
    const allocator = testing.allocator;
    var storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();
    var registry = ClientRegistry.init(allocator, std.testing.io);
    defer registry.deinit();
    const client_id = try registry.registerClient("127.0.0.1:9104", 10, "127.0.0.1:6379");
    var ps = PubSub.init(allocator);
    defer ps.deinit();

    const result = try execCmd(allocator, storage, &registry, client_id, &ps, &.{ "CLIENT", "NO-TOUCH" });
    defer allocator.free(result);

    try testing.expect(result[0] == '-');
    try testing.expect(std.mem.indexOf(u8, result, "ERR wrong number") != null);
}

test "iter374 - CLIENT NO-TOUCH OFF returns OK" {
    const allocator = testing.allocator;
    var storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();
    var registry = ClientRegistry.init(allocator, std.testing.io);
    defer registry.deinit();
    const client_id = try registry.registerClient("127.0.0.1:9105", 10, "127.0.0.1:6379");
    var ps = PubSub.init(allocator);
    defer ps.deinit();

    const result = try execCmd(allocator, storage, &registry, client_id, &ps, &.{ "CLIENT", "NO-TOUCH", "OFF" });
    defer allocator.free(result);

    try testing.expectEqualStrings("+OK\r\n", result);
}
