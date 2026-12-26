// Iteration 387: RESP3 set type for KEYS
//
// KEYS in RESP3: returns ~N set type (keys are always unique → set semantics)
// RESP2: *N array type (unchanged)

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

fn setup(allocator: std.mem.Allocator, port_str: []const u8) !struct {
    storage: *Storage,
    registry: ClientRegistry,
    ps: PubSub,
    client_id: u64,
} {
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    var registry = ClientRegistry.init(allocator, std.testing.io);
    const client_id = try registry.registerClient(port_str, 10, "127.0.0.1:6379");
    const ps = PubSub.init(allocator);
    return .{ .storage = storage, .registry = registry, .ps = ps, .client_id = client_id };
}

// ─── KEYS RESP2 array ────────────────────────────────────────────────────────

test "iter387 - KEYS RESP2 returns plain array *N" {
    const allocator = testing.allocator;
    var ctx = try setup(allocator, "8700");
    defer ctx.storage.deinit();
    defer ctx.registry.deinit();
    defer ctx.ps.deinit();

    allocator.free(try execCmd(allocator, ctx.storage, &ctx.registry, ctx.client_id, &ctx.ps, &.{ "SET", "k1", "v1" }));
    allocator.free(try execCmd(allocator, ctx.storage, &ctx.registry, ctx.client_id, &ctx.ps, &.{ "SET", "k2", "v2" }));

    const result = try execCmd(allocator, ctx.storage, &ctx.registry, ctx.client_id, &ctx.ps, &.{ "KEYS", "*" });
    defer allocator.free(result);

    // RESP2: plain array prefix
    try testing.expect(std.mem.startsWith(u8, result, "*2\r\n"));
    // Must NOT be set type
    try testing.expect(!std.mem.startsWith(u8, result, "~"));
}

// ─── KEYS RESP3 set type ─────────────────────────────────────────────────────

test "iter387 - KEYS RESP3 returns set type ~N" {
    const allocator = testing.allocator;
    var ctx = try setup(allocator, "8701");
    defer ctx.storage.deinit();
    defer ctx.registry.deinit();
    defer ctx.ps.deinit();

    // Negotiate RESP3
    allocator.free(try execCmd(allocator, ctx.storage, &ctx.registry, ctx.client_id, &ctx.ps, &.{ "HELLO", "3" }));
    allocator.free(try execCmd(allocator, ctx.storage, &ctx.registry, ctx.client_id, &ctx.ps, &.{ "SET", "alpha", "1" }));
    allocator.free(try execCmd(allocator, ctx.storage, &ctx.registry, ctx.client_id, &ctx.ps, &.{ "SET", "beta", "2" }));
    allocator.free(try execCmd(allocator, ctx.storage, &ctx.registry, ctx.client_id, &ctx.ps, &.{ "SET", "gamma", "3" }));

    const result = try execCmd(allocator, ctx.storage, &ctx.registry, ctx.client_id, &ctx.ps, &.{ "KEYS", "*" });
    defer allocator.free(result);

    // RESP3: set type prefix ~3
    try testing.expect(std.mem.startsWith(u8, result, "~3\r\n"));
    // Must NOT be array type
    try testing.expect(!std.mem.startsWith(u8, result, "*"));
}

// ─── KEYS RESP3 empty keyspace ───────────────────────────────────────────────

test "iter387 - KEYS RESP3 empty keyspace returns ~0" {
    const allocator = testing.allocator;
    var ctx = try setup(allocator, "8702");
    defer ctx.storage.deinit();
    defer ctx.registry.deinit();
    defer ctx.ps.deinit();

    allocator.free(try execCmd(allocator, ctx.storage, &ctx.registry, ctx.client_id, &ctx.ps, &.{ "HELLO", "3" }));

    const result = try execCmd(allocator, ctx.storage, &ctx.registry, ctx.client_id, &ctx.ps, &.{ "KEYS", "*" });
    defer allocator.free(result);

    try testing.expectEqualStrings("~0\r\n", result);
}

// ─── KEYS RESP3 pattern filtering ────────────────────────────────────────────

test "iter387 - KEYS RESP3 pattern filtered set" {
    const allocator = testing.allocator;
    var ctx = try setup(allocator, "8703");
    defer ctx.storage.deinit();
    defer ctx.registry.deinit();
    defer ctx.ps.deinit();

    allocator.free(try execCmd(allocator, ctx.storage, &ctx.registry, ctx.client_id, &ctx.ps, &.{ "HELLO", "3" }));
    allocator.free(try execCmd(allocator, ctx.storage, &ctx.registry, ctx.client_id, &ctx.ps, &.{ "SET", "user:1", "a" }));
    allocator.free(try execCmd(allocator, ctx.storage, &ctx.registry, ctx.client_id, &ctx.ps, &.{ "SET", "user:2", "b" }));
    allocator.free(try execCmd(allocator, ctx.storage, &ctx.registry, ctx.client_id, &ctx.ps, &.{ "SET", "other", "c" }));

    const result = try execCmd(allocator, ctx.storage, &ctx.registry, ctx.client_id, &ctx.ps, &.{ "KEYS", "user:*" });
    defer allocator.free(result);

    // Only the 2 user:* keys matched → ~2
    try testing.expect(std.mem.startsWith(u8, result, "~2\r\n"));
    try testing.expect(std.mem.indexOf(u8, result, "user:") != null);
    try testing.expect(std.mem.indexOf(u8, result, "other") == null);
}
