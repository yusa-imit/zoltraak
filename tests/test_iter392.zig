// INFO in RESP3 is a verbatim string (=N\r\ntxt:...), and in RESP2 a bulk string ($N\r\n...).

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

test "iter392 - INFO RESP2 returns bulk string" {
    const allocator = testing.allocator;
    var ctx = try setup(allocator, "9800");
    defer ctx.storage.deinit();
    defer ctx.registry.deinit();
    defer ctx.ps.deinit();

    const resp = try execCmd(allocator, ctx.storage, &ctx.registry, ctx.client_id, &ctx.ps, &.{"INFO"});
    defer allocator.free(resp);

    // RESP2: bulk string starts with '$'
    try testing.expect(resp[0] == '$');
    // Must contain INFO sections
    try testing.expect(std.mem.indexOf(u8, resp, "# Server") != null);
    try testing.expect(std.mem.indexOf(u8, resp, "redis_version:") != null);
}

test "iter392 - INFO RESP3 returns verbatim string" {
    const allocator = testing.allocator;
    var ctx = try setup(allocator, "9801");
    defer ctx.storage.deinit();
    defer ctx.registry.deinit();
    defer ctx.ps.deinit();

    // Switch to RESP3
    ctx.registry.setProtocol(ctx.client_id, .RESP3);

    const resp = try execCmd(allocator, ctx.storage, &ctx.registry, ctx.client_id, &ctx.ps, &.{"INFO"});
    defer allocator.free(resp);

    // RESP3: verbatim string starts with '='
    try testing.expect(resp[0] == '=');
    // Must contain 'txt:' encoding prefix
    try testing.expect(std.mem.indexOf(u8, resp, "txt:") != null);
    // Content must still have INFO sections
    try testing.expect(std.mem.indexOf(u8, resp, "# Server") != null);
}

test "iter392 - INFO RESP3 verbatim format is correct" {
    const allocator = testing.allocator;
    var ctx = try setup(allocator, "9802");
    defer ctx.storage.deinit();
    defer ctx.registry.deinit();
    defer ctx.ps.deinit();

    ctx.registry.setProtocol(ctx.client_id, .RESP3);

    const resp = try execCmd(allocator, ctx.storage, &ctx.registry, ctx.client_id, &ctx.ps, &.{"INFO"});
    defer allocator.free(resp);

    // Verbatim format: =<len>\r\ntxt:<content>\r\n
    try testing.expect(resp[0] == '=');
    const crlf_pos = std.mem.indexOf(u8, resp, "\r\n") orelse return error.NoCRLF;
    const content_start = crlf_pos + 2;
    try testing.expect(content_start + 4 <= resp.len);
    try testing.expectEqualStrings("txt:", resp[content_start .. content_start + 4]);
}

test "iter392 - INFO SERVER section RESP3 returns verbatim string" {
    const allocator = testing.allocator;
    var ctx = try setup(allocator, "9803");
    defer ctx.storage.deinit();
    defer ctx.registry.deinit();
    defer ctx.ps.deinit();

    ctx.registry.setProtocol(ctx.client_id, .RESP3);

    const resp = try execCmd(allocator, ctx.storage, &ctx.registry, ctx.client_id, &ctx.ps, &.{ "INFO", "server" });
    defer allocator.free(resp);

    try testing.expect(resp[0] == '=');
    try testing.expect(std.mem.indexOf(u8, resp, "txt:") != null);
    try testing.expect(std.mem.indexOf(u8, resp, "# Server") != null);
}
