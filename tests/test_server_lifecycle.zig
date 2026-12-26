//! Server start-up and tear-down: the background threads keep the address of what the databases
//! share, and a stop request has to reach a server that is waiting for a client.

const std = @import("std");
const testing = std.testing;
const running_server = @import("running_server.zig");
const zoltraak = @import("zoltraak");

const Io = std.Io;
const Running = running_server.Running;
const Server = zoltraak.server.Server;
const exchange = running_server.exchange;

/// Upper bound on 10 ms polls while waiting for a background thread.
const poll_count_max = 500;

test "server lifecycle - deinit joins the background threads" {
    const server = try Server.init(testing.allocator, testing.io, .{});
    defer server.deinit();

    try testing.expectEqual(@as(usize, 16), server.databases.len);
    try testing.expect(server.state.lazyfree_task.running.load(.acquire));
    for (server.databases, 0..) |*db, index| {
        try testing.expect(db.server == server.state);
        try testing.expectEqual(index, db.index);
    }
}

test "server lifecycle - the lazy-free thread frees unlinked values" {
    const server = try Server.init(testing.allocator, testing.io, .{});
    defer server.deinit();

    const db = &server.databases[3];
    try db.set("big", "value", null);
    db.destroyKeyLater("big");
    try testing.expect(!db.data.contains("big"));
    try expect_freed(db, 1);

    // All keys at once, each of which counts
    for ([_][]const u8{ "a", "b", "c" }) |key| try db.set(key, "value", 1);
    db.destroyAll(.later);
    try testing.expectEqual(0, db.data.count());
    try expect_freed(db, 4);
}

test "server lifecycle - SWAPDB moves the keys, which UNLINK still finds" {
    const gpa = testing.allocator;
    const server = try Server.init(gpa, testing.io, .{});
    defer server.deinit();
    const db_0 = &server.databases[0];
    const db_1 = &server.databases[1];
    try db_0.set("zero", "a", null);
    try db_1.set("one", "b", null);

    const reply = try zoltraak.utility_commands.cmdSwapdb(
        gpa,
        &.{ "SWAPDB", "0", "1" },
        db_0,
        &server.pubsub,
        null,
        &server.client_registry,
        1,
        db_0.config,
        2,
        server.databases,
        server.num_databases,
    );
    defer gpa.free(reply);
    try testing.expectEqualStrings("+OK\r\n", reply);

    try testing.expectEqualStrings("b", db_0.get("one").?);
    try testing.expectEqualStrings("a", db_1.get("zero").?);
    try testing.expect(db_0.get("zero") == null);
    try testing.expect(db_1.get("one") == null);

    db_0.destroyKeyLater("one");
    db_1.destroyKeyLater("zero");
    try testing.expectEqual(0, db_0.data.count() + db_1.data.count());
    try expect_freed(db_0, 2);
}

test "server lifecycle - a stop request ends a server that waits for a connection" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    // Close at once: the server goes back to waiting in accept
    (try running.connect()).close(testing.io);

    running.stop_event.set(testing.io);
    try running.expect_stopped();
}

test "server lifecycle - a stop request that comes before the server listens ends it" {
    const server = try Server.init(testing.allocator, testing.io, .{ .port = try running_server.free_port() });
    defer server.deinit();

    var stop_event: Io.Event = .is_set;
    try server.startUntil(&stop_event);
}

test "server lifecycle - a stop request ends a server whose client is idle" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try exchange(client, "*1\r\n$4\r\nPING\r\n", "+PONG\r\n");

    running.stop_event.set(testing.io);
    try running.expect_stopped();
}

test "server lifecycle - a stop request ends a server whose client blocks in BLPOP" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try exchange(client, "*1\r\n$4\r\nPING\r\n", "+PONG\r\n");
    try running_server.write_all(client, "*3\r\n$5\r\nBLPOP\r\n$5\r\nqueue\r\n$1\r\n0\r\n");
    try testing.io.sleep(.fromMilliseconds(50), .awake);

    running.stop_event.set(testing.io);
    try running.expect_stopped();
}

test "server lifecycle - SHUTDOWN ends the server while its client stays connected" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);

    try exchange(client, "*2\r\n$8\r\nSHUTDOWN\r\n$6\r\nNOSAVE\r\n", "+OK\r\n");
    try running.expect_stopped();
}

fn expect_freed(db: *zoltraak.storage.Storage, count: u64) !void {
    for (0..poll_count_max) |_| {
        if (db.server.lazyfree_task.getFreedCount() == count) break;
        try testing.io.sleep(.fromMilliseconds(10), .awake);
    }
    try testing.expectEqual(count, db.server.lazyfree_task.getFreedCount());
    try testing.expectEqual(@as(usize, 0), db.server.lazyfree_task.getPendingCount());
}
