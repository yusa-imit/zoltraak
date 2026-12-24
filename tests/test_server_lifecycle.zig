//! Server start-up and tear-down: every database owns a background lazy-free thread that keeps
//! the address of its `Storage`, so the server has to build, swap and destroy the databases in
//! place, and a stop request has to reach a server that is waiting for a client.

const std = @import("std");
const testing = std.testing;
const zoltraak = @import("zoltraak");

const Io = std.Io;
const Server = zoltraak.server.Server;

/// Upper bound on 10 ms polls while waiting for a background thread or for the server to listen.
const poll_count_max = 500;

/// How long a server may take to stop. Reached only when it never would.
const stop_timeout: Io.Timeout = .{ .duration = .{ .raw = .fromSeconds(20), .clock = .awake } };

/// The cluster bus port is the port plus 10000 and has to fit in a u16.
const port_max = std.math.maxInt(u16) - 10_000;

test "server lifecycle - deinit joins the background threads of every database" {
    const server = try Server.init(testing.allocator, testing.io, .{});
    defer server.deinit();

    try testing.expectEqual(@as(usize, 16), server.databases.len);
    for (server.databases) |*db| {
        try testing.expect(db.lazyfree_task.running.load(.acquire));
        try testing.expect(db.module_store.storage.? == db);
    }
}

test "server lifecycle - the lazy-free thread of a database frees unlinked values" {
    const server = try Server.init(testing.allocator, testing.io, .{});
    defer server.deinit();

    const db = &server.databases[3];
    try db.set("big", "value", null);
    try testing.expectEqual(@as(usize, 1), try db.unlinkAsync(&.{"big"}));
    try expect_freed(db, 1);
}

test "server lifecycle - SWAPDB moves the keys and leaves the background threads in place" {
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

    for ([_]*zoltraak.storage.Storage{ db_0, db_1 }) |db| {
        try testing.expect(db.module_store.storage.? == db);
        const key = if (db == db_0) "one" else "zero";
        try testing.expectEqual(@as(usize, 1), try db.unlinkAsync(&.{key}));
        try expect_freed(db, 1);
    }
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
    const server = try Server.init(testing.allocator, testing.io, .{ .port = try free_port() });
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
    try write_all(client, "*3\r\n$5\r\nBLPOP\r\n$5\r\nqueue\r\n$1\r\n0\r\n");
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

/// A server that serves on a task of its own, the way `main` runs it.
const Running = struct {
    server: *Server,
    port: u16,
    stop_event: Io.Event,
    stopped: Io.Event,
    serving: Io.Future(anyerror!void),

    /// `self` must not move until `deinit`: the serving task keeps its address.
    fn start(self: *Running) !void {
        const port = try free_port();
        const server = try Server.init(testing.allocator, testing.io, .{ .port = port });
        errdefer server.deinit();
        self.* = .{
            .server = server,
            .port = port,
            .stop_event = .unset,
            .stopped = .unset,
            .serving = undefined,
        };
        self.serving = try testing.io.concurrent(serve, .{self});
    }

    fn serve(self: *Running) anyerror!void {
        defer self.stopped.set(testing.io);
        return self.server.startUntil(&self.stop_event);
    }

    fn deinit(self: *Running) void {
        self.stop_event.set(testing.io);
        self.serving.await(testing.io) catch {};
        self.server.deinit();
    }

    fn connect(self: *Running) !Io.net.Stream {
        const address: Io.net.IpAddress = .{ .ip4 = .loopback(self.port) };
        for (0..poll_count_max) |_| {
            return address.connect(testing.io, .{ .mode = .stream }) catch |err| switch (err) {
                error.ConnectionRefused => {
                    try testing.io.sleep(.fromMilliseconds(10), .awake);
                    continue;
                },
                else => return err,
            };
        }
        return error.ServerNotListening;
    }

    fn expect_stopped(self: *Running) !void {
        self.stopped.waitTimeout(testing.io, stop_timeout) catch |err| switch (err) {
            // `deinit` would wait forever as well, so end the test process here
            error.Timeout => @panic("the server did not stop"),
            error.Canceled => return err,
        };
        try self.serving.await(testing.io);
    }
};

fn expect_freed(db: *zoltraak.storage.Storage, count: u64) !void {
    for (0..poll_count_max) |_| {
        if (db.lazyfree_task.getFreedCount() == count) break;
        try testing.io.sleep(.fromMilliseconds(10), .awake);
    }
    try testing.expectEqual(count, db.lazyfree_task.getFreedCount());
    try testing.expectEqual(@as(usize, 0), db.lazyfree_task.getPendingCount());
}

fn free_port() !u16 {
    for (0..poll_count_max) |_| {
        const address: Io.net.IpAddress = .{ .ip4 = .loopback(0) };
        var listener = try address.listen(testing.io, .{});
        defer listener.deinit(testing.io);
        const port = listener.socket.address.getPort();
        if (port <= port_max) return port;
    }
    return error.NoFreePort;
}

fn write_all(client: Io.net.Stream, bytes: []const u8) !void {
    var writer = client.writer(testing.io, &.{});
    try writer.interface.writeAll(bytes);
}

fn exchange(client: Io.net.Stream, request: []const u8, reply_expected: []const u8) !void {
    try write_all(client, request);
    var buffer: [64]u8 = undefined;
    var reader = client.reader(testing.io, &buffer);
    const reply = try reader.interface.take(reply_expected.len);
    try testing.expectEqualStrings(reply_expected, reply);
}
