//! FAILOVER: a primary and its replica change places.

const std = @import("std");
const testing = std.testing;
const replicas = @import("replicas.zig");
const streams = @import("stream_helpers.zig");
const write_script = @import("write_script.zig");

const Io = std.Io;
const Node = replicas.Node;

const read_only = "-READONLY You can't write against a read only replica.\r\n";

/// A primary and its replica, which are to change places.
const Pair = struct {
    old: Node,
    new: Node,

    fn start(self: *Pair) !void {
        // Several tasks talk to the servers
        const gpa = std.heap.smp_allocator;
        try self.old.start_with(gpa, null);
        errdefer self.old.stop();
        try self.new.start_with(gpa, self.old.port);
    }

    fn stop(self: *Pair) void {
        self.new.stop();
        self.old.stop();
    }
};

fn expectFailoverState(node: *Node, state: []const u8) !void {
    var buffer: [64]u8 = undefined;
    const line = try std.fmt.bufPrint(&buffer, "master_failover_state:{s}\r\n", .{state});
    try replicas.wait_for_info(node, "replication", line);
}

/// INCR until the server does not take it any more. Returns the last number.
fn count(client: Io.net.Stream) !u64 {
    var last: u64 = 0;
    var buffer: [256]u8 = undefined;
    while (true) {
        try streams.write_all(client, "INCR n\r\n");
        const len = try streams.read_some(client, &buffer);
        if (std.mem.eql(u8, buffer[0..len], read_only)) return last;
        const number = std.mem.trimEnd(u8, buffer[1..len], "\r\n");
        last = try std.fmt.parseInt(u64, number, 10);
    }
}

test "after FAILOVER the replica leads, and no write is lost" {
    var pair: Pair = undefined;
    try pair.start();
    defer pair.stop();
    var clients: [4]Io.net.Stream = undefined;
    var counting: [clients.len]Io.Future(@typeInfo(@TypeOf(count)).@"fn".return_type.?) = undefined;
    for (&clients, &counting) |*client, *task| {
        client.* = try pair.old.connect();
        task.* = try testing.io.concurrent(count, .{client.*});
    }
    defer for (clients) |client| client.close(testing.io);
    try testing.io.sleep(.fromMilliseconds(100), .awake);
    const reader = try pair.old.connect();
    defer reader.close(testing.io);
    try pair.old.run(&.{.{ "FAILOVER", "+OK\r\n" }});

    var last: u64 = 0;
    for (&counting) |*task| last = @max(last, try task.await(testing.io));
    try testing.expect(last > 0);
    var buffer: [64]u8 = undefined;
    const digits = std.fmt.count("{d}", .{last});
    const reply = try std.fmt.bufPrint(&buffer, "${d}\r\n{d}\r\n", .{ digits, last });
    try pair.new.run(&.{ .{ "GET n", reply }, .{ "SET from new", "+OK\r\n" } });
    // The one that led is the replica now, and has got only what came after that
    try pair.old.wait_for(&.{"GET from"}, "$3\r\nnew\r\n");
    try pair.old.run(&.{ .{ "GET n", reply }, .{ "SET a 1", read_only } });
    try replicas.expect_syncs(&pair.new, 0, 1, 0);
    try expectFailoverState(&pair.new, "no-failover");
    // Whoever reads has not even noticed
    try replicas.exchange(reader, "GET from\r\n", "$3\r\nnew\r\n");

    // And back
    const target = try std.fmt.bufPrint(&buffer, "FAILOVER TO 127.0.0.1 {d}", .{pair.old.port});
    try pair.new.run(&.{.{ target, "+OK\r\n" }});
    try pair.new.wait_for(&.{"SET a 1"}, read_only);
    try pair.old.run(&.{.{ "SET from old", "+OK\r\n" }});
    try pair.new.wait_for(&.{"GET from"}, "$3\r\nold\r\n");
    try replicas.expect_same_data(&pair.old, &pair.new);
}

test "a replica that was not named goes on with the new primary" {
    var pair: Pair = undefined;
    try pair.start();
    defer pair.stop();
    var other: Node = undefined;
    try other.start_with(std.heap.smp_allocator, pair.old.port);
    defer other.stop();
    var buffer: [64]u8 = undefined;
    try pair.old.run(&.{ .{ "SET a 1", "+OK\r\n" }, .{ "WAIT 2 0", ":2\r\n" } });
    const target = try std.fmt.bufPrint(&buffer, "FAILOVER TO 127.0.0.1 {d}", .{pair.new.port});
    try pair.old.run(&.{.{ target, "+OK\r\n" }});
    try pair.old.wait_for(&.{"SET a 1"}, read_only);
    try awaitOffset(&other, pair.new.server.repl.previous.?.offset);
    try pair.new.run(&.{.{ "SET b 1", "+OK\r\n" }});

    const other_target = try std.fmt.bufPrint(&buffer, "REPLICAOF 127.0.0.1 {d}", .{pair.new.port});
    try other.run(&.{.{ other_target, "+OK\r\n" }});
    try other.wait_for(&.{"GET b"}, "$1\r\n1\r\n");
    try replicas.expect_same_data(&pair.new, &other);
    try replicas.expect_syncs(&pair.new, 0, 2, 0);
}

fn awaitOffset(node: *Node, offset: i64) !void {
    for (0..1000) |_| {
        {
            node.server.turn.takeUncancelable();
            defer node.server.turn.pass();
            if (node.server.repl.repl_offset == offset) return;
        }
        try testing.io.sleep(.fromMilliseconds(10), .awake);
    }
    return error.OtherOffset;
}

test "replicas of a primary that is gone go on with one of them" {
    const gpa = std.heap.smp_allocator;
    var gone: Node = undefined;
    try gone.start_with(gpa, null);
    var is_gone = false;
    defer if (!is_gone) gone.stop();
    var next: Node = undefined;
    try next.start_with(gpa, gone.port);
    defer next.stop();
    var other: Node = undefined;
    try other.start_with(gpa, gone.port);
    defer other.stop();
    // What was sent last is for another database
    try gone.run(&.{
        .{ "SELECT 3", "+OK\r\n" }, .{ "SET a 1", "+OK\r\n" }, .{ "WAIT 2 0", ":2\r\n" },
    });
    const offset = gone.server.repl.repl_offset;
    try awaitOffset(&next, offset);
    try awaitOffset(&other, offset);
    gone.stop();
    is_gone = true;

    var buffer: [64]u8 = undefined;
    const target = try std.fmt.bufPrint(&buffer, "REPLICAOF 127.0.0.1 {d}", .{next.port});
    try next.run(&.{ .{ "REPLICAOF NO ONE", "+OK\r\n" }, .{ "SET b 1", "+OK\r\n" } });
    try other.run(&.{.{ target, "+OK\r\n" }});
    try other.wait_for(&.{"GET b"}, "$1\r\n1\r\n");
    try next.run(&.{ .{ "SELECT 3", "+OK\r\n" }, .{ "SET c 1", "+OK\r\n" } });
    try other.wait_for(&.{ "SELECT 3", "GET c" }, "$1\r\n1\r\n");
    try replicas.expect_same_data(&next, &other);
    try replicas.expect_syncs(&next, 0, 1, 0);
}

test "FAILOVER holds writes back until the replica has everything, or until it is given up" {
    var pair: Pair = undefined;
    try pair.start();
    defer pair.stop();
    const writer = try pair.old.connect();
    defer writer.close(testing.io);
    for ([_][]const u8{ "FAILOVER", "FAILOVER TIMEOUT 1000" }) |command| {
        // Nothing gets to the replica meanwhile
        pair.new.server.turn.takeUncancelable();
        defer pair.new.server.turn.pass();
        try pair.old.run(&.{
            .{ "SET a 1", "+OK\r\n" },
            .{ command, "+OK\r\n" },
            .{ "FAILOVER", "-ERR FAILOVER already in progress.\r\n" },
            .{ "REPLICAOF NO ONE", "-ERR REPLICAOF not allowed while failing over.\r\n" },
            .{ "GET a", "$1\r\n1\r\n" },
        });
        try expectFailoverState(&pair.old, "waiting-for-sync");
        try streams.write_all(writer, "SET a 2\r\n");
        const has_timeout = std.mem.endsWith(u8, command, "1000");
        if (!has_timeout) try pair.old.run(&.{
            .{ "CLIENT UNPAUSE", "+OK\r\n" },
            .{ "GET a", "$1\r\n1\r\n" },
            .{ "FAILOVER ABORT", "+OK\r\n" },
            .{ "FAILOVER ABORT", "-ERR No failover in progress.\r\n" },
        });
        try replicas.expect_reply(writer, "+OK\r\n");
        try expectFailoverState(&pair.old, "no-failover");
    }
    // It is a replica as before. Whoever has written last has to ask, as WAIT is about that only
    try streams.write_all(writer, "WAIT 1 0\r\n");
    try replicas.expect_reply(writer, ":1\r\n");
    try pair.new.run(&.{ .{ "GET a", "$1\r\n2\r\n" }, .{ "SET a 3", read_only } });
    try replicas.expect_syncs(&pair.old, 1, 0, 0);
}

test "FAILOVER with FORCE does not wait longer than that" {
    var pair: Pair = undefined;
    try pair.start();
    defer pair.stop();
    var buffer: [64]u8 = undefined;
    {
        pair.new.server.turn.takeUncancelable();
        defer pair.new.server.turn.pass();
        const format = "FAILOVER TO 127.0.0.1 {d} FORCE TIMEOUT 50";
        try pair.old.run(&.{
            .{ "SET a lost", "+OK\r\n" },
            .{ try std.fmt.bufPrint(&buffer, format, .{pair.new.port}), "+OK\r\n" },
        });
        try expectFailoverState(&pair.old, "failover-in-progress");
    }
    // Whether it has got the last write by then nobody knows. Both have the same in the end
    try pair.old.wait_for(&.{"SET a 1"}, read_only);
    try pair.new.run(&.{.{ "SET b 1", "+OK\r\n" }});
    try pair.old.wait_for(&.{"GET b"}, "$1\r\n1\r\n");
    try replicas.expect_same_data(&pair.new, &pair.old);
}

test "a server that nobody takes over from goes on as before" {
    var pair: Pair = undefined;
    try pair.start();
    defer pair.stop();
    // The old primary has no password for the replica
    try pair.new.run(&.{.{ "CONFIG SET requirepass secret", "+OK\r\n" }});
    try pair.old.run(&.{.{ "FAILOVER", "+OK\r\n" }});
    try expectFailoverState(&pair.old, "no-failover");
    try pair.old.run(&.{ .{ "SET a 1", "+OK\r\n" }, .{ "WAIT 1 0", ":1\r\n" } });
    try pair.new.run(&.{.{ "AUTH secret", "+OK\r\n" }});
    try replicas.expect_syncs(&pair.old, 1, 0, 0);
}

test "a replica whose answer gets lost leads all the same" {
    const gpa = std.heap.smp_allocator;
    var node: Node = undefined;
    try node.start_with(gpa, null);
    defer node.stop();
    const address = try Io.net.IpAddress.parse("127.0.0.1", 0);
    var listener = try address.listen(testing.io, .{});
    defer listener.deinit(testing.io);

    // A replica that this test writes itself
    const replica = try node.connect();
    defer replica.close(testing.io);
    var buffer: [256]u8 = undefined;
    const port = listener.socket.address.getPort();
    const hello = "REPLCONF listening-port {d}\r\nPSYNC ? -1\r\n";
    try streams.write_all(replica, try std.fmt.bufPrint(&buffer, hello, .{port}));
    try node.wait_for(&.{"WAIT 1 1"}, ":1\r\n");
    try node.run(&.{.{ "FAILOVER", "+OK\r\n" }});
    const writer = try node.connect();
    defer writer.close(testing.io);
    try streams.write_all(writer, "SET a 1\r\n");
    const offset = node.server.repl.repl_offset;
    const replid = node.server.repl.replid;
    const ack = try std.fmt.bufPrint(&buffer, "REPLCONF ACK {d}\r\n", .{offset});
    try streams.write_all(replica, ack);

    const psync = "PSYNC {s} {d} FAILOVER";
    const asked = try std.fmt.bufPrint(&buffer, psync, .{ &replid, offset + 1 });
    const lost = try replicas.ScriptedLink.accept(&listener, node.port, asked);
    lost.stream.close(testing.io);
    const link = try replicas.ScriptedLink.accept(&listener, node.port, asked);
    defer link.stream.close(testing.io);
    try expectFailoverState(&node, "failover-in-progress");
    try streams.write_all(link.stream, "-ERR PSYNC FAILOVER can't be sent to a master.\r\n");
    var request_buf: [256]u8 = undefined;
    const again = try write_script.encode(&request_buf, asked[0 .. asked.len - " FAILOVER".len]);
    try replicas.expect_reply(link.stream, again);
    const id: [40]u8 = @splat('b');
    try streams.write_all(link.stream, "+CONTINUE " ++ id ++ "\r\nSELECT 0\r\nSET a 2\r\n");
    try replicas.expect_reply(writer, read_only);
    try node.wait_for(&.{"GET a"}, "$1\r\n2\r\n");
}

test "FAILOVER says what is wrong" {
    var pair: Pair = undefined;
    try pair.start();
    defer pair.stop();
    try pair.old.run(&.{
        .{ "FAILOVER TO 127.0.0.1 1", "-ERR FAILOVER target HOST and PORT is not a replica.\r\n" },
        .{
            "FAILOVER FORCE",
            "-ERR FAILOVER with force option requires both a timeout and target HOST and IP.\r\n",
        },
    });
    const replica_message = "-ERR FAILOVER is not valid when server is a replica.\r\n";
    try pair.new.run(&.{.{ "FAILOVER", replica_message }});
}

test "a replica leads only if a Zoltraak asks for it that has the same data" {
    var pair: Pair = undefined;
    try pair.start();
    defer pair.stop();
    const not_same = "-ERR PSYNC FAILOVER replid must match my replid.\r\n";
    var buffer: [128]u8 = undefined;
    const format = "PSYNC {s} 1 FAILOVER";
    const asks = try std.fmt.bufPrint(&buffer, format, .{&pair.old.server.repl.replid});
    const others: [40]u8 = @splat('a');
    try pair.new.run(&.{
        // A Redis could not follow this server
        .{ asks, "-ERR PSYNC FAILOVER is only possible between two Zoltraaks.\r\n" },
        .{ "REPLCONF capa eof capa zoltraak", "+OK\r\n" },
        .{ "PSYNC " ++ others ++ " 1 FAILOVER", not_same },
        .{ "SET a 1", read_only },
    });
    try pair.old.run(&.{
        .{ "REPLCONF capa zoltraak", "+OK\r\n" },
        .{ asks, "-ERR PSYNC FAILOVER can't be sent to a master.\r\n" },
    });
}
