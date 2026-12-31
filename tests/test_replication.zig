//! Replication between two real servers over TCP: a replica takes over the data of its primary
//! and then follows it, and the primary keeps the connection of the replica apart from those of
//! its clients.

const std = @import("std");
const testing = std.testing;
const stored_data = @import("stored_data.zig");
const running_server = @import("running_server.zig");
const streams = @import("stream_helpers.zig");
const write_script = @import("write_script.zig");
const zoltraak = @import("zoltraak");

const Io = std.Io;
const Persistence = zoltraak.persistence.Persistence;
const Server = zoltraak.server.Server;

/// Upper bound on 10 ms polls while waiting for a server to listen or for a replica to catch up.
const poll_count_max = 1000;

test "a new replica holds every database of its primary" {
    var primary: Node = undefined;
    try primary.start(null);
    defer primary.stop();
    const load = "FUNCTION LOAD #!lua^name=a|redis.register_function('one',function()end)";
    try primary.run(&.{
        .{ "SET zero a", "+OK\r\n" },
        .{ "SELECT 3", "+OK\r\n" },
        .{ "RPUSH three b c", ":2\r\n" },
        .{ load, "$1\r\na\r\n" },
    });

    var replica: Node = undefined;
    try replica.start(primary.port);
    defer replica.stop();
    try replica.run(&.{
        .{ "GET zero", "$1\r\na\r\n" },
        .{ "GET three", "$-1\r\n" },
        .{ "SELECT 3", "+OK\r\n" },
        .{ "LRANGE three 0 -1", "*2\r\n$1\r\nb\r\n$1\r\nc\r\n" },
        .{ "FCALL one 0", "-READONLY You can't write against a read only replica.\r\n" },
        .{ "FUNCTION DELETE a", "-READONLY You can't write against a read only replica.\r\n" },
    });
}

test "a replica applies the writes of its primary, and the clients of the primary see none" {
    var primary: Node = undefined;
    try primary.start(null);
    defer primary.stop();
    var replica: Node = undefined;
    try replica.start(primary.port);
    defer replica.stop();
    // The replica's own password must not lock out its primary
    try replica.run(&.{.{ "CONFIG SET requirepass secret", "+OK\r\n" }});

    try primary.run(&.{
        .{ "SET s value", "+OK\r\n" },
        .{ "SELECT 2", "+OK\r\n" },
        .{ "SET s other", "+OK\r\n" },
        .{ "RPUSH l a b c", ":3\r\n" },
        .{ "INCR l", "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n" },
        .{ "SELECT 0", "+OK\r\n" },
        .{ "MULTI", "+OK\r\n" },
        .{ "INCR n", "+QUEUED\r\n" },
        .{ "INCR n", "+QUEUED\r\n" },
        .{ "EXEC", "*2\r\n:1\r\n:2\r\n" },
        .{ "EVAL redis.call('SELECT',5)redis.call('INCR',KEYS[1]) 1 n", "$-1\r\n" },
        .{ "SET last 1", "+OK\r\n" },
    });

    try replica.wait_for(&.{ "AUTH secret", "GET last" }, "$1\r\n1\r\n");
    try replica.run(&.{
        .{ "AUTH secret", "+OK\r\n" },
        .{ "GET s", "$5\r\nvalue\r\n" },
        .{ "GET n", "$1\r\n2\r\n" },
        .{ "SELECT 2", "+OK\r\n" },
        .{ "GET s", "$5\r\nother\r\n" },
        .{ "LRANGE l 0 -1", "*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n" },
        .{ "SELECT 5", "+OK\r\n" },
        .{ "GET n", "$1\r\n1\r\n" },
        .{ "SET s mine", "-READONLY You can't write against a read only replica.\r\n" },
    });
}

test "every write command has the same result on a replica" {
    // Not the testing allocator: some commands leak, which this test is not about
    const gpa = std.heap.smp_allocator;
    var primary: Node = undefined;
    try primary.start_with(gpa, null);
    defer primary.stop();
    var replica: Node = undefined;
    try replica.start_with(gpa, primary.port);
    defer replica.stop();
    const client = try primary.connect();
    {
        defer client.close(testing.io);
        var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
        defer arena_state.deinit();
        // Let the replica run them all later, which must make no difference
        replica.server.turn.takeUncancelable();
        defer replica.server.turn.pass();
        var lines: write_script.DataLines = .{};
        while (lines.next()) |line| {
            const reply = try stored_data.send(client, arena_state.allocator(), line);
            try testing.expect(reply != .error_string);
            _ = arena_state.reset(.retain_capacity);
        }
    }
    try primary.run(&.{.{ "SET last 1", "+OK\r\n" }});
    try replica.wait_for(&.{"GET last"}, "$1\r\n1\r\n");

    try expect_same_data(&primary, &replica);
}

test "a blocking command that ran on the primary does not block its replica" {
    const gpa = testing.allocator;
    var primary: Node = undefined;
    try primary.start_with(gpa, null);
    defer primary.stop();
    var replica: Node = undefined;
    try replica.start_with(gpa, primary.port);
    defer replica.stop();

    try primary.run(&.{
        .{ "RPUSH l a b", ":2\r\n" },
        .{ "BLPOP l 0", "*2\r\n$1\r\nl\r\n$1\r\na\r\n" },
        .{ "BLPOP nothing 0.1", "*-1\r\n" },
        .{ "BLMPOP 0 1 l LEFT", "*2\r\n$1\r\nl\r\n*1\r\n$1\r\nb\r\n" },
        .{ "SET last 1", "+OK\r\n" },
    });
    // The replica has lost an element that its primary had, so BLPOP finds nothing there
    try primary.run(&.{.{ "RPUSH l c", ":1\r\n" }});
    try replica.wait_for(&.{"LLEN l"}, ":1\r\n");
    {
        replica.server.turn.takeUncancelable();
        defer replica.server.turn.pass();
        replica.server.databases[0].destroyKey("l");
    }
    try primary.run(&.{
        .{ "BLPOP l 0", "*2\r\n$1\r\nl\r\n$1\r\nc\r\n" },
        .{ "SET last 2", "+OK\r\n" },
    });
    try replica.wait_for(&.{"GET last"}, "$1\r\n2\r\n");
    try replica.run(&.{.{ "EXISTS l", ":0\r\n" }});
}

test "a replica follows a stream that arrives in pieces of any size" {
    var primary: Node = undefined;
    try primary.start(null);
    defer primary.stop();
    var replica: Node = undefined;
    try replica.start(primary.port);
    defer replica.stop();

    // Far more than one read holds, so that some commands arrive in two parts. Meanwhile a
    // client keeps the replica busy; it can connect once the handshake is over.
    const reader = try replica.connect();
    const client = try primary.connect();
    const value: [3000]u8 = @splat('v');
    var request_buf: [4096]u8 = undefined;
    for (0..200) |i| {
        const key = i % 7;
        const request = try std.fmt.bufPrint(
            &request_buf,
            "*3\r\n$6\r\nAPPEND\r\n$1\r\n{d}\r\n${d}\r\n{s}\r\n",
            .{ key, value.len, value },
        );
        const reply_expected = i / 7 * value.len + value.len;
        var reply_buf: [32]u8 = undefined;
        try exchange(client, request, try std.fmt.bufPrint(&reply_buf, ":{d}\r\n", .{reply_expected}));
        const change = try write_script.encode(&request_buf, "CONFIG SET maxclients 100");
        try exchange(reader, change, "+OK\r\n");
        const unknown = "-ERR unknown command 'SETNAME', with args beginning with: \r\n";
        try exchange(reader, try write_script.encode(&request_buf, "SETNAME"), unknown);
    }
    reader.close(testing.io);
    client.close(testing.io);

    // The last command appends to key 3 for the 29th time
    try replica.wait_for(&.{"STRLEN 3"}, ":87000\r\n");
    try replica.run(&.{ .{ "STRLEN 0", ":87000\r\n" }, .{ "STRLEN 4", ":84000\r\n" } });
}

test "a client that blocks on a replica gets what the primary sends" {
    var primary: Node = undefined;
    try primary.start(null);
    defer primary.stop();
    var replica: Node = undefined;
    try replica.start(primary.port);
    defer replica.stop();

    const client = try replica.connect();
    defer client.close(testing.io);
    var request_buf: [128]u8 = undefined;
    const request = try write_script.encode(&request_buf, "XREAD BLOCK 0 STREAMS x 0-0");
    try streams.write_all(client, request);
    try testing.io.sleep(.fromMilliseconds(50), .awake);
    try primary.run(&.{.{ "XADD x 1-1 field value", "$3\r\n1-1\r\n" }});
    try expect_reply(client, "*1\r\n*2\r\n$1\r\nx\r\n*1\r\n*2\r\n$3\r\n1-1\r\n" ++
        "*2\r\n$5\r\nfield\r\n$5\r\nvalue\r\n");
}

test "a client that listens at a replica gets what is published at the primary" {
    var primary: Node = undefined;
    try primary.start(null);
    defer primary.stop();
    var replica: Node = undefined;
    try replica.start(primary.port);
    defer replica.stop();
    const listener = try replica.connect();
    defer listener.close(testing.io);
    try exchange(listener, "SUBSCRIBE x\r\n", "*3\r\n$9\r\nsubscribe\r\n$1\r\nx\r\n:1\r\n");
    try exchange(listener, "SSUBSCRIBE x\r\n", "*3\r\n$10\r\nssubscribe\r\n$1\r\nx\r\n:1\r\n");
    try primary.run(&.{
        .{ "PUBLISH x one", ":0\r\n" },
        .{ "MULTI", "+OK\r\n" },
        .{ "SPUBLISH x two", "+QUEUED\r\n" },
        .{ "EXEC", "*1\r\n:0\r\n" },
    });
    try expect_reply(listener, "*3\r\n$7\r\nmessage\r\n$1\r\nx\r\n$3\r\none\r\n" ++
        "*3\r\n$8\r\nsmessage\r\n$1\r\nx\r\n$3\r\ntwo\r\n");
}

test "REPLICAOF replaces the data, moves to another primary, and NO ONE ends it" {
    var first: Node = undefined;
    try first.start(null);
    defer first.stop();
    var second: Node = undefined;
    try second.start(null);
    defer second.stop();
    var replica: Node = undefined;
    try replica.start(null);
    defer replica.stop();
    try first.run(&.{.{ "SET from first", "+OK\r\n" }});
    try second.run(&.{.{ "SET from second", "+OK\r\n" }});
    try replica.run(&.{ .{ "SET own 1", "+OK\r\n" }, .{ "SELECT 1", "+OK\r\n" }, .{ "SET own 1", "+OK\r\n" } });

    var command_buf: [64]u8 = undefined;
    for ([_]*Node{ &first, &second }, [_][]const u8{ "first", "second" }) |primary, name| {
        const replicaof = try std.fmt.bufPrint(&command_buf, "REPLICAOF 127.0.0.1 {d}", .{primary.port});
        try replica.run(&.{.{ replicaof, "+OK\r\n" }});
        try replica.wait_for_link(true);
        try replica.run(&.{
            .{ replicaof, "+OK Already connected to specified master\r\n" },
            .{ "GET own", "$-1\r\n" },
            .{ "SELECT 1", "+OK\r\n" },
            .{ "GET own", "$-1\r\n" },
        });
        var reply_buf: [32]u8 = undefined;
        const reply = try std.fmt.bufPrint(&reply_buf, "${d}\r\n{s}\r\n", .{ name.len, name });
        try replica.run(&.{.{ "GET from", reply }});
        try primary.run(&.{.{ "SET after 1", "+OK\r\n" }});
        try replica.wait_for(&.{"GET after"}, "$1\r\n1\r\n");
    }

    // Only the second primary counts now, and after NO ONE not even that
    try first.run(&.{ .{ "SET from old", "+OK\r\n" }, .{ "SET from old", "+OK\r\n" } });
    try replica.run(&.{ .{ "GET from", "$6\r\nsecond\r\n" }, .{ "REPLICAOF NO ONE", "+OK\r\n" }, .{ "SET from me", "+OK\r\n" } });
    try second.run(&.{ .{ "SET from old", "+OK\r\n" }, .{ "SET from old", "+OK\r\n" } });
    try replica.run(&.{.{ "GET from", "$2\r\nme\r\n" }});
    for ([_]*Node{ &first, &second }) |primary| {
        try primary.wait_for(&.{"WAIT 0 0"}, ":0\r\n");
    }
}

test "a client that PSYNC turns away is not registered as a replica" {
    var primary: Node = undefined;
    try primary.start(null);
    defer primary.stop();
    try primary.run(&.{.{ "CONFIG SET requirepass secret", "+OK\r\n" }});
    try primary.run(&.{.{ "PSYNC ? -1", "-NOAUTH Authentication required.\r\n" }});
    try primary.run(&.{ .{ "AUTH secret", "+OK\r\n" }, .{ "SET s 1", "+OK\r\n" }, .{ "GET s", "$1\r\n1\r\n" } });
    try testing.expectEqual(@as(usize, 0), primary.server.repl.replicas.items.len);
}

test "a replica gives up what has expired once its primary has" {
    var primary: Node = undefined;
    try primary.start(null);
    defer primary.stop();
    var replica: Node = undefined;
    try replica.start(primary.port);
    defer replica.stop();
    try primary.run(&.{
        .{ "SET stays 1", "+OK\r\n" },
        .{ "SET a 1 PX 300", "+OK\r\n" },
        .{ "SET b 1 PX 300", "+OK\r\n" },
        .{ "HSETEX c PX 300 FIELDS 1 f v", ":1\r\n" },
    });
    // DBSIZE looks at no key, so nobody asks for the others
    try replica.wait_for(&.{"DBSIZE"}, ":4\r\n");
    try replica.wait_for(&.{"DBSIZE"}, ":1\r\n");
    try primary.run(&.{.{ "DBSIZE", ":1\r\n" }});
}

test "keys go from a replica when they have to go from its primary, and only then" {
    var primary: Node = undefined;
    try primary.start(null);
    defer primary.stop();
    var replica: Node = undefined;
    try replica.start(primary.port);
    defer replica.stop();
    try primary.run(&.{ .{ "SET a 1", "+OK\r\n" }, .{ "SET b 1", "+OK\r\n" } });
    try replica.wait_for(&.{"DBSIZE"}, ":2\r\n");
    const policy = "CONFIG SET maxmemory-policy allkeys-lru maxmemory 1";
    try replica.run(&.{ .{ policy, "+OK\r\n" }, .{ "GET a", "$1\r\n1\r\n" } });
    // It takes what its primary sends, too
    try primary.run(&.{.{ "SET c 1", "+OK\r\n" }});
    try replica.wait_for(&.{"DBSIZE"}, ":3\r\n");
    try primary.run(&.{ .{ policy, "+OK\r\n" }, .{ "PING", "+PONG\r\n" } });
    try replica.wait_for(&.{"DBSIZE"}, ":0\r\n");
}

test "a replica keeps its data and goes on serving when the primary stops" {
    var primary: Node = undefined;
    try primary.start(null);
    var primary_runs = true;
    defer if (primary_runs) primary.stop();
    try primary.run(&.{.{ "SET s 1", "+OK\r\n" }});
    var replica: Node = undefined;
    try replica.start(primary.port);
    defer replica.stop();
    try replica.run(&.{.{ "GET s", "$1\r\n1\r\n" }});

    primary.stop();
    primary_runs = false;
    try replica.wait_for_link(false);
    try replica.run(&.{.{ "GET s", "$1\r\n1\r\n" }});
}

test "others go on while a new replica gets its data, which misses nothing" {
    var primary: Node = undefined;
    try primary.start(null);
    defer primary.stop();
    try primary.run(&.{.{ "DEBUG POPULATE 10000 key 100", "+OK\r\n" }});
    const client = try primary.connect();
    defer client.close(testing.io);
    var is_over: std.atomic.Value(bool) = .init(false);
    var writing = try testing.io.concurrent(write_batches, .{ client, &is_over });
    var replicas: [2]Node = undefined;
    for (&replicas, 0..) |*replica, index| {
        errdefer for (replicas[0..index]) |*other| other.stop();
        try replica.start(primary.port);
    }
    defer for (&replicas) |*replica| replica.stop();

    // Such a replica is gone before it has got anything
    for (0..5) |_| {
        const other = try primary.connect();
        defer other.close(testing.io);
        try streams.write_all(other, "PING\r\nPSYNC ? -1\r\n");
    }
    is_over.store(true, .monotonic);
    try testing.expect(try writing.await(testing.io) > 0);
    try exchange(client, "SET last 1\r\nWAIT 2 0\r\n", "+OK\r\n:2\r\n");
    for (&replicas) |*replica| try expect_same_data(&primary, replica);
}

/// Returns how many there were.
fn write_batches(client: Io.net.Stream, is_over: *const std.atomic.Value(bool)) !u32 {
    var count: u32 = 0;
    while (!is_over.load(.monotonic)) : (count += 1) try write_batch(client, count);
    return count;
}

test "a replica links again when it has lost its primary, and misses nothing" {
    var primary: Node = undefined;
    try primary.start(null);
    defer primary.stop();
    var replica: Node = undefined;
    try replica.start(primary.port);
    defer replica.stop();

    const client = try primary.connect();
    defer client.close(testing.io);
    var batches_count: u32 = 0;
    for (0..3) |_| {
        while (!replica.link_is_up()) : (batches_count += 1) try write_batch(client, batches_count);
        for (0..10) |_| {
            try write_batch(client, batches_count);
            batches_count += 1;
        }
        const syncs_count = primary.syncs_count();
        {
            // Commands are on their way now
            primary.server.turn.takeUncancelable();
            defer primary.server.turn.pass();
            try testing.expectEqual(1, primary.server.repl.replicas.items.len);
            primary.server.repl.dropReplicas();
        }
        try primary.wait_for_more_syncs(syncs_count);
    }
    var reply_buf: [32]u8 = undefined;
    const sum = batches_count * batch_len;
    const reply = try std.fmt.bufPrint(&reply_buf, "${d}\r\n{d}\r\n:1\r\n", .{
        std.fmt.count("{d}", .{sum}), sum,
    });
    try exchange(client, "SET last 1\r\nWAIT 1 0\r\n", "+OK\r\n:1\r\n");
    try exchange(client, "GET sum\r\nWAIT 1 0\r\n", reply);
    try expect_same_data(&primary, &replica);
}

test "WAIT counts the replicas that have the writes of the client" {
    var primary: Node = undefined;
    try primary.start(null);
    defer primary.stop();
    try primary.run(&.{
        .{ "WAIT 0 0", ":0\r\n" },
        .{ "WAIT 1 20", ":0\r\n" },
    });
    var replica: Node = undefined;
    try replica.start(primary.port);
    var replica_runs = true;
    defer if (replica_runs) replica.stop();
    try primary.run(&.{
        .{ "SET s 1", "+OK\r\n" },
        .{ "WAIT 1 0", ":1\r\n" },
        .{ "WAIT 2 20", ":1\r\n" },
    });
    try replica.run(&.{.{ "GET s", "$1\r\n1\r\n" }});
    {
        // Nothing gets to the replica meanwhile
        replica.server.turn.takeUncancelable();
        defer replica.server.turn.pass();
        try primary.run(&.{ .{ "SET s 2", "+OK\r\n" }, .{ "WAIT 1 20", ":0\r\n" } });
    }
    try primary.run(&.{ .{ "INCR s", ":3\r\n" }, .{ "WAIT 1 0", ":1\r\n" } });

    replica.stop();
    replica_runs = false;
    // The primary notices without a write
    try primary.wait_for(&.{"WAIT 0 0"}, ":0\r\n");
}

test "ROLE names the replicas of a primary, and the primary of a replica" {
    var primary: Node = undefined;
    try primary.start(null);
    defer primary.stop();
    var replica: Node = undefined;
    try replica.start(primary.port);
    defer replica.stop();
    try primary.run(&.{ .{ "SET s 1", "+OK\r\n" }, .{ "WAIT 1 0", ":1\r\n" } });

    const offset = primary.server.repl.repl_offset;
    var buffer: [256]u8 = undefined;
    const master = "*3\r\n$6\r\nmaster\r\n:{0d}\r\n*1\r\n*3\r\n$9\r\n127.0.0.1\r\n" ++
        "${2d}\r\n{1d}\r\n${3d}\r\n{0d}\r\n";
    try primary.wait_for(&.{"ROLE"}, try std.fmt.bufPrint(&buffer, master, .{
        offset, replica.port, std.fmt.count("{d}", .{replica.port}), std.fmt.count("{d}", .{offset}),
    }));
    const slave = "*5\r\n$5\r\nslave\r\n$9\r\n127.0.0.1\r\n:{d}\r\n$9\r\nconnected\r\n:{d}\r\n";
    const role = try std.fmt.bufPrint(&buffer, slave, .{ primary.port, offset });
    try replica.wait_for(&.{"ROLE"}, role);
    try replica.run(&.{.{ "WAIT 0 0", "-ERR WAIT cannot be used with replica instances. " ++
        "Writes to a replica are not possible.\r\n" }});
}

test "min-replicas-to-write refuses writes while fewer replicas keep up" {
    var primary: Node = undefined;
    try primary.start(null);
    defer primary.stop();
    const refusal = "-NOREPLICAS Not enough good replicas to write.";
    const line = refusal ++ "\r\n";
    const discarded = "-EXECABORT Transaction discarded because of";
    const client = try primary.connect();
    defer client.close(testing.io);
    try exchange(client, "SET s 1\r\nMULTI\r\nINCR s\r\n", "+OK\r\n+OK\r\n+QUEUED\r\n");
    const setting = "*2\r\n$21\r\nmin-replicas-to-write\r\n$1\r\n1\r\n";
    try primary.run(&.{
        .{ "CONFIG SET min-slaves-to-write 1", "+OK\r\n" },
        .{ "CONFIG GET min-replicas-to-write", setting },
        .{ "SET s 2", line },
        .{ "FLUSHALL", line },
        .{ "GET s", "$1\r\n1\r\n" },
        .{ "PUBLISH news a", ":0\r\n" },
        .{ "EVAL return^redis.pcall('SET','s','2') 0", line },
        .{ "EVAL return^redis.call('GET','s') 0", "$1\r\n1\r\n" },
        .{ "EVAL #!lua|return^1 0", line },
        .{ "EVAL #!lua^flags=no-writes|return^1 0", ":1\r\n" },
        .{ "MULTI", "+OK\r\n" },
        .{ "SET s 2", line },
        .{ "EXEC", discarded ++ " previous errors.\r\n" },
    });
    try exchange(client, "EXEC\r\n", discarded ++ ": " ++ refusal[1..] ++ "\r\n");

    var replica: Node = undefined;
    try replica.start(primary.port);
    defer replica.stop();
    try primary.wait_for(&.{"SET s 2"}, "+OK\r\n");
    // What the replica does not have it need not say either: it only takes what its primary sends
    try replica.run(&.{.{ "CONFIG SET min-replicas-to-write 1", "+OK\r\n" }});
    try primary.run(&.{ .{ "INCR s", ":3\r\n" }, .{ "WAIT 1 0", ":1\r\n" } });
    try replica.wait_for(&.{"GET s"}, "$1\r\n3\r\n");
    try primary.run(&.{.{ "CONFIG SET min-replicas-max-lag 1", "+OK\r\n" }});
    {
        // It says nothing meanwhile
        replica.server.turn.takeUncancelable();
        defer replica.server.turn.pass();
        try primary.wait_for(&.{"SET s 4"}, line);
        try primary.run(&.{
            .{ "CONFIG SET min-replicas-max-lag 0", "+OK\r\n" },
            .{ "SET s 4", "+OK\r\n" },
            .{ "CONFIG SET min-replicas-max-lag 1", "+OK\r\n" },
        });
    }
    try primary.wait_for(&.{"SET s 5"}, "+OK\r\n");
}

test "REPLICAOF with a primary that does not answer holds up nobody" {
    const address = try Io.net.IpAddress.parse("127.0.0.1", 0);
    var silent = try address.listen(testing.io, .{});
    defer silent.deinit(testing.io);
    var node: Node = undefined;
    try node.start(null);
    defer node.stop();
    try node.run(&.{.{ "SET s 1", "+OK\r\n" }});

    const blocked = try node.connect();
    defer blocked.close(testing.io);
    try streams.write_all(blocked, "BLPOP l 0\r\n");
    try node.wait_for_blocked_client();

    var command_buf: [64]u8 = undefined;
    const port = silent.socket.address.getPort();
    const replicaof = try std.fmt.bufPrint(&command_buf, "REPLICAOF localhost {d}", .{port});
    try node.run(&.{ .{ replicaof, "+OK\r\n" }, .{ "GET s", "$1\r\n1\r\n" } });
    // An element that comes from the primary must not go to it
    try expect_reply(blocked, "-UNBLOCKED force unblock from blocking operation, " ++
        "instance state changed (master -> replica?)\r\n");
    const link = try silent.accept(testing.io);
    defer link.close(testing.io);
    try expect_reply(link, "*1\r\n$4\r\nPING\r\n");
    try node.run(&.{
        .{ "GET s", "$1\r\n1\r\n" },
        .{ "SET s 2", "-READONLY You can't write against a read only replica.\r\n" },
        .{ "PSYNC ? -1", "-NOMASTERLINK Can't SYNC, a replica passes nothing on\r\n" },
        .{ "REPLICAOF NO ONE", "+OK\r\n" },
        .{ "SET s 2", "+OK\r\n" },
    });
}

test "primary and replica give each other up when one says nothing any more" {
    var primary: Node = undefined;
    try primary.start(null);
    defer primary.stop();
    try primary.run(&.{.{ "CONFIG SET repl-timeout 1 repl-ping-replica-period 60", "+OK\r\n" }});
    const silent = try primary.connect();
    defer silent.close(testing.io);
    try streams.write_all(silent, "PSYNC ? -1\r\nREPLCONF ACK 0\r\n");
    try primary.wait_for(&.{"WAIT 0 0"}, ":1\r\n");

    var replica: Node = undefined;
    try replica.start(null);
    defer replica.stop();
    var command_buf: [64]u8 = undefined;
    const format = "REPLICAOF 127.0.0.1 {d}";
    const replicaof = try std.fmt.bufPrint(&command_buf, format, .{primary.port});
    try replica.run(&.{ .{ "CONFIG SET repl-timeout 1", "+OK\r\n" }, .{ replicaof, "+OK\r\n" } });
    try replica.wait_for_link(true);
    // It makes a new link at once, so nobody may ever see it without one
    try primary.wait_for_more_syncs(primary.syncs_count());
    try replica.run(&.{.{ "REPLICAOF NO ONE", "+OK\r\n" }});
    try primary.wait_for(&.{"WAIT 0 0"}, ":0\r\n");
}

test "a replica logs in with masterauth" {
    var primary: Node = undefined;
    try primary.start(null);
    defer primary.stop();
    try primary.run(&.{
        .{ "ACL SETUSER link on >secret +psync +replconf +ping", "+OK\r\n" },
        .{ "CONFIG SET requirepass other", "+OK\r\n" },
        .{ "SET s 1", "+OK\r\n" },
    });
    var replica: Node = undefined;
    try replica.start(null);
    defer replica.stop();
    var command_buf: [64]u8 = undefined;
    const format = "REPLICAOF 127.0.0.1 {d}";
    const replicaof = try std.fmt.bufPrint(&command_buf, format, .{primary.port});
    try replica.run(&.{.{ replicaof, "+OK\r\n" }});
    try testing.io.sleep(.fromMilliseconds(50), .awake);
    try testing.expect(!replica.link_is_up());
    // It takes them with its next try
    try replica.run(&.{.{ "CONFIG SET masteruser link masterauth secret", "+OK\r\n" }});
    try replica.wait_for_link(true);
    try replica.run(&.{.{ "GET s", "$1\r\n1\r\n" }});
}

const batch_len = 100;

/// Send commands and wait for their replies.
fn write_batch(client: Io.net.Stream, batch_index: u32) !void {
    var request_buf: [batch_len * 64]u8 = undefined;
    var request: Io.Writer = .fixed(&request_buf);
    for (0..batch_len) |i| {
        const number = batch_index * batch_len + i;
        try request.print("SET {d} {d}\r\nINCR sum\r\n", .{ number % 777, number });
    }
    try streams.write_all(client, request.buffered());
    try skip_lines(client, 2 * batch_len);
}

/// Read as many replies that have one line each.
fn skip_lines(client: Io.net.Stream, count: usize) !void {
    var rest = count;
    while (rest > 0) {
        var buffer: [4096]u8 = undefined;
        const len = try streams.read_some(client, &buffer);
        if (len == 0) return error.ConnectionClosed;
        rest -= std.mem.count(u8, buffer[0..len], "\n");
    }
}

fn expect_same_data(primary: *Node, replica: *Node) !void {
    const primary_client = try primary.connect();
    defer primary_client.close(testing.io);
    const expected = try stored_data.read(primary_client);
    defer testing.allocator.free(expected);
    const replica_client = try replica.connect();
    defer replica_client.close(testing.io);
    const actual = try stored_data.read(replica_client);
    defer testing.allocator.free(actual);
    try testing.expectEqualStrings(expected, actual);
}

/// A server that serves on a task of its own, the way `main` runs it.
/// End the link of the only replica, as a network does that fails for a moment.
fn cut_link(primary: *Node) !void {
    try primary.run(&.{.{ "CLIENT KILL TYPE replica", ":1\r\n" }});
}

/// INFO has to have these lines, one after the other. It may take a moment.
fn wait_for_info(node: *Node, section: []const u8, lines: []const u8) !void {
    const client = try node.connect();
    defer client.close(testing.io);
    var request_buf: [64]u8 = undefined;
    const request = try std.fmt.bufPrint(&request_buf, "INFO {s}\r\nPING\r\n", .{section});
    var reply_buf: [16 * 1024]u8 = undefined;
    var len: usize = 0;
    for (0..poll_count_max) |_| {
        len = 0;
        try streams.write_all(client, request);
        while (!std.mem.endsWith(u8, reply_buf[0..len], "+PONG\r\n")) {
            const read_len = try streams.read_some(client, reply_buf[len..]);
            if (read_len == 0) return error.NoReply;
            len += read_len;
        }
        if (std.mem.find(u8, reply_buf[0..len], lines) != null) return;
        try testing.io.sleep(.fromMilliseconds(1), .awake);
    }
    std.debug.print("INFO {s} without\n{s}\n{s}\n", .{ section, lines, reply_buf[0..len] });
    return error.OtherInfo;
}

/// How the replicas of a server have got its data: how often all of it, how often what they had
/// missed, and how often that was not possible though they asked for it.
fn expect_syncs(primary: *Node, full: u64, partial: u64, refused: u64) !void {
    var lines_buf: [128]u8 = undefined;
    const lines = "sync_full:{d}\r\nsync_partial_ok:{d}\r\nsync_partial_err:{d}\r\n";
    const expected = try std.fmt.bufPrint(&lines_buf, lines, .{ full, partial, refused });
    try wait_for_info(primary, "stats", expected);
}

test "a replica that was cut off for a moment gets only what it has missed" {
    const gpa = std.heap.smp_allocator;
    var primary: Node = undefined;
    try primary.start_with(gpa, null);
    defer primary.stop();
    try primary.run(&.{.{ "SET old value", "+OK\r\n" }});
    var replica: Node = undefined;
    try replica.start_with(gpa, primary.port);
    defer replica.stop();
    try expect_syncs(&primary, 1, 0, 0);

    // Only who asks. A replica is no client
    try wait_for_info(&primary, "clients", "connected_clients:1\r\n");
    // A client in another database, whose choice the replica has to remember
    try primary.run(&.{ .{ "SELECT 3", "+OK\r\n" }, .{ "RPUSH l first", ":1\r\n" } });
    for (1..5) |round| {
        try cut_link(&primary);
        const client = try primary.connect();
        defer client.close(testing.io);
        try exchange(client, "SELECT 3\r\n", "+OK\r\n");
        // Before it comes back, and while it does
        for (0..200) |_| {
            try exchange(client, "MULTI\r\nINCR n\r\nRPUSHX l a b\r\n", "+OK\r\n+QUEUED\r\n+QUEUED\r\n");
            var reply_buf: [64]u8 = undefined;
            try streams.write_all(client, "EXEC\r\n");
            _ = try streams.read_some(client, &reply_buf);
        }
        const count = 200 * round;
        var number_buf: [32]u8 = undefined;
        const text = try std.fmt.bufPrint(&number_buf, "{d}", .{count});
        var expected_buf: [64]u8 = undefined;
        const expected = try std.fmt.bufPrint(&expected_buf, "${d}\r\n{s}\r\n", .{ text.len, text });
        try replica.wait_for(&.{ "SELECT 3", "GET n" }, expected);
        try expect_syncs(&primary, 1, round, 0);
    }
    try replica.wait_for_link(true);
    try expect_same_data(&primary, &replica);
    // Nothing was left out or came twice, also not what changes no data
    try primary.run(&.{.{ "WAIT 1 5000", ":1\r\n" }});
    const offsets = .{ primary.server.repl.repl_offset, replica.server.repl.repl_offset };
    try testing.expectEqual(offsets[0], offsets[1]);
}

test "a replica that has missed too much gets all data" {
    var primary: Node = undefined;
    try primary.start(null);
    defer primary.stop();
    try primary.run(&.{.{ "CONFIG SET repl-backlog-size 1000", "+OK\r\n" }});
    var replica: Node = undefined;
    try replica.start(primary.port);
    defer replica.stop();
    const value: [500]u8 = @splat('v');
    try cut_link(&primary);
    const client = try primary.connect();
    defer client.close(testing.io);
    for (0..3) |index| {
        var request_buf: [600]u8 = undefined;
        const request = try std.fmt.bufPrint(&request_buf, "SET k{d} {s}\r\n", .{ index, value });
        try exchange(client, request, "+OK\r\n");
    }
    try primary.run(&.{.{ "SET last 1", "+OK\r\n" }});
    try replica.wait_for(&.{"GET last"}, "$1\r\n1\r\n");
    try expect_syncs(&primary, 2, 0, 1);
    try wait_for_info(&primary, "replication", "repl_backlog_active:1\r\nrepl_backlog_size:1000\r\n");
    try wait_for_info(&primary, "replication", "repl_backlog_histlen:1000\r\n");
    try wait_for_info(&primary, "memory", "mem_replication_backlog:1000\r\n");

    // The same when the primary is not sure any more that the replica had its data
    try primary.run(&.{.{ "DEBUG CHANGE-REPL-ID", "+OK\r\n" }});
    try cut_link(&primary);
    try primary.run(&.{.{ "SET last 2", "+OK\r\n" }});
    try replica.wait_for(&.{"GET last"}, "$1\r\n2\r\n");
    try expect_syncs(&primary, 3, 0, 2);
}

test "what nobody has listened to is missing for whoever comes back" {
    var primary: Node = undefined;
    try primary.start(null);
    defer primary.stop();
    var replica: Node = undefined;
    try replica.start(primary.port);
    defer replica.stop();
    {
        primary.server.turn.takeUncancelable();
        defer primary.server.turn.pass();
        primary.server.repl.dropReplicas();
        // As after an hour without a replica
        primary.server.repl.dropBacklog();
    }
    try primary.run(&.{.{ "SET last 1", "+OK\r\n" }});
    // This one gets a backlog that begins where the other replica was
    var other: Node = undefined;
    try other.start(primary.port);
    defer other.stop();
    try replica.wait_for(&.{"GET last"}, "$1\r\n1\r\n");
}

/// A primary that this test writes itself, to end a link wherever it wants.
const ScriptedLink = struct {
    stream: Io.net.Stream,

    /// Take the link of the replica that has this port, up to its PSYNC with these words.
    fn accept(listener: *Io.net.Server, replica_port: u16, psync: []const u8) !ScriptedLink {
        const self: ScriptedLink = .{ .stream = try listener.accept(testing.io) };
        errdefer self.stream.close(testing.io);
        var command_buf: [64]u8 = undefined;
        const listening = "REPLCONF listening-port {d}";
        const steps: [4][2][]const u8 = .{
            .{ "PING", "+PONG\r\n" },
            .{ try std.fmt.bufPrint(&command_buf, listening, .{replica_port}), "+OK\r\n" },
            .{ "REPLCONF capa eof capa psync2", "+OK\r\n" },
            .{ psync, "" },
        };
        for (steps) |step| {
            var request_buf: [256]u8 = undefined;
            try expect_reply(self.stream, try write_script.encode(&request_buf, step[0]));
            try streams.write_all(self.stream, step[1]);
        }
        return self;
    }

    /// End the link, but only when the replica has got all of it.
    fn end(self: ScriptedLink) !void {
        defer self.stream.close(testing.io);
        try self.stream.shutdown(testing.io, .send);
        var buffer: [256]u8 = undefined;
        while (try streams.read_some(self.stream, &buffer) > 0) {}
    }
};

test "a replica goes on in the middle of a transaction and of a command" {
    const gpa = testing.allocator;
    var node: Node = undefined;
    try node.start(null);
    defer node.stop();
    try node.run(&.{.{ "SET n 40", "+OK\r\n" }});
    const snapshot = snapshot: {
        node.server.turn.takeUncancelable();
        defer node.server.turn.pass();
        break :snapshot try Persistence.saveToBytes(node.server.databases, gpa);
    };
    defer gpa.free(snapshot);

    const address = try Io.net.IpAddress.parse("127.0.0.1", 0);
    var listener = try address.listen(testing.io, .{});
    defer listener.deinit(testing.io);
    var command_buf: [128]u8 = undefined;
    const port = listener.socket.address.getPort();
    const replicaof = try std.fmt.bufPrint(&command_buf, "REPLICAOF 127.0.0.1 {d}", .{port});
    try node.run(&.{.{ replicaof, "+OK\r\n" }});
    // It takes `n` as it is in the snapshot, and not this one
    const replid: [40]u8 = @splat('a');
    const link = try ScriptedLink.accept(&listener, node.port, "PSYNC ? -1");
    var header_buf: [128]u8 = undefined;
    const header = "+FULLRESYNC {s} 1000\r\n${d}\r\n";
    const reply = try std.fmt.bufPrint(&header_buf, header, .{ replid, snapshot.len });
    try streams.write_all(link.stream, reply);
    try streams.write_all(link.stream, snapshot);

    // The numbers have to be right in the end though each link ends in another command
    const text = "*2\r\n$6\r\nSELECT\r\n$1\r\n5\r\n*3\r\n$3\r\nSET\r\n$1\r\nn\r\n$1\r\n0\r\n" ++
        "*1\r\n$5\r\nMULTI\r\n*2\r\n$4\r\nINCR\r\n$1\r\nn\r\n" ++
        "*3\r\n$6\r\nINCRBY\r\n$1\r\nn\r\n$2\r\n10\r\n*1\r\n$4\r\nEXEC\r\n" ++
        "*2\r\n$4\r\nINCR\r\n$1\r\nn\r\n";
    // Up to the first INCR and into INCRBY, then behind INCRBY, and all
    const ends = [_]usize{ text.len - 60, std.mem.find(u8, text, "*1\r\n$4\r\nEXEC").?, text.len };
    const asked = [_]usize{ std.mem.find(u8, text, "*3\r\n$6\r\nINCRBY").?, ends[1] };
    try streams.write_all(link.stream, text[0..ends[0]]);
    try link.end();
    for (asked, ends[1..], 0..) |start, end, index| {
        const psync = try std.fmt.bufPrint(&command_buf, "PSYNC {s} {d}", .{ replid, 1001 + start });
        const next = try ScriptedLink.accept(&listener, node.port, psync);
        try streams.write_all(next.stream, "+CONTINUE " ++ replid ++ "\r\n");
        try streams.write_all(next.stream, text[start..end]);
        const n = if (index == 0) "$1\r\n0\r\n" else "$2\r\n12\r\n";
        try node.wait_for(&.{ "SELECT 5", "GET n" }, n);
        try next.end();
    }
    try node.run(&.{ .{ "GET n", "$2\r\n40\r\n" }, .{ "REPLICAOF NO ONE", "+OK\r\n" } });
}

const Node = struct {
    server: *Server,
    port: u16,
    stop_event: Io.Event,
    stopped: Io.Event,
    serving: Io.Future(anyerror!void),

    /// Start a primary, or a replica of the server at `primary_port`. `self` must not move until
    /// `stop`: the serving task keeps its address.
    fn start(self: *Node, primary_port: ?u16) !void {
        return self.start_with(testing.allocator, primary_port);
    }

    fn start_with(self: *Node, gpa: std.mem.Allocator, primary_port: ?u16) !void {
        for (0..running_server.start_count_max) |_| {
            const port = try running_server.free_port();
            const server = try Server.init(gpa, testing.io, .{
                .port = port,
                .replicaof_host = if (primary_port != null) "127.0.0.1" else null,
                .replicaof_port = primary_port orelse 0,
            });
            errdefer server.deinit();
            try server.state.config.setAtStart("enable-debug-command", "yes");
            self.* = .{
                .server = server,
                .port = port,
                .stop_event = .unset,
                .stopped = .unset,
                .serving = undefined,
            };
            self.serving = try testing.io.concurrent(serve, .{self});
            if (try running_server.is_listening(server, &self.stopped)) {
                if (primary_port != null) try self.wait_for_link(true);
                return;
            }
            if (self.serving.await(testing.io) != error.AddressInUse) return error.NotListening;
            server.deinit();
        }
        return error.NoFreePort;
    }

    fn serve(self: *Node) anyerror!void {
        defer self.stopped.set(testing.io);
        return self.server.startUntil(&self.stop_event);
    }

    fn stop(self: *Node) void {
        self.stop_event.set(testing.io);
        self.serving.await(testing.io) catch |err| std.log.err("server ended with {any}", .{err});
        self.server.deinit();
    }

    fn link_is_up(self: *Node) bool {
        self.server.turn.takeUncancelable();
        defer self.server.turn.pass();
        return self.server.repl.link == .up;
    }

    fn wait_for_link(self: *Node, is_up: bool) !void {
        for (0..poll_count_max) |_| {
            if (self.link_is_up() == is_up) return;
            try testing.io.sleep(.fromMilliseconds(10), .awake);
        }
        return if (is_up) error.LinkStillDown else error.LinkStillUp;
    }

    /// Wait until a replica, one that was here before or a new one, asks for data once more.
    fn wait_for_more_syncs(self: *Node, count: u64) !void {
        for (0..poll_count_max) |_| {
            if (self.syncs_count() > count) return;
            try testing.io.sleep(.fromMilliseconds(10), .awake);
        }
        return error.NoMoreSyncs;
    }

    fn syncs_count(self: *Node) u64 {
        self.server.turn.takeUncancelable();
        defer self.server.turn.pass();
        const syncs = self.server.repl.syncs;
        return syncs.full + syncs.partial;
    }

    fn wait_for_blocked_client(self: *Node) !void {
        for (0..poll_count_max) |_| {
            {
                self.server.turn.takeUncancelable();
                defer self.server.turn.pass();
                if (self.server.turn.waits.first != null) return;
            }
            try testing.io.sleep(.fromMilliseconds(1), .awake);
        }
        return error.NobodyIsBlocked;
    }

    fn connect(self: *Node) !Io.net.Stream {
        return streams.connect_port(self.port);
    }

    /// Run commands on one connection. Each is a pair: the command, words separated by spaces,
    /// and the reply it has to get.
    fn run(self: *Node, commands: []const [2][]const u8) !void {
        const client = try self.connect();
        defer client.close(testing.io);
        for (commands) |command| {
            var request_buf: [256]u8 = undefined;
            const request = try write_script.encode(&request_buf, command[0]);
            exchange(client, request, command[1]) catch |err| {
                std.debug.print("command: {s}\n", .{command[0]});
                return err;
            };
        }
    }

    /// Repeat `commands` until the last one gets `reply_expected`.
    fn wait_for(self: *Node, commands: []const []const u8, reply_expected: []const u8) !void {
        for (0..poll_count_max) |_| {
            const client = try self.connect();
            defer client.close(testing.io);
            var reply_buf: [256]u8 = undefined;
            var reply_len: usize = 0;
            for (commands) |command| {
                var request_buf: [256]u8 = undefined;
                const request = try write_script.encode(&request_buf, command);
                try streams.write_all(client, request);
                reply_len = try streams.read_some(client, &reply_buf);
            }
            if (std.mem.eql(u8, reply_buf[0..reply_len], reply_expected)) return;
            try testing.io.sleep(.fromMilliseconds(10), .awake);
        }
        return error.ReplicaDidNotCatchUp;
    }
};

fn exchange(client: Io.net.Stream, request: []const u8, reply_expected: []const u8) !void {
    try streams.write_all(client, request);
    try expect_reply(client, reply_expected);
}

/// Read until the reply is complete, or until it differs from what is expected.
fn expect_reply(client: Io.net.Stream, reply_expected: []const u8) !void {
    var reply_buf: [256]u8 = undefined;
    var reply_len: usize = 0;
    while (reply_len < reply_expected.len) {
        const len = try streams.read_some(client, reply_buf[reply_len..]);
        if (len == 0) break;
        reply_len += len;
        if (!std.mem.startsWith(u8, reply_expected, reply_buf[0..reply_len])) break;
    }
    try testing.expectEqualStrings(reply_expected, reply_buf[0..reply_len]);
}
