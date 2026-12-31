//! Groups of servers that are parts of a cluster (`docs/adr/0001-cluster-of-groups.md`): where a
//! client is sent, and what CLUSTER says.

const std = @import("std");
const testing = std.testing;
const running_group = @import("running_group.zig");
const running_server = @import("running_server.zig");
const zoltraak = @import("zoltraak");

const Io = std.Io;
const RunningGroup = running_group.RunningGroup;
const ask = running_group.ask;
const exchange = running_server.exchange;
const expectSoon = running_group.expectSoon;
const expect_reply = running_server.expect_reply;

const gpa = testing.allocator;
const io = testing.io;

const queued = "+QUEUED\r\n";
const begin = "CLUSTER ADDSLOTSRANGE 0 16383\r\n";
const cross_slot = "-CROSSSLOT Keys in request don't hash to the same slot\r\n";

/// The other group of a cluster in which it has the slots from 8192 on. `foo` is in slot 12182,
/// `bar` in slot 5061.
const other_id = "0123456789abcdef0123456789abcdef01234567";
const moved_foo = "-MOVED 12182 127.0.0.1:7001\r\n";

/// Make a cluster of the group, and give half of its slots to a group that is not there.
fn giveHalfAway(group: *RunningGroup) !void {
    const leading = (try group.leader()).server;
    leading.turn.takeUncancelable();
    defer leading.turn.pass();
    var buffer: [512]u8 = undefined;
    try leading.repl.group.?.changeCluster(.{ .facts = try std.fmt.bufPrint(
        &buffer,
        "group {s} 1 3 2 2 1=127.0.0.1:7000@17000,2=127.0.0.1:7001@17001\nslots {s} 2 8192-16383\n",
        .{ other_id, other_id },
    ) });
}

test "cluster: a group begins one, and it is still there after a restart" {
    var group: RunningGroup = undefined;
    try group.startInCluster(1);
    defer group.deinit();
    var id_buffer: [64]u8 = undefined;
    var id: []const u8 = undefined;
    {
        const client = try (try group.leader()).connect();
        defer client.close(io);
        try expectSoon(client, "GET foo\r\n", "-CLUSTERDOWN Hash slot not served\r\n");
        try exchange(client, "PING\r\nDBSIZE\r\n", "+PONG\r\n:0\r\n");
        try exchange(client, "CLUSTER ADDSLOTSRANGE 0 100\r\nCLUSTER ADDSLOTS 0 1\r\n", "-ERR A " ++
            "cluster begins with one group that has all slots: CLUSTER ADDSLOTSRANGE 0 16383\r\n" ++
            "-ERR A cluster begins with one group that has all slots: CLUSTER ADDSLOTSRANGE 0 " ++
            "16383\r\n");
        try exchange(client, "CLUSTER ADDSLOTSRANGE 0 16384\r\n", "-ERR Invalid slot\r\n");
        try exchange(client, begin, "+OK\r\n");
        try exchange(client, begin, "-ERR The slots have been given to groups already. They can " ++
            "only be moved\r\n");
        try exchange(client, "SET foo 1\r\nSET bar 2\r\nGET foo\r\n", "+OK\r\n+OK\r\n$1\r\n1\r\n");
        id = try ask(client, "CLUSTER MYSHARDID\r\n", &id_buffer);
    }
    group.stopOne(0);
    try group.startOne(0, 1);
    const client = try (try group.leader()).connect();
    defer client.close(io);
    try exchange(client, "CLUSTER MYSHARDID\r\n", id);
    try exchange(client, "GET bar\r\nMGET foo bar\r\n", "$1\r\n2\r\n" ++ cross_slot);
    try exchange(client, "MSET {u}.a 1 {u}.b 2\r\n", "+OK\r\n");
}

test "cluster: a snapshot has it too, and a group with data can begin one" {
    var group: RunningGroup = undefined;
    try group.start(1);
    defer group.deinit();
    const value: [100_000]u8 = comptime @splat('v');
    const set = "*3\r\n$3\r\nSET\r\n$3\r\nbig\r\n$100000\r\n" ++ value ++ "\r\n";
    // More than the log holds
    const count = 2 * running_group.log_len / value.len;
    {
        const client = try (try group.leader()).connect();
        defer client.close(io);
        for (0..count) |_| try exchange(client, set, "+OK\r\n");
        try exchange(client, "SELECT 3\r\nSET k 1\r\n", "+OK\r\n+OK\r\n");
    }
    group.stopOne(0);
    group.is_in_cluster = true;
    try group.startOne(0, 1);
    {
        const client = try (try group.leader()).connect();
        defer client.close(io);
        try expectSoon(client, "GET big\r\n", "-CLUSTERDOWN Hash slot not served\r\n");
        try exchange(client, begin, "-ERR A cluster has only database 0, and there are keys in " ++
            "others\r\n");
        try exchange(client, "FLUSHALL\r\n", "+OK\r\n");
        try exchange(client, begin, "+OK\r\n");
        for (0..count) |_| try exchange(client, set, "+OK\r\n");
    }
    group.stopOne(0);
    try group.startOne(0, 1);
    const client = try (try group.leader()).connect();
    defer client.close(io);
    try exchange(client, "STRLEN big\r\n", ":100000\r\n");
}

test "cluster: the server that leads is the primary, and the others send clients there" {
    var group: RunningGroup = undefined;
    try group.startInCluster(3);
    defer group.deinit();
    const leader = try group.leader();
    const other = try (try group.follower()).connect();
    defer other.close(io);
    try expectSoon(other, begin, "-READONLY The server that leads the group has to do that\r\n");
    {
        const client = try leader.connect();
        defer client.close(io);
        try exchange(client, begin ++ "SET foo 1\r\nWAIT 2 0\r\n", "+OK\r\n+OK\r\n:2\r\n");
        try exchange(client, "HGET foo f\r\n", "-WRONGTYPE Operation against a key holding the " ++
            "wrong kind of value\r\n");
    }
    var buffer: [128]u8 = undefined;
    const moved = try std.fmt.bufPrint(&buffer, "-MOVED 12182 127.0.0.1:{d}\r\n", .{leader.port});
    try expectSoon(other, "GET foo\r\n", moved);
    try exchange(other, "SSUBSCRIBE foo\r\n", moved);
    try exchange(other, "READONLY\r\n", "+OK\r\n");
    try expectSoon(other, "GET foo\r\n", "$1\r\n1\r\n");
    try exchange(other, "SET foo 1\r\n", moved);

    // The slots, the server that leads, and two replicas
    var slots_buffer: [1024]u8 = undefined;
    const slots = try ask(other, "CLUSTER SLOTS\r\n", &slots_buffer);
    const start = try std.fmt.bufPrint(&buffer, "*1\r\n*5\r\n:0\r\n:16383\r\n*4\r\n$9\r\n" ++
        "127.0.0.1\r\n:{d}\r\n$40\r\n", .{leader.port});
    try testing.expectStringStartsWith(slots, start);

    // When another one leads, clients are sent to that
    for (group.servers[0..3], 0..) |*running, index| if (running == leader) group.stopOne(index);
    const next = try group.leader();
    const client = try next.connect();
    defer client.close(io);
    try expectSoon(client, "GET foo\r\n", "$1\r\n1\r\n");
}

test "cluster: keys of another group are there" {
    var group: RunningGroup = undefined;
    try group.startInCluster(1);
    defer group.deinit();
    const client = try (try group.leader()).connect();
    defer client.close(io);
    try expectSoon(client, begin, "+OK\r\n");
    try giveHalfAway(&group);
    try exchange(client, "SET bar 1\r\nGET foo\r\n", "+OK\r\n" ++ moved_foo);
    try exchange(client, "SET foo 1\r\n", moved_foo);
    try exchange(client, "READONLY\r\nGET foo\r\n", "+OK\r\n" ++ moved_foo);
    try exchange(client, "SPUBLISH foo m\r\nSPUBLISH bar m\r\n", moved_foo ++ ":0\r\n");
    try exchange(client, "CLUSTER KEYSLOT foo\r\nCLUSTER COUNTKEYSINSLOT 5061\r\n" ++
        "CLUSTER GETKEYSINSLOT 5061 10\r\n", ":12182\r\n:1\r\n*1\r\n$3\r\nbar\r\n");

    // To a client the other group is a primary with a replica, and the one that leads comes first
    var buffer: [2048]u8 = undefined;
    const nodes = try ask(client, "CLUSTER NODES\r\n", &buffer);
    var lines = std.mem.splitScalar(u8, nodes, '\n');
    _ = lines.next(); // The length
    const own = lines.next().?;
    try testing.expect(std.mem.find(u8, own, " myself,master - ") != null);
    try testing.expectStringEndsWith(own, " connected 0-8191");
    const primary = lines.next().?;
    try testing.expect(std.mem.find(u8, primary, " 127.0.0.1:7001@17001 master - ") != null);
    try testing.expectStringEndsWith(primary, " connected 8192-16383");
    const replica = lines.next().?;
    try testing.expect(std.mem.find(u8, replica, " 127.0.0.1:7000@17000 slave ") != null);
    try testing.expect(std.mem.find(u8, replica, primary[0..40]) != null);

    const info = try ask(client, "CLUSTER INFO\r\n", &buffer);
    for ([_][]const u8{
        "cluster_state:ok",      "cluster_slots_assigned:16384",
        "cluster_known_nodes:3", "cluster_size:2",
    }) |line| try testing.expect(std.mem.find(u8, info, line) != null);
}

test "cluster: transactions and scripts stay in one slot" {
    var group: RunningGroup = undefined;
    try group.startInCluster(1);
    defer group.deinit();
    const client = try (try group.leader()).connect();
    defer client.close(io);
    try expectSoon(client, begin, "+OK\r\n");

    try exchange(client, "MULTI\r\nSET {a}1 1\r\nSET {a}2 2\r\nPING\r\nEXEC\r\n", "+OK\r\n" ++
        queued ++ queued ++ queued ++ "*3\r\n+OK\r\n+OK\r\n+PONG\r\n");
    // Each command is fine, but not all of them together
    try exchange(client, "MULTI\r\nSET foo 1\r\nSET bar 2\r\nEXEC\r\n", "+OK\r\n" ++
        queued ++ queued ++ cross_slot);
    try exchange(client, "EXISTS foo\r\nEXISTS bar\r\n", ":0\r\n:0\r\n");
    // One that is not fine is refused at once
    try exchange(client, "MULTI\r\nMGET foo bar\r\n", "+OK\r\n" ++ cross_slot);
    try exchange(client, "EXEC\r\n", "-EXECABORT Transaction discarded because of previous " ++
        "errors.\r\n");

    try exchange(client, "EVAL \"return redis.call('SET', KEYS[1], 5)\" 1 foo\r\n", "+OK\r\n");
    try exchange(client, "EVAL \"return 1\" 2 foo bar\r\n", cross_slot);
    var buffer: [512]u8 = undefined;
    const apart = try ask(client, "EVAL \"return redis.call('GET', 'bar')\" 1 foo\r\n", &buffer);
    try testing.expect(std.mem.find(u8, apart, "ERR Script attempted to access keys that do not " ++
        "hash to the same slot") != null);
    try exchange(client, "*3\r\n$4\r\nEVAL\r\n$37\r\n#!lua flags=no-cluster\nreturn 'alone'\r\n" ++
        "$1\r\n0\r\n", "-ERR Can not run script on cluster, 'no-cluster' flag is set.\r\n");

    // A transaction for keys that have moved in the meantime
    try exchange(client, "MULTI\r\nSET foo 6\r\n", "+OK\r\n+QUEUED\r\n");
    try giveHalfAway(&group);
    try exchange(client, "EXEC\r\n", moved_foo);
    try exchange(client, "SET bar 1\r\n", "+OK\r\n"); // It is over
    const away = try ask(client, "EVAL \"return redis.call('GET', 'foo')\" 0\r\n", &buffer);
    try testing.expect(std.mem.find(u8, away, "ERR Script attempted to access a non local key " ++
        "in a cluster node") != null);
}

test "cluster: what needs more than one database is refused" {
    var group: RunningGroup = undefined;
    try group.startInCluster(1);
    defer group.deinit();
    const client = try (try group.leader()).connect();
    defer client.close(io);
    try expectSoon(client, begin, "+OK\r\n");
    try exchange(client, "SELECT 0\r\nSELECT 1\r\n", "+OK\r\n" ++
        "-ERR SELECT is not allowed in cluster mode\r\n");
    try exchange(client, "CLUSTER KEYSLOT\r\nCLUSTER BUMPEPOCH\r\n", "-ERR wrong " ++
        "number of arguments for 'cluster|keyslot' command\r\n-ERR That is not possible in a " ++
        "cluster of groups. RAFT ADD and RAFT REMOVE change the servers of a group\r\n");
    try exchange(client, "MOVE a 1\r\n", "-ERR MOVE is not allowed in cluster mode\r\n");
    var buffer: [4096]u8 = undefined;
    const hello = try ask(client, "HELLO\r\n", &buffer);
    try testing.expect(std.mem.find(u8, hello, "$7\r\ncluster\r\n") != null);
    const info = try ask(client, "INFO server cluster\r\n", &buffer);
    for ([_][]const u8{ "\r\nredis_mode:cluster\r\n", "\r\ncluster_enabled:1\r\n" }) |line| {
        try testing.expect(std.mem.find(u8, info, line) != null);
    }
}

fn meet(client: Io.net.Stream, port: u16, reply: []const u8) !void {
    var buffer: [64]u8 = undefined;
    const request = try std.fmt.bufPrint(&buffer, "CLUSTER MEET 127.0.0.1 {d}\r\n", .{port});
    try exchange(client, request, reply);
}

/// Wait until the reply has that in it.
fn expectSoonIn(client: Io.net.Stream, request: []const u8, part: []const u8) !void {
    var buffer: [4096]u8 = undefined;
    for (0..running_group.poll_count_max) |_| {
        if (std.mem.find(u8, try ask(client, request, &buffer), part) != null) return;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    return error.NeverSo;
}

test "cluster: groups that have met know of all others, and of new leaders" {
    var groups: [3]RunningGroup = undefined;
    for (&groups, [_]usize{ 3, 1, 1 }, 0..) |*group, count, started| {
        errdefer for (groups[0..started]) |*other| other.deinit();
        try group.startInCluster(count);
    }
    defer for (&groups) |*group| group.deinit();
    var clients: [3]Io.net.Stream = undefined;
    var ports: [3]u16 = undefined;
    for (&groups, &clients, &ports) |*group, *client, *port| {
        const leader = try group.leader();
        port.* = leader.port;
        client.* = try leader.connect();
    }
    defer for (clients) |client| client.close(io);
    try expectSoon(clients[0], begin, "+OK\r\n");
    try expectSoonIn(clients[1], "CLUSTER MYSHARDID\r\n", "$40\r\n");
    try expectSoonIn(clients[2], "CLUSTER MYSHARDID\r\n", "$40\r\n");
    // One that is in the cluster meets another one, and another one meets it
    try meet(clients[0], ports[1], "+OK\r\n");
    try meet(clients[2], ports[1], "+OK\r\n");
    var buffer: [64]u8 = undefined;
    const moved = "-MOVED 12182 127.0.0.1:{d}\r\n";
    for (clients) |client| {
        try expectSoonIn(client, "CLUSTER INFO\r\n", "cluster_known_nodes:5\r\n");
        if (client.socket.handle == clients[0].socket.handle) continue;
        try exchange(client, "GET foo\r\n", try std.fmt.bufPrint(&buffer, moved, .{ports[0]}));
    }
    // Twice is no harm
    try meet(clients[1], ports[0], "+OK\r\n");

    const old = try groups[0].leader();
    for (groups[0].servers[0..3], 0..) |*running, index| {
        if (running == old) groups[0].stopOne(index);
    }
    const next = try groups[0].leader();
    for (clients[1..]) |client| {
        try expectSoon(client, "GET foo\r\n", try std.fmt.bufPrint(&buffer, moved, .{next.port}));
    }
}

test "cluster: groups that cannot be in one cluster say why" {
    var groups: [2]RunningGroup = undefined;
    try groups[0].startInCluster(1);
    defer groups[0].deinit();
    try groups[1].startInCluster(1);
    defer groups[1].deinit();
    const a = try groups[0].leader();
    const b = try groups[1].leader();
    const client = try a.connect();
    defer client.close(io);
    const other = try b.connect();
    defer other.close(io);
    for ([_]Io.net.Stream{ client, other }) |asked| {
        try expectSoonIn(asked, "CLUSTER MYSHARDID\r\n", "$40\r\n");
    }
    var buffer: [256]u8 = undefined;
    try meet(client, b.port, try std.fmt.bufPrint(&buffer, "-ERR 127.0.0.1:{d} says: ERR One of " ++
        "the groups has to begin a cluster before they meet: CLUSTER ADDSLOTSRANGE 0 16383\r\n", .{
        b.port,
    }));
    try exchange(client, "MULTI\r\nCLUSTER MEET 127.0.0.1 1\r\nEXEC\r\n", "+OK\r\n+QUEUED\r\n" ++
        "*1\r\n-ERR CLUSTER MEET has to wait for another server, so it is not possible here\r\n");
    try exchange(client, begin, "+OK\r\n");
    try exchange(other, begin, "+OK\r\n");
    try meet(client, b.port, try std.fmt.bufPrint(&buffer, "-ERR 127.0.0.1:{d} says: ERR The " ++
        "groups are in different clusters\r\n", .{b.port}));
    // Nobody listens there
    const port = try running_server.free_port();
    const reply = try std.fmt.bufPrint(&buffer, "-ERR No answer from 127.0.0.1:{d}: ", .{port});
    try meet(client, port, reply);
}
