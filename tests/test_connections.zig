//! What several clients of one server see of each other: nobody waits for a client that is slow,
//! idle or blocked, and what belongs to one connection stays with it.

const std = @import("std");
const testing = std.testing;
const running_server = @import("running_server.zig");
const zoltraak = @import("zoltraak");

const Io = std.Io;
const Running = running_server.Running;
const exchange = running_server.exchange;
const expect_disconnected = running_server.expect_disconnected;
const expect_reply = running_server.expect_reply;
const streams = @import("stream_helpers.zig");
const write_all = running_server.write_all;

/// Upper bound on 1 ms polls while waiting for something in the server.
const poll_count_max = 10_000;

/// The byte `byte`, `len` times.
fn repeat(comptime byte: u8, comptime len: usize) *const [len]u8 {
    return &@as([len]u8, @splat(byte));
}

/// Read up to the line `last`, after which the server sends nothing for now.
fn skip_until(client: Io.net.Stream, last: []const u8) !void {
    var buffer: [256]u8 = undefined;
    var reader = client.reader(testing.io, &buffer);
    while (!std.mem.eql(u8, try reader.interface.takeDelimiterInclusive('\n'), last)) {}
}

/// Wait until `count` commands wait for data.
fn wait_until_blocked(running: *Running, count: usize) !void {
    const turn = &running.server.turn;
    for (0..poll_count_max) |_| {
        const count_now = blk: {
            turn.takeUncancelable();
            defer turn.pass();
            break :blk turn.waits.len();
        };
        if (count_now == count) return;
        try testing.io.sleep(.fromMilliseconds(1), .awake);
    }
    return error.NotBlocked;
}

/// Wait until the server has noticed that all clients but `count` are gone.
fn wait_until_connected(running: *Running, count: usize) !void {
    const turn = &running.server.turn;
    for (0..poll_count_max) |_| {
        const count_now = blk: {
            turn.takeUncancelable();
            defer turn.pass();
            break :blk running.server.connections.count();
        };
        if (count_now == count) return;
        try testing.io.sleep(.fromMilliseconds(1), .awake);
    }
    return error.StillConnected;
}

test "nobody waits for a client that is idle, blocked, subscribed or in the middle of a command" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const idle = try running.connect();
    defer idle.close(testing.io);
    const blocked = try running.connect();
    defer blocked.close(testing.io);
    const subscribed = try running.connect();
    defer subscribed.close(testing.io);
    const halfway = try running.connect();
    defer halfway.close(testing.io);
    const client = try running.connect();
    defer client.close(testing.io);

    try write_all(blocked, "BLPOP queue 0\r\n");
    try exchange(subscribed, "SUBSCRIBE news\r\n", "*3\r\n$9\r\nsubscribe\r\n$4\r\nnews\r\n:1\r\n");
    try write_all(halfway, "*3\r\n$3\r\nSET\r\n$1\r\na\r\n");
    try wait_until_blocked(&running, 1);

    try exchange(client, "GET a\r\n", "$-1\r\n");
    try exchange(client, "PUBLISH news hello\r\n", ":1\r\n");
    try expect_reply(subscribed, "*3\r\n$7\r\nmessage\r\n$4\r\nnews\r\n$5\r\nhello\r\n");
    try exchange(client, "RPUSH queue job\r\n", ":1\r\n");
    try expect_reply(blocked, "*2\r\n$5\r\nqueue\r\n$3\r\njob\r\n");
    try exchange(halfway, "$1\r\n1\r\n", "+OK\r\n");
    try exchange(client, "GET a\r\n", "$1\r\n1\r\n");
    try exchange(idle, "PING\r\n", "+PONG\r\n");
}

test "selected database, transaction, name and protocol stay with their connection" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const first = try running.connect();
    defer first.close(testing.io);
    const second = try running.connect();
    defer second.close(testing.io);

    try exchange(first, "SELECT 5\r\nCLIENT SETNAME one\r\nMULTI\r\nSET k 5\r\n", "+OK\r\n+OK\r\n+OK\r\n+QUEUED\r\n");
    try exchange(second, "CLIENT GETNAME\r\nSET k 0\r\nEXEC\r\n", "$-1\r\n+OK\r\n-ERR EXEC without MULTI\r\n");
    try exchange(first, "GET k\r\nEXEC\r\n", "+QUEUED\r\n*2\r\n+OK\r\n$1\r\n5\r\n");
    try exchange(first, "CLIENT GETNAME\r\n", "$3\r\none\r\n");
    try exchange(second, "GET k\r\n", "$1\r\n0\r\n");
}

test "commands of many clients at once have the same result as one after the other" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client_count = 16;
    const rounds = 200;

    const work = struct {
        fn increment(server: *Running) anyerror!void {
            const client = try server.connect();
            defer client.close(testing.io);
            var buffer: [64]u8 = undefined;
            var reader = client.reader(testing.io, &buffer);
            var last: u64 = 0;
            for (0..rounds) |_| {
                try write_all(client, "INCR n\r\nMULTI\r\nINCR m\r\nDECR m\r\nEXEC\r\n");
                const reply = try reader.interface.takeDelimiterInclusive('\n');
                const number = try std.fmt.parseInt(u64, std.mem.trim(u8, reply, ":\r\n"), 10);
                // Others may have come in between, but time never goes back
                try testing.expect(number > last);
                last = number;
                var rest: ["+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n:1\r\n:0\r\n".len]u8 = undefined;
                try reader.interface.readSliceAll(&rest);
                // Nobody sees the middle of a transaction
                try testing.expectEqualStrings("*2\r\n:1\r\n:0\r\n", rest[rest.len - 12 ..]);
            }
        }
    }.increment;

    var clients: [client_count]Io.Future(anyerror!void) = undefined;
    for (&clients) |*client| client.* = try testing.io.concurrent(work, .{&running});
    var failure: ?anyerror = null;
    for (&clients) |*client| client.await(testing.io) catch |err| {
        failure = err;
    };
    if (failure) |err| return err;

    const client = try running.connect();
    defer client.close(testing.io);
    try exchange(client, "GET n\r\nGET m\r\n", "$4\r\n3200\r\n$1\r\n0\r\n");
}

test "blocked clients get data in the order in which they came" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    var waiting: [4]Io.net.Stream = undefined;
    for (&waiting, 0..) |*stream, i| {
        stream.* = try running.connect();
        // Two kinds of commands, and more than one key
        const command = if (i % 2 == 0) "BLPOP other queue 0\r\n" else "BLMOVE queue done LEFT RIGHT 0\r\n";
        try write_all(stream.*, command);
        try wait_until_blocked(&running, i + 1);
    }
    defer for (waiting) |stream| stream.close(testing.io);

    // One command brings enough for three of them, and nobody can take it away before
    try exchange(client, "RPUSH queue a b c\r\nLLEN queue\r\n", ":3\r\n:0\r\n");
    try expect_reply(waiting[0], "*2\r\n$5\r\nqueue\r\n$1\r\na\r\n");
    try expect_reply(waiting[1], "$1\r\nb\r\n");
    try expect_reply(waiting[2], "*2\r\n$5\r\nqueue\r\n$1\r\nc\r\n");
    try wait_until_blocked(&running, 1);
    // Data that a transaction or a script brings counts as well, once all of that has run
    try exchange(client, "MULTI\r\nRPUSH queue d\r\nLPUSH queue e\r\nEXEC\r\n", "+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n:1\r\n:2\r\n");
    try expect_reply(waiting[3], "$1\r\ne\r\n");
    try write_all(waiting[3], "BZPOPMIN scores 0\r\n");
    try wait_until_blocked(&running, 1);
    try exchange(client, "EVAL \"return redis.call('ZADD', 'scores', 2, 'two')\" 0\r\n", ":1\r\n");
    try expect_reply(waiting[3], "*3\r\n$6\r\nscores\r\n$3\r\ntwo\r\n$1\r\n2\r\n");
    try exchange(client, "LRANGE done 0 -1\r\n", "*2\r\n$1\r\nb\r\n$1\r\ne\r\n");
}

test "XREAD waits for what comes after the last entry" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    const reading = try running.connect();
    defer reading.close(testing.io);

    try exchange(client, "XADD s 1-1 f v\r\n", "$3\r\n1-1\r\n");
    try exchange(reading, "XREAD BLOCK 0 STREAMS s 0\r\n", "*1\r\n*2\r\n$1\r\ns\r\n*1\r\n*2\r\n$3\r\n1-1\r\n*2\r\n$1\r\nf\r\n$1\r\nv\r\n");
    // The entry that it has already got is not news
    try write_all(reading, "XREAD BLOCK 0 STREAMS s 1-1\r\n");
    try wait_until_blocked(&running, 1);
    try exchange(client, "XADD s 1-2 f w\r\n", "$3\r\n1-2\r\n");
    try expect_reply(reading, "*1\r\n*2\r\n$1\r\ns\r\n*1\r\n*2\r\n$3\r\n1-2\r\n*2\r\n$1\r\nf\r\n$1\r\nw\r\n");
    try exchange(reading, "XREAD BLOCK 20 STREAMS s $\r\n", "*-1\r\n");
}

test "a transaction and a script do not wait" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try exchange(client, "MULTI\r\nBLPOP queue 0\r\nSET a 1\r\nEXEC\r\n", "+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n*-1\r\n+OK\r\n");
    const refusal = "-ERR This Redis command is not allowed from script script: ";
    try exchange(client, "EVAL \"return redis.call('BLPOP', 'queue', 0)\" 0\r\n", refusal);
}

test "replies do not wait for a command after them that waits" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    const waiting = [_][]const u8{
        "BLPOP queue 0",
        "XREAD BLOCK 0 STREAMS news $",
        "WAIT 1 0",
    };
    for (waiting) |command| {
        try write_all(client, "INCR n\r\nDEL n\r\n");
        try write_all(client, command);
        try exchange(client, "\r\n", ":1\r\n:1\r\n");
        const other = try running.connect();
        defer other.close(testing.io);
        try wait_until_blocked(&running, 1);
        try exchange(other, "CLIENT UNBLOCK 1 ERROR\r\n", ":1\r\n");
        try expect_reply(client, "-UNBLOCKED client unblocked via CLIENT UNBLOCK\r\n");
    }
}

test "timeout ends the connection of a client that does nothing" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    const idle = try running.connect();
    defer idle.close(testing.io);
    const blocked = try running.connect();
    defer blocked.close(testing.io);
    const subscribed = try running.connect();
    defer subscribed.close(testing.io);
    const halfway = try running.connect();
    defer halfway.close(testing.io);
    const watching = try running.connect();
    defer watching.close(testing.io);
    try write_all(blocked, "BLPOP queue 0\r\n");
    try exchange(subscribed, "SUBSCRIBE news\r\n", "*3\r\n$9\r\nsubscribe\r\n$4\r\nnews\r\n:1\r\n");
    try exchange(watching, "MONITOR\r\n", "+OK\r\n");
    try wait_until_blocked(&running, 1);
    try exchange(client, "CONFIG SET timeout 1\r\n", "+OK\r\n");

    // Whoever sends anything is not idle, also if it is no whole command yet
    try write_all(halfway, "ECHO ");
    for (0..25) |_| {
        try testing.io.sleep(.fromMilliseconds(100), .awake);
        try exchange(client, "PING\r\n", "+PONG\r\n");
        try write_all(halfway, "x");
    }
    try expect_disconnected(idle);
    try exchange(halfway, "\r\n", "$25\r\n" ++ repeat('x', 25) ++ "\r\n");
    try exchange(client, "PUBLISH news a\r\nRPUSH queue job\r\n", ":1\r\n:1\r\n");
    try expect_reply(subscribed, "*3\r\n$7\r\nmessage\r\n$4\r\nnews\r\n$1\r\na\r\n");
    try expect_reply(blocked, "*2\r\n$5\r\nqueue\r\n$3\r\njob\r\n");
    // It has done something now, so its time counts anew
    try exchange(blocked, "PING\r\n", "+PONG\r\n");
    try wait_until_connected(&running, 5);
}

test "a client that has gone while it waited takes no data" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    {
        const gone = try running.connect();
        defer gone.close(testing.io);
        try write_all(gone, "BLPOP queue 0\r\n");
        try wait_until_blocked(&running, 1);
    }
    try exchange(client, "RPUSH queue job\r\nLRANGE queue 0 -1\r\n", ":1\r\n*1\r\n$3\r\njob\r\n");
    try wait_until_connected(&running, 1);
}

test "CLIENT UNBLOCK and CLIENT KILL reach a client that waits, and one that is idle" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try exchange(client, "CLIENT ID\r\n", ":1\r\n");
    const other = try running.connect();
    defer other.close(testing.io);
    try exchange(other, "CLIENT ID\r\n", ":2\r\n");
    const idle = try running.connect();
    defer idle.close(testing.io);
    try exchange(idle, "CLIENT ID\r\n", ":3\r\n");

    try exchange(client, "CLIENT UNBLOCK 2\r\n", ":0\r\n");
    try write_all(other, "BLPOP queue 0\r\n");
    try wait_until_blocked(&running, 1);
    try exchange(client, "CLIENT UNBLOCK 2\r\n", ":1\r\n");
    try expect_reply(other, "*-1\r\n");
    try write_all(other, "BLPOP queue 0\r\n");
    try wait_until_blocked(&running, 1);
    try exchange(client, "CLIENT UNBLOCK 2 ERROR\r\n", ":1\r\n");
    try expect_reply(other, "-UNBLOCKED client unblocked via CLIENT UNBLOCK\r\n");

    try write_all(other, "BLPOP queue 0\r\n");
    try wait_until_blocked(&running, 1);
    try exchange(client, "CLIENT KILL ID 2\r\nCLIENT KILL ID 3\r\n", ":1\r\n:1\r\n");
    try expect_disconnected(other);
    try expect_disconnected(idle);
    try wait_until_connected(&running, 1);
    try exchange(client, "RPUSH queue job\r\nLLEN queue\r\n", ":1\r\n:1\r\n");
    // Whoever ends itself still gets the reply
    try exchange(client, "CLIENT KILL ID 1 SKIPME no\r\n", ":1\r\n");
    try expect_disconnected(client);
}

test "EXEC does nothing if another client has changed a watched key" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    const other = try running.connect();
    defer other.close(testing.io);
    const exec = "MULTI\r\nSET done 1\r\nEXEC\r\n";
    const aborted = "+OK\r\n+QUEUED\r\n*-1\r\n";
    const executed = "+OK\r\n+QUEUED\r\n*1\r\n+OK\r\n";

    try exchange(client, "MSET a 1 b 1\r\nWATCH a b\r\n", "+OK\r\n+OK\r\n");
    try exchange(other, "SET c 1\r\nGET a\r\nSETNX a 5\r\n", "+OK\r\n$1\r\n1\r\n:0\r\n");
    try exchange(client, exec, executed);

    // Whichever place the key has in the command
    try exchange(client, "WATCH b\r\n", "+OK\r\n");
    try exchange(other, "MSET x 1 b 2\r\n", "+OK\r\n");
    try exchange(client, exec, aborted);
    try exchange(client, "WATCH b\r\n", "+OK\r\n");
    try exchange(other, "EVAL \"return redis.call('DEL', KEYS[1])\" 1 b\r\n", ":1\r\n");
    try exchange(client, exec, aborted);
    // Nothing is watched after EXEC
    try exchange(other, "SET b 3\r\n", "+OK\r\n");
    try exchange(client, exec, executed);

    // The same name in another database is another key
    try exchange(client, "WATCH a\r\n", "+OK\r\n");
    try exchange(other, "SELECT 1\r\nSET a 2\r\n", "+OK\r\n+OK\r\n");
    try exchange(client, exec, executed);
    // A key that expires has changed
    try exchange(client, "SET a 1 PX 20\r\nWATCH a\r\n", "+OK\r\n+OK\r\n");
    try testing.io.sleep(.fromMilliseconds(40), .awake);
    try exchange(client, exec, aborted);

    // An open transaction ends with its connection
    const gone = try running.connect();
    try exchange(gone, "WATCH a\r\n", "+OK\r\n");
    gone.close(testing.io);
    try wait_until_connected(&running, 2);
    try exchange(other, "SELECT 0\r\nSET a 9\r\n", "+OK\r\n+OK\r\n");
}

test "a SELECT in a transaction counts for the commands after it" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try exchange(client, "MULTI\r\nSET k 0\r\nSELECT 3\r\nSET k 3\r\nEXEC\r\n", "+OK\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n*3\r\n+OK\r\n+OK\r\n+OK\r\n");
    try exchange(client, "GET k\r\nSELECT 0\r\nGET k\r\n", "$1\r\n3\r\n+OK\r\n$1\r\n0\r\n");
}

test "a client that does not read holds up nobody, and is cut off in the end" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const publisher = try running.connect();
    defer publisher.close(testing.io);
    const stuck = try running.connect();
    defer stuck.close(testing.io);
    const reading = try running.connect();
    defer reading.close(testing.io);
    const subscribed = "*3\r\n$9\r\nsubscribe\r\n$1\r\nc\r\n:1\r\n";
    try exchange(stuck, "SUBSCRIBE c\r\n", subscribed);
    try exchange(reading, "SUBSCRIBE c\r\n", subscribed);
    try exchange(publisher, "CONFIG SET client-output-buffer-limit \"normal 0 0 0 pubsub 8mb 0 0\"\r\n", "+OK\r\n");

    // Far more than the sockets and the limit hold together
    const payload = repeat('x', 64 * 1024);
    const publish = "*3\r\n$7\r\nPUBLISH\r\n$1\r\nc\r\n$65536\r\n" ++ payload ++ "\r\n";
    const message = "*3\r\n$7\r\nmessage\r\n$1\r\nc\r\n$65536\r\n" ++ payload ++ "\r\n";
    for (0..512) |_| {
        try write_all(publisher, publish);
        try expect_reply(reading, message);
        var reply: [4]u8 = undefined;
        var reader = publisher.reader(testing.io, &.{});
        try reader.interface.readSliceAll(&reply);
    }
    try wait_until_connected(&running, 2);
    try exchange(publisher, "PUBLISH c end\r\n", ":1\r\n");
}

test "a client may send everything before it reads the first reply" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    const value = repeat('v', 1000);
    try exchange(client, "SET k " ++ value ++ "\r\n", "+OK\r\n");
    // 20 MB of replies
    const count = 20_000;
    const get = "GET k\r\n";
    const requests = try testing.allocator.alloc(u8, count * get.len);
    defer testing.allocator.free(requests);
    for (0..count) |i| @memcpy(requests[i * get.len ..][0..get.len], get);
    try write_all(client, requests);
    try write_all(client, "QUIT\r\n");
    for (0..count) |_| try expect_reply(client, "$1000\r\n" ++ value ++ "\r\n");
    try expect_reply(client, "+OK\r\n");
    try expect_disconnected(client);
}

test "a message for whoever sent it comes after the reply that it belongs to" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try running_server.speak_resp3(client);
    try exchange(client, "SUBSCRIBE n\r\n", ">3\r\n$9\r\nsubscribe\r\n$1\r\nn\r\n:1\r\n");
    const message = ">3\r\n$7\r\nmessage\r\n$1\r\nn\r\n$1\r\n";
    try exchange(
        client,
        "SET a 1\r\nPUBLISH n x\r\nGET a\r\nPUBLISH n y\r\nINCR a\r\n",
        "+OK\r\n:1\r\n" ++ message ++ "x\r\n$1\r\n1\r\n:1\r\n" ++ message ++ "y\r\n:2\r\n",
    );
}

test "a command that is no request ends the connection after the replies before it" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    const problem = "-ERR Protocol error: invalid multibulk length\r\n";
    try exchange(client, "SET a 1\r\nGET a\r\n*x\r\nDEL a\r\n", "+OK\r\n$1\r\n1\r\n" ++ problem);
    try expect_disconnected(client);
    const other = try running.connect();
    defer other.close(testing.io);
    try exchange(other, "GET a\r\n", "$1\r\n1\r\n");
}

/// Change `n` again and again until the client is disconnected.
fn count_up(client: Io.net.Stream) void {
    while (true) {
        write_all(client, "INCR n\r\nINCR n\r\n") catch return;
        for (0..2) |_| _ = read_number(client) catch return;
    }
}

/// Read a number that comes as such or as a string.
fn read_number(client: Io.net.Stream) !u64 {
    var buffer: [32]u8 = undefined;
    const line = try read_line(client, &buffer);
    const digits = if (line[0] == '$') try read_line(client, &buffer) else line[1..];
    return std.fmt.parseInt(u64, digits, 10);
}

/// Read a line and nothing of what follows it.
fn read_line(client: Io.net.Stream, buffer: []u8) ![]const u8 {
    for (0..buffer.len) |len| {
        if (try streams.read_some(client, buffer[len..][0..1]) == 0) return error.Disconnected;
        if (buffer[len] == '\n') return buffer[0 .. len - 1];
    }
    return error.LongLine;
}

test "nothing changes any more once CLIENT PAUSE has its reply" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try exchange(client, "SET n 0\r\n", "+OK\r\n");
    var writers: [8]Io.net.Stream = undefined;
    var counting: Io.Group = .init;
    for (&writers) |*writer| {
        writer.* = try running.connect();
        try counting.concurrent(testing.io, count_up, .{writer.*});
    }
    defer {
        for (writers) |writer| writer.shutdown(testing.io, .both) catch {};
        counting.await(testing.io) catch {};
        for (writers) |writer| writer.close(testing.io);
    }
    for (0..200) |_| {
        try exchange(client, "CLIENT PAUSE 60000 WRITE\r\n", "+OK\r\n");
        try write_all(client, "GET n\r\n");
        const number = try read_number(client);
        try testing.io.sleep(.fromMilliseconds(1), .awake);
        try write_all(client, "GET n\r\n");
        try testing.expectEqual(number, try read_number(client));
        try exchange(client, "CLIENT UNPAUSE\r\n", "+OK\r\n");
    }
}

test "subscriptions end with their connection" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    {
        const gone = try running.connect();
        defer gone.close(testing.io);
        try exchange(gone, "SUBSCRIBE a\r\nPSUBSCRIBE b*\r\n", "*3\r\n$9\r\nsubscribe\r\n$1\r\na\r\n:1\r\n" ++
            "*3\r\n$10\r\npsubscribe\r\n$2\r\nb*\r\n:2\r\n");
        try exchange(client, "PUBLISH a 1\r\nPUBLISH b1 1\r\n", ":1\r\n:1\r\n");
    }
    try wait_until_connected(&running, 1);
    try exchange(client, "PUBLISH a 1\r\nPUBLISH b1 1\r\nPUBSUB NUMPAT\r\n", ":0\r\n:0\r\n:0\r\n");
}

test "MONITOR shows the commands of others, and a transaction when it runs" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    const monitor = try running.connect();
    defer monitor.close(testing.io);
    try exchange(monitor, "MONITOR\r\n", "+OK\r\n");
    try exchange(client, "MULTI\r\nSET a 1\r\nEXEC\r\nAUTH secret\r\nGET a\r\n", "+OK\r\n+QUEUED\r\n*1\r\n+OK\r\n");

    var buffer: [256]u8 = undefined;
    var reader = monitor.reader(testing.io, &buffer);
    const commands = [_][]const u8{
        "\"MULTI\"", "\"SET\" \"a\" \"1\"", "\"EXEC\"", "\"AUTH\" \"(redacted)\"", "\"GET\" \"a\"",
    };
    for (commands) |command| {
        const line = std.mem.trimEnd(u8, try reader.interface.takeDelimiterInclusive('\n'), "\r\n");
        try testing.expect(std.mem.endsWith(u8, line, command));
        // The time in front has six digits for the microseconds
        const point = std.mem.findScalar(u8, line, '.').?;
        _ = try std.fmt.parseInt(u64, line[1..point], 10);
        for (line[point + 1 ..][0..6]) |digit| try testing.expect(std.ascii.isDigit(digit));
        try testing.expectStringStartsWith(line[point + 7 ..], " [0 127.0.0.1:");
    }
}

test "a client that tracks a key hears at once that another has changed it" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    const tracking = try running.connect();
    defer tracking.close(testing.io);
    try write_all(tracking, "HELLO 3\r\nCLIENT TRACKING ON\r\nGET k\r\nPING end\r\n");
    try skip_until(tracking, "end\r\n");
    try exchange(client, "SET k 1\r\n", "+OK\r\n");
    try expect_reply(tracking, ">2\r\n$10\r\ninvalidate\r\n*1\r\n$1\r\nk\r\n");
}

test "maxclients limits the connections" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try exchange(client, "CONFIG SET maxclients 2\r\n", "+OK\r\n");
    const second = try running.connect();
    try exchange(second, "PING\r\n", "+PONG\r\n");
    const third = try running.connect();
    defer third.close(testing.io);
    try expect_reply(third, "-ERR max number of clients reached\r\n");
    try expect_disconnected(third);

    second.close(testing.io);
    try wait_until_connected(&running, 1);
    const fourth = try running.connect();
    defer fourth.close(testing.io);
    try exchange(fourth, "PING\r\n", "+PONG\r\n");
}

test "SHUTDOWN ends a server with clients in every state" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    const idle = try running.connect();
    defer idle.close(testing.io);
    const blocked = try running.connect();
    defer blocked.close(testing.io);
    const stuck = try running.connect();
    defer stuck.close(testing.io);
    try exchange(idle, "WATCH a\r\nMULTI\r\n", "+OK\r\n+OK\r\n");
    try write_all(blocked, "BLPOP queue 0\r\n");
    try wait_until_blocked(&running, 1);
    try exchange(stuck, "SETRANGE k 99999 v\r\n", ":100000\r\n");
    for (0..500) |_| try write_all(stuck, "GET k\r\n");

    try exchange(client, "SHUTDOWN NOSAVE\r\n", "+OK\r\n");
    try expect_disconnected(client);
    try expect_disconnected(blocked);
    try expect_disconnected(idle);
    try running.expect_stopped();
}

test "the time of a command does not include what it has waited" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try exchange(client, "BLPOP l 0.2\r\n", "*-1\r\n");
    try write_all(client, "INFO commandstats\r\n");
    var buffer: [4096]u8 = undefined;
    const reply = buffer[0..try streams.read_some(client, &buffer)];
    const start = "cmdstat_blpop:calls=1,usec=";
    const after = reply[(std.mem.find(u8, reply, start) orelse return error.NoSuchLine) + start.len ..];
    const digits = after[0..std.mem.findScalar(u8, after, ',').?];
    try testing.expect(try std.fmt.parseInt(u32, digits, 10) < 100_000);
}

test "HELLO, INFO and scripts say which version this is" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    const own = zoltraak.version.own;
    const own_text = std.fmt.comptimePrint("${d}\r\n{s}\r\n", .{ own.len, own });
    try exchange(client, "HELLO\r\n", "*14\r\n$6\r\nserver\r\n$8\r\nzoltraak\r\n" ++
        "$7\r\nversion\r\n" ++ own_text ++ "$5\r\nproto\r\n:2\r\n$2\r\nid\r\n:1\r\n" ++
        "$4\r\nmode\r\n$10\r\nstandalone\r\n$4\r\nrole\r\n$6\r\nmaster\r\n" ++
        "$7\r\nmodules\r\n*0\r\n");
    try exchange(client, "EVAL \"local info = redis.call('INFO', 'server') " ++
        "return {string.match(info, 'zoltraak_version:([%d.]+)'), " ++
        "string.match(info, 'redis_version:([%d.]+)') == redis.REDIS_VERSION}\" 0\r\n", "*2\r\n" ++
        own_text ++ ":1\r\n");
}

/// The address of a network card of this machine, or null if it has none. It is the one from which
/// a datagram would go to an address that is for examples. Nothing is sent.
fn cardAddress() ?[4]u8 {
    const system = std.posix.system;
    const handle = system.socket(std.posix.AF.INET, std.posix.SOCK.DGRAM, 0);
    if (std.posix.errno(handle) != .SUCCESS) return null;
    const fd: std.posix.fd_t = @intCast(handle);
    defer _ = system.close(fd);
    var address: std.posix.sockaddr.in = .{
        .port = std.mem.nativeToBig(u16, 9),
        .addr = @bitCast([4]u8{ 192, 0, 2, 1 }),
    };
    var address_len: std.posix.socklen_t = @sizeOf(std.posix.sockaddr.in);
    if (std.posix.errno(system.connect(fd, @ptrCast(&address), address_len)) != .SUCCESS) return null;
    if (std.posix.errno(system.getsockname(fd, @ptrCast(&address), &address_len)) != .SUCCESS) return null;
    return @bitCast(address.addr);
}

test "without a password only this machine gets in, unless protected-mode is no" {
    const bytes = cardAddress() orelse return error.SkipZigTest;
    var running: Running = undefined;
    // Any port that is free
    const config: zoltraak.server.Config = .{ .host = "0.0.0.0", .port = 0 };
    try running.serveWith(try .init(testing.allocator, testing.io, config));
    defer running.deinit();
    const near = try running.connect();
    defer near.close(testing.io);
    const address: Io.net.IpAddress = .{ .ip4 = .{ .bytes = bytes, .port = running.port } };

    const refused = try address.connect(testing.io, .{ .mode = .stream });
    defer refused.close(testing.io);
    try expect_reply(refused, "-DENIED Zoltraak is in protected mode: it has no password, so it " ++
        "only takes clients of its own machine. Set a password with requirepass, or if nobody " ++
        "else can reach the server, protected-mode to no.\r\n");
    try expect_disconnected(refused);

    try exchange(near, "CONFIG SET protected-mode no\r\n", "+OK\r\n");
    const welcome = try address.connect(testing.io, .{ .mode = .stream });
    defer welcome.close(testing.io);
    try exchange(welcome, "PING\r\n", "+PONG\r\n");

    try exchange(near, "CONFIG SET protected-mode yes requirepass secret\r\n", "+OK\r\n");
    const known = try address.connect(testing.io, .{ .mode = .stream });
    defer known.close(testing.io);
    try exchange(known, "PING\r\nAUTH secret\r\nPING\r\n", "-NOAUTH Authentication required.\r\n" ++
        "+OK\r\n+PONG\r\n");
}

test "a move that waited for nothing answers as Redis does" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try exchange(client, "BLMOVE a b LEFT LEFT 0.01\r\nBRPOPLPUSH a b 0.01\r\n", "*-1\r\n*-1\r\n");
    // In a transaction it does not wait
    try exchange(client, "DEL a b\r\nMULTI\r\nBLMOVE a b LEFT LEFT 1\r\nBRPOPLPUSH a b 1\r\nEXEC\r\n", ":0\r\n+OK\r\n" ++
        "+QUEUED\r\n+QUEUED\r\n*2\r\n$-1\r\n$-1\r\n");
}

test "an EXEC with too many words ends the transaction" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try exchange(client, "MULTI\r\nSET a 1\r\nEXEC now\r\nGET a\r\nEXEC\r\n", "+OK\r\n+QUEUED\r\n" ++
        "-EXECABORT Transaction discarded because of: wrong number of arguments for 'exec' " ++
        "command\r\n$-1\r\n-ERR EXEC without MULTI\r\n");
}

test "a transaction does not run if any of its commands was refused, also one that is not queued" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    for ([_][2][]const u8{
        .{ "WATCH", "watch" },
        .{ "MULTI now", "multi" },
        .{ "DISCARD now", "discard" },
        .{ "RESET now", "reset" },
    }) |case| {
        var sent: [128]u8 = undefined;
        var expected: [128]u8 = undefined;
        try exchange(client, try std.fmt.bufPrint(&sent, "MULTI\r\nSET a 1\r\n{s}\r\n", .{case[0]}), //
            try std.fmt.bufPrint(&expected, "+OK\r\n+QUEUED\r\n" ++
                "-ERR wrong number of arguments for '{s}' command\r\n", .{case[1]}));
        try exchange(client, "EXEC\r\nGET a\r\n", "-EXECABORT Transaction discarded because of " ++
            "previous errors.\r\n$-1\r\n");
    }
    // These are not refused, they fail
    try exchange(client, "MULTI\r\nMULTI\r\nWATCH a\r\nSET a 1\r\nEXEC\r\n", "+OK\r\n" ++
        "-ERR MULTI calls can not be nested\r\n-ERR WATCH inside MULTI is not allowed\r\n" ++
        "+QUEUED\r\n*1\r\n+OK\r\n");
}
