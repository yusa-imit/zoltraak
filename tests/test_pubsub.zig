//! What clients get that listen to channels, and what those get that publish.

const std = @import("std");
const testing = std.testing;
const running_server = @import("running_server.zig");
const zoltraak = @import("zoltraak");

const Io = std.Io;
const PubSub = zoltraak.pubsub.PubSub;
const Running = running_server.Running;

/// Who sends which command, and what comes to whom after that. `>` is before the words of a
/// message, `*` before those of an array, and `nil` is no word. Without them it is one line.
const Step = struct { u8, []const u8, []const []const u8 };

const story = [_]Step{
    .{ 'a', "SUBSCRIBE x y", &.{ "a>subscribe x :1", "a>subscribe y :2" } },
    .{ 'a', "PSUBSCRIBE x* [xy]", &.{ "a>psubscribe x* :3", "a>psubscribe [xy] :4" } },
    .{ 'b', "SUBSCRIBE x x", &.{ "b>subscribe x :1", "b>subscribe x :1" } },
    .{ 'p', "PUBLISH x one", &.{
        "p:4",             "a>message x one", "a>pmessage x* x one", "a>pmessage [xy] x one",
        "b>message x one",
    } },
    .{ 'p', "PUBLISH xy two", &.{ "p:1", "a>pmessage x* xy two" } },
    .{ 'p', "PUBLISH z three", &.{"p:0"} },
    .{ 'p', "SPUBLISH x four", &.{"p:0"} },
    .{ 'p', "PUBSUB NUMPAT", &.{"p:2"} },
    .{ 'p', "PUBSUB NUMSUB x y none", &.{"p*x :2 y :1 none :0"} },
    .{ 'p', "PUBSUB CHANNELS *y", &.{"p*y"} },
    .{ 'p', "PUBSUB CHANNELS none", &.{"p*"} },
    .{ 'a', "UNSUBSCRIBE x none", &.{ "a>unsubscribe x :3", "a>unsubscribe none :3" } },
    .{ 'p', "PUBLISH x five", &.{
        "p:3", "a>pmessage x* x five", "a>pmessage [xy] x five", "b>message x five",
    } },
    .{ 'a', "UNSUBSCRIBE", &.{"a>unsubscribe y :2"} },
    .{ 'a', "UNSUBSCRIBE", &.{"a>unsubscribe nil :2"} },
    .{ 'a', "SSUBSCRIBE x", &.{"a>ssubscribe x :1"} },
    .{ 'p', "SPUBLISH x six", &.{ "p:1", "a>smessage x six" } },
    .{ 'p', "PUBSUB SHARDCHANNELS", &.{"p*x"} },
    .{ 'p', "PUBSUB SHARDNUMSUB x y", &.{"p*x :1 y :0"} },
    .{ 'a', "PUNSUBSCRIBE x*", &.{"a>punsubscribe x* :1"} },
    .{ 'a', "PUNSUBSCRIBE", &.{"a>punsubscribe [xy] :0"} },
    .{ 'a', "PUNSUBSCRIBE", &.{"a>punsubscribe nil :0"} },
    .{ 'a', "SUNSUBSCRIBE", &.{"a>sunsubscribe x :0"} },
    .{ 'a', "SUNSUBSCRIBE y", &.{"a>sunsubscribe y :0"} },
    .{ 'p', "PUBLISH x seven", &.{ "p:1", "b>message x seven" } },
    .{ 'p', "SPUBLISH x eight", &.{"p:0"} },
    .{ 'p', "MULTI", &.{"p+OK"} },
    .{ 'p', "PUBLISH x nine", &.{"p+QUEUED"} },
    .{ 'p', "SSUBSCRIBE x", &.{"p+QUEUED"} },
    .{ 'p', "PUBLISH x ten", &.{"p+QUEUED"} },
    .{ 'p', "EXEC", &.{
        "p*3", "p:1",              "p-ERR SSUBSCRIBE isn't allowed for a DENY BLOCKING client",
        "p:1", "b>message x nine", "b>message x ten",
    } },
};

test "everyone gets each message once for every channel and pattern that it listens to" {
    for ([_]bool{ false, true }) |is_resp3| {
        var running: Running = undefined;
        try running.start();
        defer running.deinit();
        var clients: [3]Io.net.Stream = undefined;
        for (&clients) |*client| {
            client.* = try running.connect();
            if (is_resp3) try running_server.speak_resp3(client.*);
        }
        defer for (clients) |client| client.close(testing.io);
        for (story) |step| {
            const sender, const command, const lines = step;
            errdefer std.debug.print("{s} (RESP3: {})\n", .{ command, is_resp3 });
            try running_server.write_all(clientOf(&clients, sender), command);
            try running_server.write_all(clientOf(&clients, sender), "\r\n");
            for (lines) |line| {
                const bytes = try encode(line[1..], is_resp3);
                defer testing.allocator.free(bytes);
                try running_server.expect_reply(clientOf(&clients, line[0]), bytes);
            }
        }
    }
}

fn clientOf(clients: []const Io.net.Stream, name: u8) Io.net.Stream {
    return clients[std.mem.findScalar(u8, "abp", name).?];
}

fn encode(text: []const u8, is_resp3: bool) ![]const u8 {
    var bytes: Io.Writer.Allocating = .init(testing.allocator);
    errdefer bytes.deinit();
    const writer = &bytes.writer;
    const is_number = text.len > 1 and std.ascii.isDigit(text[1]);
    if (text[0] == ':' or text[0] == '+' or text[0] == '-' or is_number) {
        try writer.print("{s}\r\n", .{text});
        return bytes.toOwnedSlice();
    }
    var words = std.mem.tokenizeScalar(u8, text[1..], ' ');
    var words_count: usize = 0;
    while (words.next()) |_| words_count += 1;
    const kind: u8 = if (text[0] == '>' and is_resp3) '>' else '*';
    try writer.print("{c}{d}\r\n", .{ kind, words_count });
    words.reset();
    while (words.next()) |word| {
        if (std.mem.eql(u8, word, "nil")) {
            try writer.writeAll(if (is_resp3) "_\r\n" else "$-1\r\n");
        } else if (word[0] == ':') {
            try writer.print("{s}\r\n", .{word});
        } else try writer.print("${d}\r\n{s}\r\n", .{ word.len, word });
    }
    return bytes.toOwnedSlice();
}

test "a client that listens may send little else in RESP2, and anything in RESP3" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    const subscribed = "3\r\n$9\r\nsubscribe\r\n$1\r\nx\r\n:1\r\n";
    const refusal = "only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed " ++
        "in this context\r\n";
    for ([_][2][]const u8{
        .{ "PING", "+PONG\r\n" },
        .{ "SUBSCRIBE x", "*" ++ subscribed },
        .{ "PING", "*2\r\n$4\r\npong\r\n$0\r\n\r\n" },
        .{ "PING now", "*2\r\n$4\r\npong\r\n$3\r\nnow\r\n" },
        .{ "get k", "-ERR Can't execute 'get': " ++ refusal },
        .{ "EXEC", "-EXECABORT Transaction discarded because of: Can't execute 'exec': " ++ refusal },
        .{ "RESET", "+RESET\r\n" },
        .{ "GET k", "$-1\r\n" },
        .{ "PUBSUB NUMSUB x", "*2\r\n$1\r\nx\r\n:0\r\n" },
        .{ "MULTI", "+OK\r\n" },
        .{ "SUBSCRIBE x", "+QUEUED\r\n" },
        .{ "GET k", "+QUEUED\r\n" },
        .{ "EXEC", "*2\r\n*" ++ subscribed ++ "$-1\r\n" },
        .{ "RESET", "+RESET\r\n" },
        .{ "MULTI", "+OK\r\n" },
        .{ "RESET", "+RESET\r\n" },
        .{ "EXEC", "-ERR EXEC without MULTI\r\n" },
    }) |case| try sendLine(client, case);

    try running_server.speak_resp3(client);
    // A client gets its own messages, after the reply
    for ([_][2][]const u8{
        .{ "SUBSCRIBE x", ">" ++ subscribed },
        .{ "GET k", "_\r\n" },
        .{ "PING now", "$3\r\nnow\r\n" },
        .{ "PUBLISH x m", ":1\r\n>3\r\n$7\r\nmessage\r\n$1\r\nx\r\n$1\r\nm\r\n" },
    }) |case| try sendLine(client, case);
}

fn sendLine(client: Io.net.Stream, case: [2][]const u8) !void {
    const command, const reply = case;
    errdefer std.debug.print("{s}\n", .{command});
    try running_server.write_all(client, command);
    try running_server.exchange(client, "\r\n", reply);
}

test "a client that is gone listens to nothing" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    {
        const listener = try running.connect();
        defer listener.close(testing.io);
        const lines = "SUBSCRIBE x\r\nPSUBSCRIBE *\r\nSSUBSCRIBE x\r\n";
        try running_server.exchange(listener, lines, "*3\r\n$9\r\nsubscribe\r\n$1\r\nx\r\n:1\r\n" ++
            "*3\r\n$10\r\npsubscribe\r\n$1\r\n*\r\n:2\r\n" ++
            "*3\r\n$10\r\nssubscribe\r\n$1\r\nx\r\n:1\r\n");
        try sendLine(client, .{ "PUBLISH x m", ":2\r\n" });
        try sendLine(client, .{ "SPUBLISH x m", ":1\r\n" });
        try sendLine(client, .{ "CLIENT KILL TYPE pubsub", ":1\r\n" });
    }
    var buffer: [8]u8 = undefined;
    var reader = client.reader(testing.io, &buffer);
    for (0..1000) |_| {
        try running_server.write_all(client, "PUBLISH x m\r\n");
        const reply = try reader.interface.takeDelimiterInclusive('\n');
        if (std.mem.eql(u8, reply, ":0\r\n")) break;
        try testing.io.sleep(.fromMilliseconds(10), .awake);
    } else return error.StillListening;
    try sendLine(client, .{ "SPUBLISH x m", ":0\r\n" });
    try sendLine(client, .{ "PUBSUB NUMPAT", ":0\r\n" });
}

test "without memory nothing is half done" {
    try testing.checkAllAllocationFailures(testing.allocator, listenAndPublish, .{});
}

fn listenAndPublish(gpa: std.mem.Allocator) !void {
    var pubsub: PubSub = .init(gpa);
    defer pubsub.deinit();
    errdefer for (0..3) |client| pubsub.remove(client);
    try pubsub.subscribe(1, .channel, "x", false);
    try pubsub.subscribe(2, .channel, "x", true);
    try pubsub.subscribe(2, .pattern, "*", true);
    try pubsub.subscribe(0, .shard, "x", true);
    try testing.expectEqual(3, try pubsub.publish("x", "m"));
    try testing.expectEqual(1, try pubsub.publishToShard("x", "m"));
    const receiver = pubsub.takeReceiver().?;
    try testing.expectEqual(0, receiver);
    try testing.expectEqualStrings(
        ">3\r\n$8\r\nsmessage\r\n$1\r\nx\r\n$1\r\nm\r\n",
        pubsub.messages(receiver),
    );
    pubsub.drain(receiver);
    try testing.expectEqualStrings("", pubsub.messages(receiver));
    // What has been sent to it comes even if it listens no more
    pubsub.unsubscribe(1, .channel, "x");
    try testing.expect(pubsub.messages(1).len > 0);
    try testing.expectEqual(1, pubsub.listenersOf(.channel, "x"));
}
