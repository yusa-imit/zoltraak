//! Clients that wait for an entry in a stream.

const std = @import("std");
const testing = std.testing;
const answers = @import("answers.zig");
const running_server = @import("running_server.zig");
const stored_data = @import("stored_data.zig");

const Running = running_server.Running;

fn waitForClients(client: std.Io.net.Stream, count: usize) !void {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    var buffer: [32]u8 = undefined;
    const line = try std.fmt.bufPrint(&buffer, "blocked_clients:{d}\r\n", .{count});
    for (0..1000) |_| {
        const reply = try stored_data.send(client, arena_state.allocator(), "INFO clients");
        if (std.mem.find(u8, reply.text, line) != null) return;
        try testing.io.sleep(.fromMilliseconds(5), .awake);
    }
    return error.NobodyWaits;
}

fn sendLine(client: std.Io.net.Stream, line: []const u8) !void {
    try running_server.write_all(client, line);
    try running_server.write_all(client, "\r\n");
}

test "readers wait for an entry, and each one of a group gets another" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    var readers: [3]std.Io.net.Stream = undefined;
    for (&readers) |*reader| reader.* = try running.connect();
    defer for (readers) |reader| reader.close(testing.io);
    try answers.expect(client, &.{.{ "XGROUP CREATE s g $ MKSTREAM", "OK" }});

    try sendLine(readers[0], "XREADGROUP GROUP g alice COUNT 1 BLOCK 0 STREAMS s >");
    try waitForClients(client, 1);
    try sendLine(readers[1], "XREADGROUP GROUP g bob COUNT 1 BLOCK 0 STREAMS s >");
    try waitForClients(client, 2);
    try sendLine(readers[2], "XREAD BLOCK 0 STREAMS s $");
    try waitForClients(client, 3);
    try answers.expect(client, &.{.{ "XADD s 1 a 1", "1-0" }});
    const first = "*1\r\n*2\r\n$1\r\ns\r\n*1\r\n*2\r\n$3\r\n1-0\r\n*2\r\n$1\r\na\r\n$1\r\n1\r\n";
    try running_server.expect_reply(readers[0], first);
    try running_server.expect_reply(readers[2], first);
    try waitForClients(client, 1);
    try answers.expect(client, &.{.{ "XADD s 2 a 2", "2-0" }});
    const second = "*1\r\n*2\r\n$1\r\ns\r\n*1\r\n*2\r\n$3\r\n2-0\r\n*2\r\n$1\r\na\r\n$1\r\n2\r\n";
    try running_server.expect_reply(readers[1], second);
    try answers.expect(client, &.{.{ "XPENDING s g", "[2 1-0 2-0 [[alice 1] [bob 1]]]" }});

    // Without the group there is nothing to wait for. Who reads without one goes on waiting
    try sendLine(readers[0], "XREADGROUP GROUP g alice BLOCK 0 STREAMS s >");
    try waitForClients(client, 1);
    try sendLine(readers[1], "XREAD BLOCK 0 STREAMS s $");
    try waitForClients(client, 2);
    try answers.expect(client, &.{.{ "XGROUP DESTROY s g", "1" }});
    const no_group = "-NOGROUP No such key 's' or consumer group 'g' in XREADGROUP with GROUP " ++
        "option\r\n";
    try running_server.expect_reply(readers[0], no_group);
    // The same when the stream expires, though nobody asks for it
    try answers.expect(client, &.{.{ "XGROUP CREATE s g $", "OK" }});
    try sendLine(readers[0], "XREADGROUP GROUP g alice BLOCK 0 STREAMS s >");
    try waitForClients(client, 2);
    try answers.expect(client, &.{.{ "PEXPIRE s 20", "1" }});
    try running_server.expect_reply(readers[0], no_group);
    try answers.expect(client, &.{ .{ "SET s text", "OK" }, .{ "DEL s", "1" } });
    try answers.expect(client, &.{.{ "XADD s 3 a 1", "3-0" }});
    const third = "*1\r\n*2\r\n$1\r\ns\r\n*1\r\n*2\r\n$3\r\n3-0\r\n*2\r\n$1\r\na\r\n$1\r\n1\r\n";
    try running_server.expect_reply(readers[1], third);
}
