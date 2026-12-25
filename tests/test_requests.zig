//! What a server reads from a connection does not depend on how the bytes arrive: many commands
//! in one write, one command in many writes, or a value that is longer than any buffer.

const std = @import("std");
const testing = std.testing;
const running_server = @import("running_server.zig");

const Io = std.Io;
const Running = running_server.Running;
const exchange = running_server.exchange;
const expect_disconnected = running_server.expect_disconnected;
const expect_reply = running_server.expect_reply;
const write_all = running_server.write_all;

test "commands that arrive together all get their reply, in order" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);

    const gpa = testing.allocator;
    var requests = std.ArrayList(u8).empty;
    defer requests.deinit(gpa);
    var replies = std.ArrayList(u8).empty;
    defer replies.deinit(gpa);
    for (1..5_001) |i| {
        try requests.appendSlice(gpa, "*2\r\n$4\r\nINCR\r\n$1\r\nn\r\n");
        try replies.print(gpa, ":{d}\r\n", .{i});
    }
    // An error in the middle changes nothing for the commands after it
    try requests.appendSlice(gpa, "*1\r\n$3\r\nGET\r\n" ++ "*2\r\n$3\r\nGET\r\n$1\r\nn\r\n");
    try replies.appendSlice(gpa, "-ERR wrong number of arguments for 'get' command\r\n" ++
        "$4\r\n5000\r\n");
    try exchange(client, requests.items, replies.items);
}

test "a command that arrives byte by byte" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);

    for ("*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$4\r\na\r\nb\r\n*2\r\n$3\r\nGET\r\n$1\r\nk\r\n") |byte| {
        try write_all(client, &.{byte});
        try testing.io.sleep(.fromMilliseconds(1), .awake);
    }
    try expect_reply(client, "+OK\r\n$4\r\na\r\nb\r\n");
}

test "a value of several megabytes" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);

    const gpa = testing.allocator;
    const value = try gpa.alloc(u8, 5 * 1024 * 1024);
    defer gpa.free(value);
    for (value, 0..) |*byte, i| byte.* = @truncate(i *% 31);
    const request = try std.fmt.allocPrint(
        gpa,
        "*3\r\n$3\r\nSET\r\n$3\r\nbig\r\n${d}\r\n{s}\r\n",
        .{ value.len, value },
    );
    defer gpa.free(request);
    try exchange(client, request, "+OK\r\n");
    const reply = try std.fmt.allocPrint(gpa, "${d}\r\n{s}\r\n", .{ value.len, value });
    defer gpa.free(reply);
    try exchange(client, "*2\r\n$3\r\nGET\r\n$3\r\nbig\r\n", reply);
}

test "plain words are a command too" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try exchange(client, "PING\r\nset k 'a b'\r\n\r\nGET k\r\n", "+PONG\r\n+OK\r\n$3\r\na b\r\n");
}

test "a client that sends something else is told so and disconnected" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const Case = struct { request: []const u8, reply: []const u8 };
    const cases = [_]Case{
        .{
            .request = "PING\r\n*1\r\n:1\r\n",
            .reply = "+PONG\r\n-ERR Protocol error: expected '$', got ':'\r\n",
        },
        .{
            .request = "POST / HTTP/1.1\r\nHost: localhost\r\n\r\nFLUSHALL\r\n",
            .reply = "-ERR Protocol error: this is not an HTTP server\r\n",
        },
        .{ .request = "*1\r\n$4\r\nQUIT\r\n", .reply = "+OK\r\n" },
    };
    for (cases) |case| {
        const client = try running.connect();
        defer client.close(testing.io);
        try exchange(client, case.request, case.reply);
        try expect_disconnected(client);
    }
}
