//! A server has many databases, but one configuration, one set of users and one of functions.

const std = @import("std");
const testing = std.testing;
const answers = @import("answers.zig");
const running_server = @import("running_server.zig");

const Running = running_server.Running;

test "settings, users and functions are the same in every database" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    const library = "#!lua^name=lib|redis.register_function('seven',function()return^7^end)";
    try answers.expect(client, &.{
        .{ "CONFIG SET maxmemory 100mb", "OK" },
        .{ "FUNCTION LOAD " ++ library, "lib" },
        .{ "ACL SETUSER bob on >pw ~* +@all", "OK" },
        .{ "SELECT 1", "OK" },
        .{ "CONFIG GET maxmemory", "[maxmemory 104857600]" },
        .{ "FCALL seven 0", "7" },
        .{ "ACL GETUSER bob", "[" },
        .{ "CONFIG SET requirepass secret", "OK" },
        .{ "AUTH secret", "OK" },
        .{ "SELECT 2", "OK" },
        .{ "CONFIG GET requirepass", "[requirepass secret]" },
    });

    const other = try running.connect();
    defer other.close(testing.io);
    try answers.expect(other, &.{
        .{ "SELECT 1", "NOAUTH" },
        .{ "AUTH bob pw", "OK" },
        .{ "SELECT 3", "OK" },
        .{ "SET k v", "OK" },
        .{ "GET k", "v" },
    });
}

test "SWAPDB exchanges the keys and leaves the password" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try answers.expect(client, &.{
        .{ "CONFIG SET requirepass secret", "OK" },
        .{ "AUTH secret", "OK" },
        .{ "SET zero a", "OK" },
        .{ "EXPIRE zero 100", "1" },
        .{ "SELECT 5", "OK" },
        .{ "RPUSH five b c", "2" },
        .{ "SWAPDB 0 5", "OK" },
        .{ "GET zero", "a" },
        .{ "TTL zero", "100" },
        .{ "EXISTS five", "0" },
        .{ "SELECT 0", "OK" },
        .{ "LRANGE five 0 -1", "[b c]" },
        .{ "CONFIG GET requirepass", "[requirepass secret]" },
    });

    const stranger = try running.connect();
    defer stranger.close(testing.io);
    try answers.expect(stranger, &.{
        .{ "PING", "NOAUTH" },
        .{ "GET five", "NOAUTH" },
        .{ "SET k v", "NOAUTH" },
        .{ "AUTH wrong", "WRONGPASS" },
        .{ "AUTH secret", "OK" },
        .{ "PING", "PONG" },
    });
}

test "an event says in which database it was" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const listener = try running.connect();
    defer listener.close(testing.io);
    try running_server.exchange(
        listener,
        "*2\r\n$10\r\nPSUBSCRIBE\r\n$9\r\n__key*__*\r\n",
        "*3\r\n$10\r\npsubscribe\r\n$9\r\n__key*__*\r\n:1\r\n",
    );

    const client = try running.connect();
    defer client.close(testing.io);
    try answers.expect(client, &.{
        .{ "CONFIG SET notify-keyspace-events Ex$", "OK" },
        .{ "SELECT 3", "OK" },
        .{ "SET k v PX 1", "OK" },
    });
    try running_server.expect_reply(listener, event("__keyevent@3__:set", "k"));
    try testing.io.sleep(.fromMilliseconds(5), .awake);
    try answers.expect(client, &.{.{ "GET k", "nil" }});
    try running_server.expect_reply(listener, event("__keyevent@3__:expired", "k"));
}

fn event(comptime channel: []const u8, comptime key: []const u8) []const u8 {
    return std.fmt.comptimePrint(
        "*4\r\n$8\r\npmessage\r\n$9\r\n__key*__*\r\n${d}\r\n{s}\r\n${d}\r\n{s}\r\n",
        .{ channel.len, channel, key.len, key },
    );
}
