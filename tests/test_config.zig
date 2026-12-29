//! CONFIG over TCP. Where Redis 7.0 has a choice that this server has not, the answer says so.

const std = @import("std");
const testing = std.testing;
const answers = @import("answers.zig");
const running_server = @import("running_server.zig");

const Running = running_server.Running;

/// Send the commands to a server of their own.
fn expect(cases: []const answers.Case) !void {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try answers.expect(client, cases);
}

const failed = "ERR CONFIG SET failed (possibly related to argument ";

test "CONFIG GET shows each setting once, under the names that fit" {
    try expect(&.{
        .{ "CONFIG GET maxmemory", "[maxmemory 0]" },
        .{ "CONFIG GET MaxMemory", "[MaxMemory 0]" },
        .{ "CONFIG GET maxmemory maxmemory", "[maxmemory 0]" },
        .{ "CONFIG GET maxmemory-s*", "[maxmemory-samples 5]" },
        .{ "CONFIG GET MAXMEMORY-S*", "[maxmemory-samples 5]" },
        .{ "CONFIG GET nothing*", "[]" },
        .{ "CONFIG GET timeout tcp-backlog", "[timeout 0 tcp-backlog 511]" },
        .{ "CONFIG SET lua-time-limit 7", "OK" },
        .{ "CONFIG GET busy-reply-threshold", "[busy-reply-threshold 7]" },
        .{ "CONFIG GET *a-time-limit busy*", "[busy-reply-threshold 7 lua-time-limit 7]" },
        .{ "CONFIG GET", "ERR wrong number of arguments for 'config|get' command" },
        .{ "CONFIG", "ERR wrong number of arguments for 'config' command" },
    });
}

test "DEBUG and MODULE LOAD run only where the server was started for them" {
    const refusal = "ERR DEBUG command not allowed. If the enable-debug-command option is set to " ++
        "\"local\", you can run it from a local connection, otherwise you need to set this " ++
        "option in the configuration file, and then restart the server.";
    const no_module = "ERR MODULE command not allowed. If the enable-module-command option is " ++
        "set to \"local\", you can run it from a local connection, otherwise you need to set " ++
        "this option in the configuration file, and then restart the server.";
    try expect(&.{
        .{ "CONFIG GET enable-debug-command", "[enable-debug-command no]" },
        .{ "DEBUG SLEEP 0", refusal },
        .{ "DEBUG", "ERR wrong number of arguments for 'debug' command" },
        .{ "CONFIG SET enable-debug-command yes", failed ++
            "'enable-debug-command') - can't set immutable config" },
        .{ "MODULE LOAD /nowhere", no_module },
        .{ "MODULE UNLOAD nothing", no_module },
        .{ "MODULE LIST", "[]" },
        .{ "MULTI", "OK" },
        .{ "DEBUG SLEEP 0", refusal },
        .{ "EXEC", "EXECABORT Transaction discarded because of previous errors." },
    });
    for ([_][]const u8{ "yes", "local" }) |choice| {
        var running: Running = undefined;
        try running.start();
        defer running.deinit();
        try running.server.state.config.setAtStart("enable-debug-command", choice);
        try running.server.state.config.setAtStart("enable-module-command", choice);
        const client = try running.connect();
        defer client.close(testing.io);
        try answers.expect(client, &.{
            .{ "DEBUG SLEEP 0", "OK" },
            .{ "MODULE UNLOAD nothing", "ERR No such module with that name" },
        });
    }
}

test "CONFIG SET takes what Redis takes, and says as Redis what is wrong" {
    try expect(&.{
        .{ "CONFIG SET maxmemory 1gb timeout 9", "OK" },
        .{ "CONFIG GET maxmemory timeout", "[maxmemory 1073741824 timeout 9]" },
        .{ "CONFIG SET maxmemory 1 nope 1", "ERR Unknown option or number of arguments for " ++
            "CONFIG SET - 'nope'" },
        .{ "CONFIG SET maxmemory 1 timeout", "ERR syntax error" },
        .{ "CONFIG SET timeout 1 timeout 2", failed ++ "'timeout') - duplicate parameter" },
        .{ "CONFIG SET timeout x", failed ++ "'timeout') - argument couldn't be parsed into an " ++
            "integer" },
        .{ "CONFIG SET maxmemory 1 timeout -1", failed ++ "'timeout') - argument must be " ++
            "between 0 and 2147483647 inclusive" },
        .{ "CONFIG SET maxmemory 1 appendfsync x", failed ++ "'appendfsync') - argument(s) must " ++
            "be one of the following: everysec, always, no" },
        .{ "CONFIG SET lazyfree-lazy-expire 1", failed ++ "'lazyfree-lazy-expire') - argument " ++
            "must be 'yes' or 'no'" },
        .{ "CONFIG SET proto-max-bulk-len 513mb", failed ++ "'proto-max-bulk-len') - argument " ++
            "must be between 1048576 and 536870912 inclusive" },
        .{ "CONFIG SET proto-max-bulk-len 512mb", "OK" },
        .{ "CONFIG SET maxmemory 1 port 1", failed ++ "'port') - can't set immutable config" },
        .{ "CONFIG GET maxmemory timeout", "[maxmemory 1073741824 timeout 9]" },
        .{ "CONFIG GET client-output-buffer-limit", "[client-output-buffer-limit normal 0 0 0 " ++
            "slave 268435456 67108864 60 pubsub 33554432 8388608 60]" },
        .{ "CONFIG SET client-output-buffer-limit normal^1mb^0^0", "OK" },
        .{ "CONFIG GET client-output-buffer-limit", "[client-output-buffer-limit " ++
            "normal 1048576 0 0 slave" },
        .{ "CONFIG SET client-output-buffer-limit normal^1mb", failed ++ "'client-output-" ++
            "buffer-limit') - Wrong number of arguments in buffer limit configuration." },
        .{ "CONFIG SET notify-keyspace-events KQ", failed ++ "'notify-keyspace-events') - " ++
            "Invalid event class character. Use 'Ag$lshzxeKEtmdn'." },
        .{ "CONFIG SET notify-keyspace-events KEA", "OK" },
        .{ "CONFIG GET notify-keyspace-events", "[notify-keyspace-events AKE]" },
    });
}

test "a setting that does nothing here is refused, and what the server does is taken" {
    const nothing = "in this server, which has nothing to choose there";
    try expect(&.{
        .{ "CONFIG SET save ", "OK" },
        .{ "CONFIG SET appendonly yes", "OK" },
        .{ "CONFIG SET appendonly no", failed ++ "'appendonly') - it is always 'yes' " ++ nothing },
        .{ "CONFIG SET hz 10 maxmemory-clients 0", "OK" },
        .{ "CONFIG SET hz 100", failed ++ "'hz') - it is always '10' " ++ nothing },
        .{ "CONFIG SET maxmemory-clients 1mb", failed ++ "'maxmemory-clients') - it is " ++
            "always '0' " ++ nothing },
        .{ "CONFIG GET appendonly hz", "[appendonly yes hz 10]" },
        .{ "CONFIG REWRITE", "ERR The server is running without a config file" },
    });
}

test "a value longer than proto-max-bulk-len ends the connection before it arrives" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    const start = "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n";
    const value: [1048577]u8 = @splat('v');
    try running_server.write_all(client, start ++ "$1048577\r\n");
    try running_server.write_all(client, &value);
    try running_server.write_all(client, "\r\n");
    try running_server.expect_reply(client, "+OK\r\n");
    try answers.expect(client, &.{.{ "CONFIG SET proto-max-bulk-len 1mb", "OK" }});
    try running_server.write_all(client, start ++ "$1048577\r\n");
    try running_server.expect_reply(client, "-ERR Protocol error: invalid bulk length\r\n");
}
