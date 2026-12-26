//! What a server says about its commands, and about words that are none.

const std = @import("std");
const testing = std.testing;
const answers = @import("answers.zig");
const running_server = @import("running_server.zig");

const Running = running_server.Running;
const exchange = running_server.exchange;

fn expectAnswers(cases: []const answers.Case) !void {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try answers.expect(client, cases);
}

test "a command that cannot run says why" {
    try expectAnswers(&.{
        .{ "NOPE", "ERR unknown command 'NOPE', with args beginning with: " },
        .{ "nope a b", "ERR unknown command 'nope', with args beginning with: 'a' 'b' " },
        .{ "GET", "ERR wrong number of arguments for 'get' command" },
        .{ "GET a b", "ERR wrong number of arguments for 'get' command" },
        .{ "lpush l", "ERR wrong number of arguments for 'lpush' command" },
        .{ "MSET a", "ERR wrong number of arguments for 'mset' command" },
    });
}

test "a block with a command that cannot run is not executed" {
    const refused = "EXECABORT Transaction discarded because of previous errors.";
    try expectAnswers(&.{
        .{ "MULTI", "OK" },
        .{ "SET k v", "QUEUED" },
        .{ "NOPE", "ERR unknown command" },
        .{ "EXEC", refused },
        .{ "EXISTS k", "0" },
        .{ "MULTI", "OK" },
        .{ "GET", "ERR wrong number of arguments for 'get' command" },
        .{ "SET k v", "QUEUED" },
        .{ "EXEC", refused },
        .{ "EXISTS k", "0" },
        // The next block starts anew
        .{ "MULTI", "OK" },
        .{ "SET k v", "QUEUED" },
        .{ "EXEC", "[OK]" },
        // A command that fails when it runs does not undo the others
        .{ "MULTI", "OK" },
        .{ "LPUSH k a", "QUEUED" },
        .{ "SET k w", "QUEUED" },
        .{ "EXEC", "[" },
        .{ "GET k", "w" },
    });
}

test "COMMAND knows the keys of a command" {
    const no_keys = "ERR The command has no key arguments";
    try expectAnswers(&.{
        .{ "COMMAND GETKEYS SET k v", "[k]" },
        .{ "COMMAND GETKEYS MSET a 1 b 2", "[a b]" },
        .{ "COMMAND GETKEYS LMPOP 2 a b LEFT", "[a b]" },
        .{ "COMMAND GETKEYS ZUNIONSTORE d 2 a b", "[d a b]" },
        .{ "COMMAND GETKEYS SORT k STORE d", "[k d]" },
        .{ "COMMAND GETKEYS XREAD STREAMS a b 0 0", "[a b]" },
        .{ "COMMAND GETKEYS PING x", no_keys },
        .{ "COMMAND GETKEYS NOPE k", "ERR Invalid command specified" },
        .{ "COMMAND GETKEYS SET k", "ERR Invalid number of arguments specified for command" },
        .{ "COMMAND GETKEYSANDFLAGS LMOVE a b LEFT LEFT", "[[a [RW access delete]] [b [RW insert]]]" },
        .{ "COMMAND INFO nope", "[nil]" },
        .{ "COMMAND LIST FILTERBY PATTERN xread*", "[" },
        .{ "COMMAND LIST FILTERBY MODULE none", "[]" },
    });
}

test "COMMAND INFO marks sets for a client that speaks RESP3" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    const start = "*1\r\n*10\r\n$3\r\nget\r\n:2\r\n";
    const keys = ":1\r\n:1\r\n:1\r\n";
    const flags = "2\r\n+readonly\r\n+fast\r\n";
    const categories = "3\r\n+@read\r\n+@string\r\n+@fast\r\n";
    const empty = "*0\r\n*0\r\n*0\r\n";
    const old = start ++ "*" ++ flags ++ keys ++ "*" ++ categories ++ empty;
    try exchange(client, "COMMAND INFO get\r\n", old);
    try running_server.speak_resp3(client);
    const new = start ++ "~" ++ flags ++ keys ++ "~" ++ categories ++ empty;
    try exchange(client, "COMMAND INFO get\r\n", new);
}
