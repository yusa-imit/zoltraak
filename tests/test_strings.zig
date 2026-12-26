//! The commands of strings, with what Redis answers.

const std = @import("std");
const testing = std.testing;
const answers = @import("answers.zig");
const running_server = @import("running_server.zig");

const Running = running_server.Running;
const exchange = running_server.exchange;

const invalid_time = "ERR invalid expire time in ";
const not_an_integer = "ERR value is not an integer or out of range";
const not_a_float = "ERR value is not a valid float";
const syntax_error = "ERR syntax error";
const wrong_type = "WRONGTYPE Operation against a key holding the wrong kind of value";

fn expectAnswers(cases: []const answers.Case) !void {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try answers.expect(client, cases);
}

test "SET minds its options" {
    try expectAnswers(&.{
        .{ "SET k a XX", "nil" },
        .{ "SET k a NX", "OK" },
        .{ "SET k b NX", "nil" },
        .{ "SET k b NX GET", "a" },
        .{ "SET k b XX GET", "a" },
        .{ "SET none b XX GET", "nil" },
        .{ "EXISTS none", "0" },
        .{ "SET k c EX 100", "OK" },
        .{ "SET k d KEEPTTL", "OK" },
        .{ "TTL k", "100" },
        .{ "SET k e", "OK" },
        .{ "TTL k", "-1" },
        .{ "SET k e EX 10 EX 200", "OK" },
        .{ "TTL k", "200" },
        .{ "SET k f PXAT 99999999999999", "OK" },
        .{ "PEXPIRETIME k", "99999999999999" },
        .{ "SET k f EXAT 1", "OK" },
        .{ "GET k", "nil" },
        .{ "SET k a NX XX", syntax_error },
        .{ "SET k a EX 1 KEEPTTL", syntax_error },
        .{ "SET k a EX 1 PX 1", syntax_error },
        .{ "SET k a EX", syntax_error },
        .{ "SET k a PERSIST", syntax_error },
        .{ "SET k a EX x FOO", syntax_error },
        .{ "SET k a EX x", not_an_integer },
        .{ "SET k a EX 0", invalid_time ++ "'set' command" },
        .{ "SET k a EXAT -1", invalid_time ++ "'set' command" },
        .{ "SET k a EX 9223372036854775807", invalid_time ++ "'set' command" },
        .{ "SETEX k 0 a", invalid_time ++ "'setex' command" },
        .{ "PSETEX k -1 a", invalid_time ++ "'psetex' command" },
        .{ "EXISTS k", "0" },
    });
}

test "a new value takes the place of any other, but is not read from it" {
    try expectAnswers(&.{
        .{ "RPUSH l a", "1" },
        .{ "GET l", wrong_type },
        .{ "GETSET l a", wrong_type },
        .{ "GETDEL l", wrong_type },
        .{ "GETEX l", wrong_type },
        .{ "SET l a GET", wrong_type },
        .{ "STRLEN l", wrong_type },
        .{ "INCR l", wrong_type },
        .{ "APPEND l a", wrong_type },
        .{ "GETRANGE l 0 1", wrong_type },
        .{ "SETRANGE l 0 a", wrong_type },
        .{ "MGET l none", "[nil nil]" },
        .{ "LRANGE l 0 -1", "[a]" },
        .{ "SETNX l a", "0" },
        .{ "SET l a", "OK" },
        .{ "GETSET l b", "a" },
        .{ "GETSET new b", "nil" },
        .{ "MGET l new", "[b b]" },
        .{ "GETDEL l", "b" },
        .{ "GETDEL l", "nil" },
        .{ "MSET a 1 b 2 a 3", "OK" },
        .{ "MSETNX c 1 a 2", "0" },
        .{ "MSETNX c 1 d 2", "1" },
        .{ "MGET a b c d", "[3 2 1 2]" },
        .{ "MSET a 1 b", "ERR wrong number of arguments for 'mset' command" },
    });
}

test "GETEX changes only when the key expires" {
    try expectAnswers(&.{
        .{ "GETEX k EX 0", "nil" },
        .{ "SET k a", "OK" },
        .{ "GETEX k EX 100", "a" },
        .{ "TTL k", "100" },
        .{ "GETEX k", "a" },
        .{ "TTL k", "100" },
        .{ "GETEX k PERSIST", "a" },
        .{ "TTL k", "-1" },
        .{ "GETEX k EX 0", invalid_time ++ "'getex' command" },
        .{ "GETEX k PERSIST EX 1", syntax_error },
        .{ "GETEX k KEEPTTL", syntax_error },
        .{ "GETEX k NX", syntax_error },
        .{ "GETEX k PXAT 1", "a" },
        .{ "EXISTS k", "0" },
    });
}

test "numbers in strings" {
    const overflow = "ERR increment or decrement would overflow";
    try expectAnswers(&.{
        .{ "INCR n", "1" },
        .{ "DECR n", "0" },
        .{ "EXPIRE n 100", "1" },
        .{ "INCRBY n 9223372036854775807", "9223372036854775807" },
        .{ "TTL n", "100" },
        .{ "INCR n", overflow },
        .{ "DECRBY n -1", overflow },
        .{ "DECRBY n -9223372036854775808", "ERR decrement would overflow" },
        .{ "INCRBY n 1.5", not_an_integer },
        .{ "SET n 01", "OK" },
        .{ "INCR n", not_an_integer },
        .{ "INCRBYFLOAT n 1.5", "2.5" },
        .{ "INCRBYFLOAT f 0.1", "0.1" },
        .{ "INCRBYFLOAT f 0.2", "0.3" },
        .{ "INCRBYFLOAT f 5e1", "50.3" },
        .{ "INCRBYFLOAT f x", not_a_float },
        .{ "INCRBYFLOAT f nan", not_a_float },
        .{ "INCRBYFLOAT f inf", "ERR increment would produce NaN or Infinity" },
        .{ "SET n text", "OK" },
        .{ "INCRBYFLOAT n 1", not_a_float },
        .{ "GET f", "50.3" },
    });
}

test "parts of strings" {
    const too_long = "ERR string exceeds maximum allowed size (proto-max-bulk-len)";
    try expectAnswers(&.{
        .{ "APPEND k hello", "5" },
        .{ "EXPIRE k 100", "1" },
        .{ "APPEND k world", "10" },
        .{ "TTL k", "100" },
        .{ "STRLEN k", "10" },
        .{ "GETRANGE k 0 4", "hello" },
        .{ "GETRANGE k -5 -1", "world" },
        .{ "GETRANGE k -100 1", "he" },
        .{ "GETRANGE k 8 100", "ld" },
        .{ "GETRANGE k 0 -100", "h" },
        .{ "GETRANGE k -99 -100", "" },
        .{ "GETRANGE k 5 4", "" },
        .{ "SUBSTR k 1 2", "el" },
        .{ "GETRANGE none 0 -1", "" },
        .{ "GETRANGE k 0 x", not_an_integer },
        .{ "SETRANGE k 5 W", "10" },
        .{ "SETRANGE k 9 dle", "12" },
        .{ "GET k", "helloWorldle" },
        .{ "SETRANGE k 100 ", "12" },
        .{ "SETRANGE none 100 ", "0" },
        .{ "EXISTS none", "0" },
        .{ "SETRANGE new 2 a", "3" },
        .{ "BITCOUNT new 0 1", "0" },
        .{ "SETRANGE k -1 a", "ERR offset is out of range" },
        .{ "SETRANGE k 536870912 a", too_long },
        .{ "CONFIG SET proto-max-bulk-len 1048576", "OK" },
        .{ "SETRANGE k 1048576 a", too_long },
        .{ "SETRANGE k 1048575 a", "1048576" },
        .{ "APPEND k a", too_long },
        .{ "APPEND none ", "0" },
        .{ "EXISTS none", "1" },
    });
}

test "LCS finds what two strings have in common" {
    const ranges = "[matches [[[4 7] [5 8]] [[2 3] [0 1]]] len 6]";
    const with_lengths = "[matches [[[4 7] [5 8] 4]] len 6]";
    try expectAnswers(&.{
        .{ "MSET a ohmytext b mynewtext c 123", "OK" },
        .{ "LCS a b", "mytext" },
        .{ "LCS a b LEN", "6" },
        .{ "LCS a b IDX", ranges },
        .{ "LCS a b IDX MINMATCHLEN 4 WITHMATCHLEN", with_lengths },
        .{ "LCS a b IDX MINMATCHLEN 5", "[matches [] len 6]" },
        .{ "LCS a c", "" },
        .{ "LCS a none IDX", "[matches [] len 0]" },
        .{ "LCS a b IDX LEN", "ERR If you want both the length and indexes" },
        .{ "LCS a b MINMATCHLEN", syntax_error },
        .{ "RPUSH l a", "1" },
        .{ "LCS a l", "ERR The specified keys must contain string values" },
    });
}

// Redis has these from version 8.4 on
test "a value is compared before it goes, and many are set at once" {
    const hash = "65cd25028f98f158";
    try expectAnswers(&.{
        .{ "SET k 1", "OK" },
        .{ "DIGEST k", hash },
        .{ "DIGEST none", "nil" },
        .{ "DELEX k IFEQ 2", "0" },
        .{ "DELEX k IFNE 1", "0" },
        .{ "DELEX k IFDEQ 0000000000000000", "0" },
        .{ "DELEX k IFDNE " ++ hash, "0" },
        .{ "DELEX k IFDEQ " ++ hash, "1" },
        .{ "DELEX k IFNE 1", "0" },
        .{ "MSETEX 2 a 1 b 2 NX EX 100", "1" },
        .{ "TTL b", "100" },
        .{ "MSETEX 2 a 3 c 4 NX", "0" },
        .{ "MSETEX 2 a 3 c 4 XX", "0" },
        .{ "MSETEX 2 a 3 b 4 XX KEEPTTL", "1" },
        .{ "MGET a b c", "[3 4 nil]" },
        .{ "TTL a", "100" },
        .{ "MSETEX 0 a 1", "ERR invalid numkeys value" },
        .{ "MSETEX 2 a 1", "ERR wrong number of key-value pairs" },
        .{ "MSETEX 1 a 1 b 2", syntax_error },
        .{ "DELEX a IFFOO 1", "ERR Invalid condition" },
        .{ "DELEX a", "1" },
        .{ "RPUSH l a", "1" },
        .{ "DELEX l IFEQ a", wrong_type },
        .{ "DELEX l", "1" },
    });
}

test "a transaction goes on if the keys that it watches have been read or refused" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const watcher = try running.connect();
    defer watcher.close(testing.io);
    const other = try running.connect();
    defer other.close(testing.io);
    try exchange(other, "SET k a\r\n", "+OK\r\n");
    for ([_]struct { []const u8, []const u8, bool }{
        .{ "GETEX k", "$1\r\na\r\n", false },
        .{ "GETEX k PERSIST", "$1\r\na\r\n", false },
        .{ "SET k b NX GET", "$1\r\na\r\n", false },
        .{ "SETBIT k 0 0", ":0\r\n", false },
        .{ "SETRANGE k 9 \"\"", ":1\r\n", false },
        .{ "SETRANGE k 0 a", ":1\r\n", true },
        .{ "GETEX k EX 100", "$1\r\na\r\n", true },
        .{ "GETEX k PERSIST", "$1\r\na\r\n", true },
        .{ "GETSET new b", "$-1\r\n", false },
        .{ "GETSET k b", "$1\r\na\r\n", true },
    }) |case| {
        const command, const reply, const is_change = case;
        try exchange(watcher, "WATCH k\r\n", "+OK\r\n");
        var line: [64]u8 = undefined;
        try exchange(other, try std.fmt.bufPrint(&line, "{s}\r\n", .{command}), reply);
        try exchange(watcher, "MULTI\r\n", "+OK\r\n");
        try exchange(watcher, "PING\r\n", "+QUEUED\r\n");
        errdefer std.debug.print("after {s}\n", .{command});
        try exchange(watcher, "EXEC\r\n", if (is_change) "*-1\r\n" else "*1\r\n+PONG\r\n");
    }
}
