//! The commands of hashes, with what Redis answers.

const std = @import("std");
const testing = std.testing;
const answers = @import("answers.zig");
const running_server = @import("running_server.zig");

const Running = running_server.Running;
const exchange = running_server.exchange;

const not_an_integer = "ERR value is not an integer or out of range";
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

test "fields go into a hash and come out in their order" {
    try expectAnswers(&.{
        .{ "HSET h d 1 b 2 a 3 c 4", "4" },
        .{ "HSET h b 5 e 6", "1" },
        .{ "HGETALL h", "[d 1 b 5 a 3 c 4 e 6]" },
        .{ "HDEL h a none", "1" },
        .{ "HKEYS h", "[d b c e]" },
        .{ "HVALS h", "[1 5 4 6]" },
        .{ "HMGET h b none d", "[5 nil 1]" },
        .{ "HGET h none", "nil" },
        .{ "HLEN h", "4" },
        .{ "HSTRLEN h b", "1" },
        .{ "HSTRLEN h none", "0" },
        .{ "HEXISTS h b", "1" },
        .{ "HEXISTS h none", "0" },
        .{ "HSETNX h b 7", "0" },
        .{ "HSETNX h f 7", "1" },
        .{ "HMSET h f 8 f 9", "OK" },
        .{ "HGET h f", "9" },
        .{ "HSET h a", "ERR wrong number of arguments for 'hset' command" },
        .{ "HMSET h a 1 b", "ERR wrong number of arguments for 'hmset' command" },
        .{ "HDEL h b c d e f", "5" },
        .{ "EXISTS h", "0" },
        .{ "HGETALL h", "[]" },
        .{ "HKEYS h", "[]" },
        .{ "HMGET h a b", "[nil nil]" },
        .{ "HDEL h a", "0" },
    });
}

test "a key of another type is no hash" {
    try expectAnswers(&.{
        .{ "SET s v", "OK" },
        .{ "HSET s a 1", wrong_type },
        .{ "HSETNX s a 1", wrong_type },
        .{ "HGET s a", wrong_type },
        .{ "HMGET s a", wrong_type },
        .{ "HGETALL s", wrong_type },
        .{ "HKEYS s", wrong_type },
        .{ "HVALS s", wrong_type },
        .{ "HLEN s", wrong_type },
        .{ "HSTRLEN s a", wrong_type },
        .{ "HEXISTS s a", wrong_type },
        .{ "HRANDFIELD s", wrong_type },
        .{ "HDEL s a", wrong_type },
        .{ "HINCRBY s a 1", wrong_type },
        .{ "HINCRBYFLOAT s a 1", wrong_type },
        .{ "GET s", "v" },
    });
}

test "numbers in fields" {
    try expectAnswers(&.{
        .{ "HINCRBY h n 5", "5" },
        .{ "HINCRBY h n -7", "-2" },
        .{ "HINCRBY h n 1.5", not_an_integer },
        .{ "HINCRBY h n -9223372036854775808", "ERR increment or decrement would overflow" },
        .{ "HINCRBYFLOAT h n 0.1", "-1.9" },
        .{ "HINCRBY h n 1", "ERR hash value is not an integer" },
        .{ "HINCRBYFLOAT h n x", "ERR value is not a valid float" },
        .{ "HINCRBYFLOAT h n inf", "ERR value is NaN or Infinity" },
        .{ "HSET h t text", "1" },
        .{ "HINCRBYFLOAT h t 1", "ERR hash value is not a float" },
        .{ "HINCRBY none n x", not_an_integer },
        .{ "EXISTS none", "0" },
    });
}

test "HRANDFIELD chooses among the fields" {
    try expectAnswers(&.{
        .{ "HRANDFIELD none", "nil" },
        .{ "HRANDFIELD none 3", "[]" },
        .{ "HRANDFIELD none 9223372036854775807", "[]" },
        .{ "HRANDFIELD none 9223372036854775807 WITHVALUES", "ERR value is out of range" },
        .{ "HRANDFIELD none -9223372036854775808", "ERR value is out of range, value must be" },
        .{ "HSET h a 1", "1" },
        .{ "HRANDFIELD h", "a" },
        .{ "HRANDFIELD h 5", "[a]" },
        .{ "HRANDFIELD h -3", "[a a a]" },
        .{ "HRANDFIELD h 0", "[]" },
        .{ "HRANDFIELD h -2 WITHVALUES", "[a 1 a 1]" },
        .{ "HRANDFIELD h x", not_an_integer },
        .{ "HRANDFIELD h 1 WITHSCORES", syntax_error },
        .{ "HRANDFIELD h 1 WITHVALUES x", syntax_error },
    });
}

// Redis has these from version 7.4 and 8.0 on
test "fields expire by themselves" {
    const no_fields = "ERR Mandatory argument FIELDS is missing or not at the right position";
    const wrong_count = "ERR The `numfields` parameter must match the number of arguments";
    try expectAnswers(&.{
        .{ "HSET h a 1 b 2 c 3", "3" },
        .{ "HEXPIRE h 100 FIELDS 3 a b none", "[1 1 -2]" },
        .{ "HTTL h FIELDS 3 a c none", "[100 -1 -2]" },
        .{ "HEXPIRE h 200 NX FIELDS 2 a c", "[0 1]" },
        .{ "HEXPIRE h 50 GT FIELDS 1 a", "[0]" },
        .{ "HEXPIRE h 50 LT FIELDS 1 a", "[1]" },
        .{ "HPEXPIREAT h 99999999999999 XX FIELDS 1 a", "ERR invalid expire time in" },
        .{ "HPEXPIREAT h 9999999999999 XX FIELDS 1 a", "[1]" },
        .{ "HEXPIRETIME h FIELDS 1 a", "[10000000000]" },
        .{ "HPEXPIRETIME h FIELDS 1 a", "[9999999999999]" },
        .{ "HPERSIST h FIELDS 3 a a none", "[1 -1 -2]" },
        .{ "HPERSIST h FIELDS 1 a", "[-1]" },
        .{ "HSET h b 4", "0" },
        .{ "HTTL h FIELDS 1 b", "[-1]" },
        .{ "HINCRBY h c 1", "4" },
        .{ "HTTL h FIELDS 1 c", "[200]" },
        .{ "HEXPIRE h 0 FIELDS 2 a none", "[2 -2]" },
        .{ "HKEYS h", "[b c]" },
        .{ "HEXPIRE none 1 FIELDS 1 a", "[-2]" },
        .{ "HTTL none FIELDS 1 a", "[-2]" },
        .{ "HEXPIRE h -1 FIELDS 1 a", "ERR invalid expire time, must be >= 0" },
        .{ "HEXPIRE h 1 FIELD 1 a", no_fields },
        .{ "HEXPIRE h 1 FIELDS 2 a", wrong_count },
        .{ "HTTL h FIELDS 0 a", "ERR Number of fields must be a positive integer" },
        .{ "HPEXPIREAT h 1 FIELDS 2 b c", "[2 2]" },
        .{ "EXISTS h", "0" },
    });
}

test "fields are read and set together with their expiry" {
    try expectAnswers(&.{
        .{ "HSETEX h EX 100 FIELDS 2 a 1 b 2", "1" },
        .{ "HTTL h FIELDS 2 a b", "[100 100]" },
        .{ "HSETEX h FNX FIELDS 2 c 1 a 2", "0" },
        .{ "HSETEX h FXX FIELDS 2 c 1 a 2", "0" },
        .{ "HSETEX h FXX KEEPTTL FIELDS 1 a 3", "1" },
        .{ "HSETEX h FIELDS 1 b 4", "1" },
        .{ "HTTL h FIELDS 2 a b", "[100 -1]" },
        .{ "HGETEX h FIELDS 3 a b none", "[3 4 nil]" },
        .{ "HGETEX h PERSIST FIELDS 1 a", "[3]" },
        .{ "HGETEX h EX 50 FIELDS 1 b", "[4]" },
        .{ "HTTL h FIELDS 2 a b", "[-1 50]" },
        .{ "HGETDEL h FIELDS 2 a none", "[3 nil]" },
        .{ "HGETDEL none FIELDS 1 a", "[nil]" },
        .{ "HGETEX none EX 1 FIELDS 1 a", "[nil]" },
        .{ "HSETEX h PXAT 1 FIELDS 2 a 1 c 1", "1" },
        .{ "HGETALL h", "[b 4]" },
        .{ "HGETEX h PXAT 1 FIELDS 1 b", "[4]" },
        .{ "EXISTS h", "0" },
        .{ "HSETEX h FNX FXX FIELDS 1 a 1", "ERR Only one of FXX or FNX" },
        .{ "HSETEX h EX 1 KEEPTTL FIELDS 1 a 1", "ERR Only one of EX, PX, EXAT, PXAT or KEEPTTL" },
        .{ "HGETEX h EX 1 PERSIST FIELDS 1 a", "ERR Only one of EX, PX, EXAT, PXAT or PERSIST" },
        .{ "HGETEX h KEEPTTL FIELDS 1 a", syntax_error },
        .{ "HSETEX h EX x FIELDS 1 a 1", not_an_integer },
        .{ "HSETEX h FIELDS 2 a 1", "ERR The `numfields` parameter must match" },
        .{ "EXISTS h", "0" },
    });
}

test "a client that speaks RESP3 gets maps and pairs" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try running_server.speak_resp3(client);
    try exchange(client, "HSET h a 1\r\n", ":1\r\n");
    const field = "$1\r\na\r\n";
    try exchange(client, "HGETALL h\r\n", "%1\r\n" ++ field ++ "$1\r\n1\r\n");
    try exchange(client, "HGETALL none\r\n", "%0\r\n");
    try exchange(client, "HKEYS h\r\n", "*1\r\n" ++ field);
    try exchange(client, "HRANDFIELD h 1\r\n", "*1\r\n" ++ field);
    const pair = "*1\r\n*2\r\n" ++ field ++ "$1\r\n1\r\n";
    try exchange(client, "HRANDFIELD h 1 WITHVALUES\r\n", pair);
    try exchange(client, "HINCRBYFLOAT h a 0.5\r\n", "$3\r\n1.5\r\n");
}
