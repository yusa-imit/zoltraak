//! The commands of lists and sets, with what Redis answers.

const std = @import("std");
const testing = std.testing;
const answers = @import("answers.zig");
const running_server = @import("running_server.zig");

const Running = running_server.Running;

fn expectAnswers(cases: []const answers.Case) !void {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try answers.expect(client, cases);
}

test "an element that cannot arrive stays where it is" {
    const wrong_type = "WRONGTYPE Operation against a key holding the wrong kind of value";
    try expectAnswers(&.{
        .{ "RPUSH l a b c", "3" },
        .{ "SET s v", "OK" },
        .{ "LMOVE l s LEFT RIGHT", wrong_type },
        .{ "RPOPLPUSH l s", wrong_type },
        .{ "BLMOVE l s LEFT LEFT 0", wrong_type },
        .{ "BRPOPLPUSH l s 0", wrong_type },
        .{ "LRANGE l 0 -1", "[a b c]" },
        .{ "GET s", "v" },
        .{ "SADD m 1", "1" },
        .{ "SMOVE m s 1", wrong_type },
        .{ "SMEMBERS m", "[1]" },
        // Nothing is moved, so the type of the destination does not matter
        .{ "LMOVE none s LEFT RIGHT", "nil" },
        .{ "SMOVE none s 1", "0" },
        .{ "SMOVE m s 2", wrong_type },
    });
}

test "an element can move inside one key" {
    try expectAnswers(&.{
        .{ "RPUSH l a b c", "3" },
        .{ "LMOVE l l LEFT RIGHT", "a" },
        .{ "LRANGE l 0 -1", "[b c a]" },
        .{ "RPOPLPUSH l l", "a" },
        .{ "LRANGE l 0 -1", "[a b c]" },
        .{ "RPUSH one a", "1" },
        .{ "RPOPLPUSH one one", "a" },
        .{ "LRANGE one 0 -1", "[a]" },
        .{ "SADD m x", "1" },
        .{ "SMOVE m m x", "1" },
        .{ "SMOVE m m y", "0" },
        .{ "SMEMBERS m", "[x]" },
    });
}

test "an empty result removes the key" {
    try expectAnswers(&.{
        .{ "SADD a 1 2", "2" },
        .{ "SADD b 3", "1" },
        .{ "SET d old", "OK" },
        .{ "SINTERSTORE d a b", "0" },
        .{ "EXISTS d", "0" },
        .{ "SET d old", "OK" },
        .{ "SDIFFSTORE d a a", "0" },
        .{ "EXISTS d", "0" },
        .{ "RPUSH d old", "1" },
        .{ "SUNIONSTORE d none", "0" },
        .{ "EXISTS d", "0" },
        .{ "SUNIONSTORE d a b", "3" },
        .{ "SUNIONSTORE a a a", "2" },
        .{ "SREM b 3 4", "1" },
        .{ "EXISTS b", "0" },
        .{ "SPOP a 5", "[" },
        .{ "EXISTS a", "0" },
        .{ "RPUSH l a b", "2" },
        .{ "LTRIM l 5 9", "OK" },
        .{ "EXISTS l", "0" },
        .{ "RPUSH l a a", "2" },
        .{ "LREM l 0 a", "2" },
        .{ "EXISTS l", "0" },
        .{ "KEYS *", "[d]" },
    });
}

test "a command with a wrong word changes nothing" {
    const not_an_integer = "ERR value is not an integer or out of range";
    try expectAnswers(&.{
        .{ "RPUSH l a b c", "3" },
        .{ "LPOP l x", "ERR value is out of range, must be positive" },
        .{ "LPOP l -1", "ERR value is out of range, must be positive" },
        .{ "LTRIM l 0 x", not_an_integer },
        .{ "LSET l 9 x", "ERR index out of range" },
        .{ "LSET none 0 x", "ERR no such key" },
        .{ "LINSERT l NEAR a x", "ERR syntax error" },
        .{ "LMPOP 1 l UP", "ERR syntax error" },
        .{ "LMPOP 0 l LEFT", "ERR numkeys should be greater than 0" },
        .{ "LMPOP 1 l LEFT COUNT 0", "ERR count should be greater than 0" },
        .{ "LMPOP 1 l LEFT COUNT 1 COUNT 1", "ERR syntax error" },
        .{ "BLPOP l x", "ERR timeout is not a float or out of range" },
        .{ "BLPOP l -1", "ERR timeout is negative" },
        .{ "LPOS l a RANK 0", "ERR RANK can't be zero" },
        .{ "LPOS l a COUNT -1", "ERR COUNT can't be negative" },
        .{ "LRANGE l 0 -1", "[a b c]" },
        .{ "SADD m 1 2 3", "3" },
        .{ "SPOP m -1", "ERR value is out of range, must be positive" },
        .{ "SPOP m 1 2", "ERR syntax error" },
        .{ "SRANDMEMBER m x", not_an_integer },
        .{ "SINTERCARD 1 m LIMIT -1", "ERR LIMIT can't be negative" },
        .{ "SINTERCARD 1 m UNKNOWN", "ERR syntax error" },
        .{ "SINTERCARD 1 m LIMIT 5 GARBAGE", "ERR syntax error" },
        .{ "SINTERCARD 2 m", "ERR Number of keys can't be greater than number of args" },
        .{ "SCARD m", "3" },
    });
}

test "the ends, the positions and the counts" {
    try expectAnswers(&.{
        .{ "RPUSH l a b c a b c a", "7" },
        .{ "LPOS l a RANK -1 COUNT 0", "[6 3 0]" },
        .{ "LPOS l a RANK -2 COUNT 0", "[3 0]" },
        .{ "LPOS l a RANK 2 COUNT 0", "[3 6]" },
        .{ "LPOS l a COUNT 0 MAXLEN 4", "[0 3]" },
        .{ "LPOS l x COUNT 0", "[]" },
        .{ "LPOS l x", "nil" },
        .{ "LINDEX l -2", "c" },
        .{ "LRANGE l -3 -2", "[b c]" },
        .{ "LINSERT l BEFORE c x", "8" },
        .{ "LINSERT l AFTER none x", "-1" },
        .{ "LREM l -2 a", "2" },
        .{ "LREM l 1 b", "1" },
        .{ "LRANGE l 0 -1", "[a x c b c]" },
        .{ "LMPOP 2 none l RIGHT COUNT 2", "[l [c b]]" },
        .{ "LMPOP 2 none other LEFT", "nil" },
        .{ "BLMPOP 0 2 none l LEFT COUNT 9", "[l [a x c]]" },
        .{ "BLMPOP 0.01 1 l LEFT", "nil" },
        .{ "LPOP l 0", "nil" },
        .{ "LPUSHX l a", "0" },
        .{ "SADD m 3 1 2", "3" },
        .{ "SMEMBERS m", "[1 2 3]" },
        .{ "SMISMEMBER m 1 9", "[1 0]" },
        .{ "SADD n 2 3 4", "3" },
        .{ "SINTER m n", "[2 3]" },
        .{ "SDIFF m n", "[1]" },
        .{ "SINTERCARD 2 m n", "2" },
        .{ "SINTERCARD 2 m n LIMIT 1", "1" },
        .{ "SRANDMEMBER m 0", "[]" },
        .{ "SPOP m 0", "[]" },
        .{ "SPOP none 2", "[]" },
        .{ "SPOP none", "nil" },
    });
}

test "a set is stored as Redis 7.2 would store it" {
    const long = "a_member_that_has_more_than_sixty_four_bytes_does_not_fit_into_it";
    try expectAnswers(&.{
        .{ "SADD m 1 2 -9223372036854775808", "3" },
        .{ "OBJECT ENCODING m", "intset" },
        // Not how an integer is written, so it is a text and not the number 1
        .{ "SADD m 01", "1" },
        .{ "SCARD m", "4" },
        .{ "SISMEMBER m 1", "1" },
        .{ "SISMEMBER m +1", "0" },
        .{ "OBJECT ENCODING m", "listpack" },
        .{ "CONFIG SET set-max-intset-entries 2", "OK" },
        .{ "SADD n 1 2 3", "3" },
        .{ "OBJECT ENCODING n", "listpack" },
        .{ "SADD o " ++ long, "1" },
        .{ "OBJECT ENCODING o", "hashtable" },
    });
}
