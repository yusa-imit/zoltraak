//! The commands of sorted sets, with what Redis answers.

const std = @import("std");
const testing = std.testing;
const answers = @import("answers.zig");
const running_server = @import("running_server.zig");
const stored_data = @import("stored_data.zig");

const Running = running_server.Running;
const exchange = running_server.exchange;

const not_a_float = "ERR value is not a valid float";
const wrong_type = "WRONGTYPE Operation against a key holding the wrong kind of value";

fn expectAnswers(cases: []const answers.Case) !void {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try answers.expect(client, cases);
}

test "ZADD minds its options" {
    const not_compatible = "ERR GT, LT, and/or NX options at the same time are not compatible";
    try expectAnswers(&.{
        .{ "ZADD z 1 a 2 b", "2" },
        .{ "ZADD z NX 5 a 5 c", "1" },
        .{ "ZADD z XX 6 b 6 d", "0" },
        .{ "ZADD z CH 1 a 7 b 7 d", "2" },
        .{ "ZADD z GT CH 0 a 8 b", "1" },
        .{ "ZADD z LT CH 0 a 9 b", "1" },
        .{ "ZADD z GT 3 e", "1" },
        .{ "ZRANGE z 0 -1 WITHSCORES", "[a 0 e 3 c 5 d 7 b 8]" },
        .{ "ZADD z INCR 1.5 a", "1.5" },
        .{ "ZADD z NX INCR 1 a", "nil" },
        .{ "ZADD z GT INCR -1 a", "nil" },
        .{ "ZADD z XX INCR 1 none", "nil" },
        .{ "ZINCRBY z 0 a", "1.5" },
        .{ "ZINCRBY z 2 new", "2" },
        .{ "ZADD none XX 1 a", "0" },
        .{ "EXISTS none", "0" },
        .{ "ZADD z NX XX 1 a", "ERR XX and NX options at the same time are not compatible" },
        .{ "ZADD z NX GT 1 a", not_compatible },
        .{ "ZADD z GT LT 1 a", not_compatible },
        .{ "ZADD z INCR 1 a 2 b", "ERR INCR option supports a single increment-element pair" },
        .{ "ZADD z 1 a 2", "ERR syntax error" },
        .{ "ZADD z NX CH", "ERR syntax error" },
        .{ "ZADD z 1 a x b", not_a_float },
        .{ "ZSCORE z a", "1.5" },
        .{ "SET s v", "OK" },
        .{ "ZADD s 1 a", wrong_type },
    });
}

test "a score is a number, which may be infinite" {
    const nan = "ERR resulting score is not a number (NaN)";
    try expectAnswers(&.{
        .{ "ZADD z nan a", not_a_float },
        .{ "ZADD z NaN a", not_a_float },
        .{ "ZINCRBY z nan a", not_a_float },
        .{ "EXISTS z", "0" },
        .{ "ZADD z +inf a -inf b 1e300 c", "3" },
        .{ "ZADD z INCR -inf a", nan },
        .{ "ZINCRBY z +inf b", nan },
        .{ "ZINCRBY z inf c", "inf" },
        .{ "ZRANGE z 0 -1 WITHSCORES", "[b -inf a inf c inf]" },
        .{ "ZRANGEBYSCORE z (-inf +inf", "[a c]" },
        // Infinity less infinity counts as zero here
        .{ "ZADD y -inf a 1 c", "2" },
        .{ "ZUNION 2 z y WITHSCORES", "[b -inf a 0 c inf]" },
        .{ "ZUNION 1 z WEIGHTS 0 WITHSCORES", "[a 0 b 0 c 0]" },
    });
}

test "a range goes both ways" {
    try expectAnswers(&.{
        .{ "ZADD z 1 a 2 b 2 c 3 d", "4" },
        .{ "ZRANGE z 0 1", "[a b]" },
        .{ "ZRANGE z 0 1 REV", "[d c]" },
        .{ "ZREVRANGE z 0 1 WITHSCORES", "[d 3 c 2]" },
        .{ "ZRANGE z 2 (1 BYSCORE", "[]" },
        .{ "ZRANGE z (1 2 BYSCORE", "[b c]" },
        .{ "ZRANGE z 3 (1 BYSCORE REV LIMIT 1 2", "[c b]" },
        .{ "ZREVRANGEBYSCORE z 3 1 LIMIT 0 1", "[d]" },
        .{ "ZRANGEBYSCORE z -inf inf LIMIT 1 -1", "[b c d]" },
        .{ "ZRANGEBYSCORE z -inf inf LIMIT -1 2", "[]" },
        .{ "ZRANK z c", "2" },
        .{ "ZREVRANK z c", "1" },
        .{ "ZRANK z none", "nil" },
        .{ "ZCOUNT z (1 (3", "2" },
        .{ "ZRANGE z 0 1 LIMIT 0 1", "ERR syntax error, LIMIT is only supported" },
        .{ "ZRANGE z [a [b BYLEX WITHSCORES", "ERR syntax error, WITHSCORES not supported" },
        .{ "ZREVRANGE z 0 1 REV", "ERR syntax error" },
        .{ "ZRANGE z 0 x", "ERR value is not an integer or out of range" },
        .{ "ZRANGE z a b BYSCORE", "ERR min or max is not a float" },
        .{ "ZRANGE z a b BYLEX", "ERR min or max not valid string range item" },
        .{ "ZADD l 0 a 0 b 0 c 0 d", "4" },
        .{ "ZRANGEBYLEX l (a [c", "[b c]" },
        .{ "ZREVRANGEBYLEX l + (b LIMIT 1 5", "[c]" },
        .{ "ZRANGE l [c - BYLEX REV", "[c b a]" },
        .{ "ZLEXCOUNT l - [b", "2" },
    });
}

test "a stored range takes the place of the destination" {
    try expectAnswers(&.{
        .{ "ZADD z 1 a 2 b 2 c 3 d", "4" },
        .{ "RPUSH d old", "1" },
        .{ "ZRANGESTORE d z 0 1 REV", "2" },
        .{ "ZRANGE d 0 -1 WITHSCORES", "[c 2 d 3]" },
        .{ "ZRANGESTORE d z 3 (2 BYSCORE REV", "1" },
        .{ "ZRANGE d 0 -1", "[d]" },
        .{ "ZRANGESTORE d z 1 5 BYSCORE LIMIT 1 2", "2" },
        .{ "ZRANGE d 0 -1", "[b c]" },
        .{ "ZRANGESTORE z z 0 1", "2" },
        .{ "ZRANGE z 0 -1", "[a b]" },
        .{ "ZRANGESTORE d z 5 9", "0" },
        .{ "EXISTS d", "0" },
        .{ "SET d old", "OK" },
        .{ "ZRANGESTORE d none 0 -1", "0" },
        .{ "EXISTS d", "0" },
        .{ "ZRANGESTORE d z 0 -1 WITHSCORES", "ERR syntax error" },
    });
}

test "removing the last member removes the key" {
    try expectAnswers(&.{
        .{ "ZADD z 1 a 2 b 3 c 4 d 5 e 6 f 7 g", "7" },
        .{ "ZREMRANGEBYRANK z -1 -1", "1" },
        .{ "ZREMRANGEBYSCORE z (4 5", "1" },
        .{ "ZREM z none d", "1" },
        .{ "ZPOPMAX z", "[f 6]" },
        .{ "ZPOPMIN z 2", "[a 1 b 2]" },
        .{ "ZPOPMIN z 0", "[]" },
        .{ "ZPOPMIN z 9", "[c 3]" },
        .{ "EXISTS z", "0" },
        .{ "ZPOPMIN z", "[]" },
        .{ "ZADD z 0 a 0 b 0 c", "3" },
        .{ "ZREMRANGEBYLEX z - +", "3" },
        .{ "EXISTS z", "0" },
        .{ "ZPOPMIN z x", "ERR value is out of range, must be positive" },
    });
}

test "ZMPOP and the commands that wait take the first key that is there" {
    try expectAnswers(&.{
        .{ "ZADD z 1 a 2 b 3 c 4 d 5 e", "5" },
        .{ "ZMPOP 2 none z MIN", "[z [[a 1]]]" },
        .{ "ZMPOP 2 none z MAX COUNT 2", "[z [[e 5] [d 4]]]" },
        .{ "ZMPOP 2 none other MIN", "nil" },
        .{ "BZPOPMAX none z 0", "[z c 3]" },
        .{ "BZMPOP 0 1 z MIN COUNT 9", "[z [[b 2]]]" },
        .{ "BZPOPMIN z 0.01", "nil" },
        .{ "BZMPOP 0.01 1 z MIN", "nil" },
        .{ "SET s v", "OK" },
        .{ "ZMPOP 2 s z MIN", wrong_type },
        .{ "BZPOPMIN s z 0", wrong_type },
        .{ "ZMPOP 1 z LEFT", "ERR syntax error" },
        .{ "ZMPOP 1 z MIN COUNT 0", "ERR count should be greater than 0" },
        .{ "ZMPOP 0 z MIN", "ERR numkeys should be greater than 0" },
    });
}

test "sorted sets and sets can be combined" {
    try expectAnswers(&.{
        .{ "ZADD a 1 x 2 y 3 z", "3" },
        .{ "ZADD b 10 y 20 z 30 w", "3" },
        .{ "SADD s y w", "2" },
        .{ "ZUNION 2 a b WITHSCORES", "[x 1 y 12 z 23 w 30]" },
        .{ "ZUNION 2 a b WEIGHTS 2 0.5 AGGREGATE MAX WITHSCORES", "[x 2 y 5 z 10 w 15]" },
        .{ "ZINTER 2 a b AGGREGATE MIN WITHSCORES", "[y 2 z 3]" },
        .{ "ZINTER 3 a b s WITHSCORES", "[y 13]" },
        .{ "ZDIFF 2 a s WITHSCORES", "[x 1 z 3]" },
        .{ "ZDIFF 2 s a", "[w]" },
        .{ "ZINTERCARD 2 a b", "2" },
        .{ "ZINTERCARD 2 a b LIMIT 1", "1" },
        .{ "ZINTERCARD 2 a none", "0" },
        .{ "SET d old", "OK" },
        .{ "ZUNIONSTORE d 2 a s", "4" },
        .{ "ZRANGE d 0 -1 WITHSCORES", "[w 1 x 1 y 3 z 3]" },
        .{ "ZINTERSTORE d 2 a none", "0" },
        .{ "EXISTS d", "0" },
        .{ "ZDIFFSTORE a 2 a b", "1" },
        .{ "ZRANGE a 0 -1", "[x]" },
        .{ "RPUSH l 1", "1" },
        .{ "ZUNION 2 a l", wrong_type },
        .{ "ZUNION 0 a", "ERR at least 1 input key is needed for 'zunion' command" },
        .{ "ZUNIONSTORE d 3 a b", "ERR syntax error" },
        .{ "ZUNION 2 a b WEIGHTS 1", "ERR syntax error" },
        .{ "ZUNION 1 a WEIGHTS x", "ERR weight value is not a float" },
        .{ "ZDIFF 1 a WEIGHTS 1", "ERR syntax error" },
        .{ "ZUNIONSTORE d 1 a WITHSCORES", "ERR syntax error" },
    });
}

test "a large set answers what a small one does" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    // The last one comes first, and there are ten for each score
    for (0..1000) |index| {
        defer _ = arena_state.reset(.retain_capacity);
        const number = 999 - index;
        var buffer: [64]u8 = undefined;
        const format = "ZADD z {d} m{d:0>3}";
        const line = try std.fmt.bufPrint(&buffer, format, .{ number / 10, number });
        _ = try stored_data.send(client, arena_state.allocator(), line);
    }
    try answers.expect(client, &.{
        .{ "ZCARD z", "1000" },
        .{ "ZRANGE z 498 501", "[m498 m499 m500 m501]" },
        .{ "ZRANGE z 0 1 REV WITHSCORES", "[m999 99 m998 99]" },
        .{ "ZRANGE z (49 50 BYSCORE LIMIT 9 100", "[m509]" },
        .{ "ZREVRANGEBYSCORE z 50 -inf LIMIT 9 3", "[m500 m499 m498]" },
        .{ "ZCOUNT z 10 (20", "100" },
        .{ "ZRANK z m777", "777" },
        .{ "ZREVRANK z m777", "222" },
        .{ "ZINCRBY z 0.5 m123", "12.5" },
        .{ "ZRANGE z 127 130", "[m128 m129 m123 m130]" },
        .{ "ZINCRBY z -100 m999", "-1" },
        .{ "ZRANGE z 0 1", "[m999 m000]" },
        .{ "ZPOPMIN z", "[m999 -1]" },
        .{ "ZPOPMAX z 2", "[m998 99 m997 99]" },
        .{ "ZREM z m500 m501 none", "2" },
        .{ "ZRANGESTORE some z 50 50 BYSCORE", "8" },
        .{ "ZRANGE some 0 0", "[m502]" },
        .{ "ZREMRANGEBYRANK z 10 -11", "975" },
        .{ "ZRANGE z 8 11", "[m008 m009 m987 m988]" },
        .{ "ZREMRANGEBYSCORE z 0 98", "13" },
        .{ "ZRANGE z 0 -1", "[m990 m991 m992 m993 m994 m995 m996]" },
        .{ "ZREMRANGEBYLEX z - +", "7" },
        .{ "EXISTS z", "0" },
    });
}

test "a client that speaks RESP3 gets pairs and numbers" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try running_server.speak_resp3(client);
    try exchange(client, "ZADD z 1.5 a\r\n", ":1\r\n");
    const pair = "*2\r\n$1\r\na\r\n,1.5\r\n";
    for ([_][]const u8{
        "ZRANGE z 0 -1 WITHSCORES\r\n",
        "ZREVRANGEBYSCORE z 2 1 WITHSCORES\r\n",
        "ZRANDMEMBER z 1 WITHSCORES\r\n",
        "ZUNION 1 z WITHSCORES\r\n",
    }) |command| try exchange(client, command, "*1\r\n" ++ pair);
    try exchange(client, "ZRANDMEMBER z -2 WITHSCORES\r\n", "*2\r\n" ++ pair ++ pair);
    try exchange(client, "ZRANDMEMBER z\r\n", "$1\r\na\r\n");
    try exchange(client, "ZSCORE z a\r\nZMSCORE z a b\r\n", ",1.5\r\n*2\r\n,1.5\r\n_\r\n");
    try exchange(client, "ZRANK z a WITHSCORE\r\n", "*2\r\n:0\r\n,1.5\r\n");
    try exchange(client, "ZRANK z b WITHSCORE\r\n", "_\r\n");
    try exchange(client, "ZPOPMIN z 1\r\n", "*1\r\n" ++ pair);
    try exchange(client, "ZADD z 1.5 a\r\nZPOPMAX z\r\n", ":1\r\n" ++ pair);
}
