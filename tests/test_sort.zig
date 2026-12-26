//! SORT, with what Redis answers.

const std = @import("std");
const testing = std.testing;
const answers = @import("answers.zig");
const running_server = @import("running_server.zig");

const Running = running_server.Running;

const wrong_type = "WRONGTYPE Operation against a key holding the wrong kind of value";
const no_integer = "ERR value is not an integer or out of range";
const no_number = "ERR One or more scores can't be converted into double";

fn expectAnswers(cases: []const answers.Case) !void {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try answers.expect(client, cases);
}

test "elements are sorted as numbers or as texts" {
    try expectAnswers(&.{
        .{ "SORT none", "[]" },
        .{ "SORT_RO none", "[]" },
        .{ "RPUSH l 3 10 -1 2.5 1e1 0", "6" },
        .{ "SORT l", "[-1 0 2.5 3 10 1e1]" },
        .{ "SORT l ASC", "[-1 0 2.5 3 10 1e1]" },
        .{ "SORT l DESC", "[1e1 10 3 2.5 0 -1]" },
        .{ "SORT l ALPHA", "[-1 0 10 1e1 2.5 3]" },
        .{ "SORT l ALPHA DESC", "[3 2.5 1e1 10 0 -1]" },
        .{ "SORT l LIMIT 1 2", "[0 2.5]" },
        .{ "SORT l LIMIT 1 2 DESC", "[10 3]" },
        .{ "SORT l LIMIT 4 10", "[10 1e1]" },
        .{ "SORT l LIMIT 6 1", "[]" },
        .{ "SORT l LIMIT 0 0", "[]" },
        .{ "SORT l LIMIT -5 2", "[-1 0]" },
        .{ "SORT l LIMIT 3 -1", "[3 10 1e1]" },
        .{ "SORT_RO l LIMIT 0 1", "[-1]" },
        .{ "SORT l LIMIT 0", "ERR syntax error" },
        .{ "SORT l LIMIT 0 x", no_integer },
        .{ "SORT l UP", "ERR syntax error" },
        .{ "SORT_RO l STORE k", "ERR syntax error" },
        .{ "RPUSH l a", "7" },
        .{ "SORT l", no_number },
        .{ "SORT l ALPHA LIMIT 5 2", "[3 a]" },
        .{ "RPUSH odd inf -inf ", "3" },
        .{ "SORT odd", "[-inf  inf]" },
        .{ "SADD set 3 1 2", "3" },
        .{ "SORT set", "[1 2 3]" },
        .{ "ZADD z 1 b 2 a", "2" },
        .{ "SORT z ALPHA", "[a b]" },
        .{ "HSET h a 1", "1" },
        .{ "SORT h", wrong_type },
        .{ "SORT h UP", "ERR syntax error" },
        .{ "RPUSH large 1e400", "1" },
        .{ "SORT large", no_number },
    });
}

test "elements are sorted by what other keys say" {
    try expectAnswers(&.{
        .{ "RPUSH l 1 2 3", "3" },
        .{ "MSET w1 30 w2 10 w3 20", "OK" },
        .{ "SORT l BY w*", "[2 3 1]" },
        .{ "SORT l BY w* DESC", "[1 3 2]" },
        .{ "HSET h1 w 2 name one", "2" },
        .{ "HSET h2 w 1 name two", "2" },
        .{ "HSET h3 w 3", "1" },
        .{ "SORT l BY h*->w", "[2 1 3]" },
        .{ "SORT l BY h*->w GET h*->name", "[two one nil]" },
        .{ "SORT l BY h*->w GET # GET h*->name GET w*", "[2 two 10 1 one 30 3 nil 20]" },
        .{ "SORT l GET h* GET none GET w*->", "[nil nil nil nil nil nil nil nil nil]" },
        .{ "SORT l GET w*->name LIMIT 0 1", "[nil]" },
        // Without a weight it is 0, and the elements themselves decide among equal ones
        .{ "DEL w1", "1" },
        .{ "SORT l BY w*", "[1 2 3]" },
        .{ "SORT l BY none* DESC", "[3 2 1]" },
        .{ "SORT l BY w* ALPHA", "[1 2 3]" },
        .{ "SET w1 text", "OK" },
        .{ "SORT l BY w*", no_number },
        .{ "SORT l BY w* ALPHA DESC", "[1 3 2]" },
        // Without a star there is nothing to sort by
        .{ "RPUSH m c a b", "3" },
        .{ "SORT m BY nosort", "[c a b]" },
        .{ "SORT m BY nosort DESC", "[b a c]" },
        .{ "SORT m BY nosort LIMIT 1 1 GET # GET w1", "[a nil]" },
        .{ "SORT m BY nosort DESC LIMIT 0 2", "[b a]" },
        .{ "ZADD z 3 a 2 b 1 c", "3" },
        .{ "SORT z BY nosort", "[c b a]" },
        .{ "SORT z BY nosort DESC", "[a b c]" },
        .{ "SORT m BY", "ERR syntax error" },
        .{ "SORT m GET", "ERR syntax error" },
    });
}

test "the result may be stored" {
    try expectAnswers(&.{
        .{ "RPUSH l 3 1 2", "3" },
        .{ "SET d old EX 100", "OK" },
        .{ "SORT l STORE d", "3" },
        .{ "LRANGE d 0 -1", "[1 2 3]" },
        .{ "TTL d", "-1" },
        .{ "SORT l DESC STORE l LIMIT 0 2", "2" },
        .{ "LRANGE l 0 -1", "[3 2]" },
        .{ "SET w2 two", "OK" },
        .{ "SORT l GET w* GET # STORE d", "4" },
        .{ "LRANGE d 0 -1", "[two 2  3]" },
        .{ "SORT none STORE d", "0" },
        .{ "EXISTS d", "0" },
        .{ "SORT l LIMIT 5 1 STORE d", "0" },
        .{ "SADD set c a b", "3" },
        .{ "SORT set BY nosort STORE d", "3" },
        .{ "LRANGE d 0 -1", "[a b c]" },
        .{ "SORT set STORE d", no_number },
        .{ "LLEN d", "3" },
        .{ "SORT l STORE", "ERR syntax error" },
    });
}
