//! What a client hears that listens to the changes of keys.

const std = @import("std");
const testing = std.testing;
const answers = @import("answers.zig");
const running_server = @import("running_server.zig");
const stored_data = @import("stored_data.zig");

const Running = running_server.Running;

/// A command, and the events that it leads to: the name of each and its key.
const Case = struct { []const u8, []const [2][]const u8 };

const cases = [_]Case{
    .{ "SET s a EX 100", &.{ .{ "set", "s" }, .{ "expire", "s" } } },
    .{ "SET s b NX GET", &.{} },
    .{ "GETEX s", &.{} },
    .{ "GETEX s PERSIST", &.{.{ "persist", "s" }} },
    .{ "GETEX s PERSIST", &.{} },
    .{ "GETEX s EX 100", &.{.{ "expire", "s" }} },
    .{ "GETSET s 1", &.{.{ "set", "s" }} },
    .{ "DECRBY s 5", &.{.{ "incrby", "s" }} },
    .{ "INCRBYFLOAT s 0.5", &.{.{ "incrbyfloat", "s" }} },
    .{ "APPEND s 0", &.{.{ "append", "s" }} },
    .{ "SETRANGE s 1 1", &.{.{ "setrange", "s" }} },
    .{ "SETBIT s 0 0", &.{} },
    .{ "SETBIT s 0 1", &.{.{ "setbit", "s" }} },
    .{ "BITFIELD s GET u8 0 SET u8 0 48", &.{.{ "setbit", "s" }} },
    .{ "BITFIELD s SET u8 0 48", &.{} },
    .{ "BITOP NOT t s", &.{.{ "set", "t" }} },
    .{ "BITOP OR t none", &.{.{ "del", "t" }} },
    .{ "MSETNX s 1 t 2", &.{} },
    .{ "MSETNX t 1 u 2", &.{ .{ "set", "t" }, .{ "set", "u" } } },
    .{ "GETDEL t", &.{.{ "del", "t" }} },
    .{ "GETEX u PXAT 1", &.{.{ "del", "u" }} },
    .{ "GETDEL s", &.{.{ "del", "s" }} },
    .{ "PFADD p a", &.{.{ "pfadd", "p" }} },
    .{ "PFADD p a", &.{} },
    .{ "PFMERGE p none", &.{.{ "pfadd", "p" }} },
    .{ "RPUSH l a b c d", &.{.{ "rpush", "l" }} },
    .{ "LPUSHX none a", &.{} },
    .{ "LMOVE l m LEFT RIGHT", &.{ .{ "rpush", "m" }, .{ "lpop", "l" } } },
    .{ "RPOPLPUSH m l", &.{ .{ "lpush", "l" }, .{ "rpop", "m" }, .{ "del", "m" } } },
    .{ "LSET l 0 x", &.{.{ "lset", "l" }} },
    .{ "LINSERT l AFTER x y", &.{.{ "linsert", "l" }} },
    .{ "LREM l 0 none", &.{} },
    .{ "LREM l 0 y", &.{.{ "lrem", "l" }} },
    .{ "LMPOP 2 none l LEFT COUNT 2", &.{.{ "lpop", "l" }} },
    .{ "LTRIM l 5 9", &.{ .{ "ltrim", "l" }, .{ "del", "l" } } },
    .{ "SADD s 1 2 3", &.{.{ "sadd", "s" }} },
    .{ "SADD s 1", &.{} },
    .{ "SMOVE s t 1", &.{ .{ "srem", "s" }, .{ "sadd", "t" } } },
    .{ "SUNIONSTORE u s t", &.{.{ "sunionstore", "u" }} },
    .{ "SINTERSTORE u s t", &.{.{ "del", "u" }} },
    .{ "SINTERSTORE u s t", &.{} },
    .{ "SPOP t", &.{ .{ "spop", "t" }, .{ "del", "t" } } },
    .{ "SREM s 2 3", &.{ .{ "srem", "s" }, .{ "del", "s" } } },
    .{ "HSET h a 1 b 2", &.{.{ "hset", "h" }} },
    .{ "HSETNX h a 2", &.{} },
    .{ "HINCRBY h a 2", &.{.{ "hincrby", "h" }} },
    .{ "HINCRBYFLOAT h a 0.5", &.{.{ "hincrbyfloat", "h" }} },
    .{ "HDEL h c", &.{} },
    .{ "HDEL h a", &.{.{ "hdel", "h" }} },
    .{ "HDEL h b", &.{ .{ "hdel", "h" }, .{ "del", "h" } } },
    .{ "ZADD z 1 a 2 b 3 c 4 d 5 e", &.{.{ "zadd", "z" }} },
    .{ "ZADD z 1 a", &.{} },
    .{ "ZADD z INCR 1 a", &.{.{ "zincr", "z" }} },
    .{ "ZINCRBY z 1 a", &.{.{ "zincr", "z" }} },
    .{ "ZREM z a", &.{.{ "zrem", "z" }} },
    .{ "ZPOPMIN z", &.{.{ "zpopmin", "z" }} },
    .{ "BZPOPMAX z 0", &.{.{ "zpopmax", "z" }} },
    .{ "ZRANGESTORE y z 0 -1", &.{.{ "zrangestore", "y" }} },
    .{ "ZUNIONSTORE y 2 y z", &.{.{ "zunionstore", "y" }} },
    .{ "ZDIFFSTORE y 2 y z", &.{.{ "del", "y" }} },
    .{ "ZREMRANGEBYSCORE z 0 1", &.{} },
    .{ "ZREMRANGEBYRANK z 0 0", &.{.{ "zremrangebyrank", "z" }} },
    .{ "ZREMRANGEBYSCORE z 0 9", &.{ .{ "zremrangebyscore", "z" }, .{ "del", "z" } } },
    .{ "MSET a 1 b 2 c 3", &.{ .{ "set", "a" }, .{ "set", "b" }, .{ "set", "c" } } },
    .{ "DEL a none a", &.{.{ "del", "a" }} },
    .{ "UNLINK none", &.{} },
    .{ "EXPIRE b 100", &.{.{ "expire", "b" }} },
    .{ "EXPIRE b 100 NX", &.{} },
    .{ "PEXPIREAT b 33177117420000", &.{.{ "expire", "b" }} },
    .{ "PERSIST b", &.{.{ "persist", "b" }} },
    .{ "PERSIST b", &.{} },
    .{ "RENAME b a", &.{ .{ "rename_from", "b" }, .{ "rename_to", "a" } } },
    .{ "RENAME a c", &.{ .{ "rename_from", "a" }, .{ "rename_to", "c" } } },
    .{ "RENAME c c", &.{} },
    .{ "COPY c a", &.{.{ "copy_to", "a" }} },
    .{ "COPY c a", &.{} },
    .{ "COPY c a REPLACE", &.{.{ "copy_to", "a" }} },
    .{ "COPY c a DB 1", &.{} },
    .{ "MOVE c 1", &.{.{ "move_from", "c" }} },
    .{ "EXPIRE a -1", &.{.{ "del", "a" }} },
    .{ "SADD s 2 1", &.{.{ "sadd", "s" }} },
    .{ "SORT s STORE l", &.{.{ "sortstore", "l" }} },
    .{ "SORT none STORE l", &.{.{ "del", "l" }} },
    .{ "SORT none STORE l", &.{} },
    .{ "TOUCH s", &.{} },
    .{ "XADD x NOMKSTREAM 1 a 1", &.{} },
    .{ "XADD x 1 a 1", &.{.{ "xadd", "x" }} },
    .{ "XADD x MAXLEN 9 2 a 1", &.{.{ "xadd", "x" }} },
    .{ "XADD x MAXLEN 2 3 a 1", &.{ .{ "xadd", "x" }, .{ "xtrim", "x" } } },
    .{ "XTRIM x MAXLEN 2", &.{} },
    .{ "XTRIM x MINID 3", &.{.{ "xtrim", "x" }} },
    .{ "XDEL x 1", &.{} },
    .{ "XDEL x 3 4", &.{.{ "xdel", "x" }} },
    .{ "XSETID x 5", &.{.{ "xsetid", "x" }} },
    .{ "XADD x 6 a 1", &.{.{ "xadd", "x" }} },
    .{ "XGROUP CREATE x g 0", &.{.{ "xgroup-create", "x" }} },
    .{ "XGROUP CREATE y g 0 MKSTREAM", &.{.{ "xgroup-create", "y" }} },
    .{ "XGROUP SETID x g 0", &.{.{ "xgroup-setid", "x" }} },
    .{ "XGROUP CREATECONSUMER x g a", &.{.{ "xgroup-createconsumer", "x" }} },
    .{ "XGROUP CREATECONSUMER x g a", &.{} },
    .{ "XREADGROUP GROUP g a STREAMS x >", &.{} },
    .{ "XREADGROUP GROUP g a STREAMS x 0", &.{} },
    .{ "XCLAIM x g b 0 6", &.{.{ "xgroup-createconsumer", "x" }} },
    .{ "XAUTOCLAIM x g c 0 0", &.{.{ "xgroup-createconsumer", "x" }} },
    .{ "XACK x g 6", &.{} },
    .{ "XGROUP DELCONSUMER x g none", &.{} },
    .{ "XGROUP DELCONSUMER x g a", &.{.{ "xgroup-delconsumer", "x" }} },
    .{ "XGROUP DESTROY x g", &.{.{ "xgroup-destroy", "x" }} },
    .{ "XGROUP DESTROY x g", &.{} },
    .{ "FLUSHDB", &.{} },
};

/// Redis itself has no JSON. The names are those of its module.
const json_cases = [_]Case{
    .{ "JSON.SET j $ {\"a\":[1,2],\"n\":1,\"s\":\"x\",\"b\":true}", &.{.{ "json.set", "j" }} },
    .{ "JSON.SET j $ {} NX", &.{} },
    .{ "JSON.SET none $ {} XX", &.{} },
    .{ "JSON.NUMINCRBY j $.n 1", &.{.{ "json.numincrby", "j" }} },
    .{ "JSON.TOGGLE j $.b", &.{.{ "json.toggle", "j" }} },
    .{ "JSON.ARRAPPEND j $.a 3", &.{.{ "json.arrappend", "j" }} },
    .{ "JSON.DEL j", &.{.{ "json.del", "j" }} },
    .{ "JSON.DEL none", &.{} },
};

test "commands lead to the events of Redis" {
    try expectEvents(&cases);
}

test "commands for JSON have events of their own" {
    try expectEvents(&json_cases);
}

fn expectEvents(cases_expected: []const Case) !void {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const listener = try running.connect();
    defer listener.close(testing.io);
    const client = try running.connect();
    defer client.close(testing.io);
    try answers.expect(client, &.{.{ "CONFIG SET notify-keyspace-events EA", "OK" }});
    const pattern = "$16\r\n__keyevent@0__:*\r\n";
    const subscribed = "*3\r\n$10\r\npsubscribe\r\n" ++ pattern ++ ":1\r\n";
    try running_server.exchange(listener, "PSUBSCRIBE __keyevent@0__:*\r\n", subscribed);

    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    for (cases_expected) |case| {
        const command, const events = case;
        errdefer std.debug.print("{s}\n", .{command});
        const reply = try stored_data.send(client, arena, command);
        try testing.expect(reply != .error_string);
        var expected = std.ArrayList(u8).empty;
        for (events) |event| {
            const name, const key = event;
            const channel_len = "__keyevent@0__:".len + name.len;
            try expected.print(arena, "*4\r\n$8\r\npmessage\r\n{s}", .{pattern});
            try expected.print(arena, "${d}\r\n__keyevent@0__:{s}\r\n", .{ channel_len, name });
            try expected.print(arena, "${d}\r\n{s}\r\n", .{ key.len, key });
        }
        // Something after the events, to see that there are no others
        const last = "*2\r\n$4\r\npong\r\n$4\r\nlast\r\n";
        try expected.appendSlice(arena, last);
        try running_server.exchange(listener, "PING last\r\n", expected.items);
    }
}
