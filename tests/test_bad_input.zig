//! No input of a client ends the server, however large, empty or misplaced it is.

const std = @import("std");
const testing = std.testing;
const answers = @import("answers.zig");
const running_server = @import("running_server.zig");
const stored_data = @import("stored_data.zig");

const Running = running_server.Running;

/// What Redis answers. Each of these ended the server, or was answered with something else.
const cases = [_]answers.Case{
    // An empty key is a key
    .{ "APPEND  a", "1" },
    .{ "TTL ", "-1" },
    .{ "EXPIRE  100", "1" },
    .{ "PERSIST ", "1" },
    .{ "DEL ", "1" },
    // Times that no clock reaches
    .{ "SET k v EX 9223372036854775807", "ERR invalid expire time" },
    .{ "SET k v EXAT 9223372036854775807", "ERR invalid expire time" },
    .{ "SETEX k 9223372036854775807 v", "ERR invalid expire time" },
    .{ "SET k v", "OK" },
    .{ "GETEX k EX 9223372036854775807", "ERR invalid expire time" },
    .{ "EXPIRE k 9223372036854775807", "ERR invalid expire time" },
    .{ "EXPIRE k -9223372036854775808", "ERR invalid expire time" },
    .{ "PEXPIRE k 9223372036854775807", "ERR invalid expire time" },
    .{ "EXPIREAT k 9223372036854775807", "ERR invalid expire time" },
    .{ "HSETEX h EX 9223372036854775807 FIELDS 1 f v", "ERR invalid expire time" },
    .{ "EXPIRE k -1 XX", "0" },
    .{ "EXPIRE k 100 NX GT", "ERR NX and XX, GT or LT" },
    .{ "EXPIREAT k -1", "1" },
    .{ "EXISTS k", "0" },
    // Counts that no list has
    .{ "ZADD z 1 a 2 b", "2" },
    .{ "ZUNIONSTORE d 9223372036854775807 z", "ERR" },
    .{ "ZINTERCARD 9223372036854775807 z", "ERR" },
    .{ "SINTERCARD 9223372036854775807 z", "ERR" },
    .{ "ZMPOP 9223372036854775807 z MIN", "ERR" },
    .{ "LMPOP 9223372036854775807 l LEFT", "ERR" },
    .{ "ZRANGEBYSCORE z -inf +inf LIMIT 1 9223372036854775807", "[b]" },
    .{ "ZREMRANGEBYRANK z 2 9223372036854775807", "0" },
    .{ "RPUSH l a b c", "3" },
    .{ "LREM l -9223372036854775808 a", "1" },
    .{ "LPOS l c RANK 9223372036854775807", "nil" },
    .{ "LRANGE l -9223372036854775808 9223372036854775807", "[b c]" },
    .{ "LTRIM l 0 -100", "OK" },
    .{ "EXISTS l", "0" },
    // Strings beyond 512 MB
    .{ "SET k hello", "OK" },
    .{ "SETBIT k 4294967296 1", "ERR bit offset" },
    .{ "GETBIT k 4294967296", "ERR bit offset" },
    .{ "SETRANGE k 9223372036854775807 v", "ERR string exceeds" },
    .{ "SETRANGE k 100 ", "5" },
    .{ "GETRANGE k -9223372036854775808 9223372036854775807", "hello" },
    .{ "BITCOUNT k 5 9", "0" },
    .{ "BITPOS k 1 9223372036854775807", "-1" },
    // Numbers that only look like numbers
    .{ "SADD i 1 01 +1", "3" },
    .{ "SISMEMBER i 01", "1" },
    .{ "SET n 1_0", "OK" },
    .{ "INCR n", "ERR value is not an integer" },
    .{ "ZADD z 1_0 c", "ERR value is not a valid float" },
    .{ "ZADD z nan c", "ERR value is not a valid float" },
    // Numbers with many digits
    .{ "SET f 0.1", "OK" },
    .{ "INCRBYFLOAT f 0.2", "0.3" },
    .{ "HINCRBYFLOAT h f 0.1", "0.1" },
    .{ "HINCRBYFLOAT h f 0.2", "0.3" },
    .{ "INCRBYFLOAT f 1e30", "1000000000000000000024696061952" },
    .{ "INCRBYFLOAT f 1e100", "10000000000000000" },
    .{ "INCRBYFLOAT f 1e4932", "10000000000000000" },
    .{ "INCRBYFLOAT f 1e4932", "ERR increment would produce NaN" },
    .{ "ZADD z 1.5e300 c 1e-300 d inf e", "3" },
    .{ "ZRANGE z 0 -1 WITHSCORES", "[d 1e-300 a 1 b 2 c 1.5e+300 e inf]" },
    .{ "ZSCORE z c", "1.5e+300" },
    .{ "GEOHASH z c", "[" },
    // Streams at the end of their IDs
    .{ "XADD x 5-18446744073709551615 f v", "5-18446744073709551615" },
    .{ "XADD x 5-* f v", "ERR The ID specified in XADD is equal or smaller" },
    .{ "XADD y MINID x 1-1 f v", "ERR Invalid stream ID" },
    .{ "EXISTS y", "0" },
    .{ "XADD y MINID 3 4 f v", "4-0" },
    .{ "XADD y MINID 5 5-* f v", "5-0" },
    .{ "XLEN y", "1" },
    .{ "XSETID missing 1-1", "ERR" },
    .{ "EXISTS missing", "0" },
    .{ "XGROUP CREATE x g", "ERR wrong number of arguments" },
    // A key whose value could not be made
    .{ "TS.ADD z 1 1", "WRONGTYPE" },
    .{ "TS.DEL t 0 9223372036854775807", "ERR" },
    .{ "PFADD z a", "WRONGTYPE" },
    .{ "BF.LOADCHUNK b 0 abc", "ERR" },
    .{ "CF.LOADCHUNK c 0 abc", "ERR" },
    .{ "KEYS [bc]", "[]" },
    .{ "CLIENT PAUSE 9223372036854775807", "ERR timeout is out of range" },
    .{ "EVAL return^1e300 0", "-9223372036854775808" },
};

test "input at the limits is answered as Redis does" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try answers.expect(client, &cases);
}

test "commands of modules go on where they ended the server or never answered" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try answers.expect(client, &.{
        // The end of a range is the largest number there is, and it may be before the start
        .{ "TS.ADD ts 5 1", "5" },
        .{ "TS.RANGE ts - +", "[[5 1]]" },
        .{ "TS.REVRANGE ts - +", "[[5 1]]" },
        .{ "TS.RANGE ts 9 1", "ERR fromTimestamp must be <= toTimestamp" },
        // An option among the labels ends them
        .{ "TS.CREATE ts2 LABELS a b RETENTION 5", "OK" },
        .{ "TS.CREATE ts3 LABELS RETENTION 5", "OK" },
        .{ "TS.ADD ts4 5 1 LABELS RETENTION 5", "5" },
        .{ "TS.INCRBY ts5 1 1 LABELS RETENTION 5", "1" },
        .{ "TS.DECRBY ts6 1 1 LABELS RETENTION 5", "1" },
        .{ "TS.ALTER ts2 LABELS RETENTION 5", "OK" },
        .{ "TS.MRANGE - + FILTER a=b", "[" },
        // A count that is larger than an integer
        .{ "TOPK.RESERVE tk 2 8 2 0.9", "OK" },
        .{ "TOPK.INCRBY tk a 9223372036854775807 a 9223372036854775807 a 9", "[nil nil nil]" },
        .{ "TOPK.ADD tk a", "[nil]" },
        .{ "TOPK.COUNT tk a", "[9223372036854775807]" },
        .{ "TOPK.LIST tk WITHCOUNT", "[a 9223372036854775807]" },
        // The destination is one of the sources
        .{ "TDIGEST.CREATE td", "OK" },
        .{ "TDIGEST.ADD td 1 2 3", "OK" },
        .{ "TDIGEST.MERGE td 1 td OVERRIDE", "OK" },
        .{ "TDIGEST.MAX td", "3" },
        // A series without a sample, and a number with 300 digits
        .{ "TS.CREATE ts7 LABELS c d", "OK" },
        .{ "TS.MGET FILTER c=d", "[[ts7 [] []]]" },
        .{ "TS.ADD ts7 5 1e300", "5" },
        .{ "TS.GET ts7", "[5 1000000" },
        // Filters of many gigabytes
        .{ "BF.RESERVE bf 0.01 18446744073709551615", "ERR" },
        .{ "BF.RESERVE bf 0.01 4000000000", "ERR" },
        .{ "BF.INSERT bf CAPACITY 18446744073709551615 ITEMS a", "ERR" },
        .{ "CF.RESERVE cf 1000000000", "ERR" },
        .{ "CMS.INITBYDIM cm 4294967295 100", "ERR" },
        .{ "TOPK.RESERVE tk2 2 4294967295 100 0.9", "ERR" },
        .{ "TDIGEST.MERGE td2 4294967295 td", "ERR numkeys does not match" },
        .{ "TOPK.RESERVE tk2 4294967295 8 2 0.9", "OK" },
        .{ "MEMORY USAGE tk2", "593" },
        .{ "TDIGEST.ADD td 1e300 1e300 1e300 1e300", "OK" },
        .{ "TDIGEST.QUANTILE td 0.9", "[1000000" },
    });
}

test "a document of JSON has a limited depth" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const open: [100_000]u8 = @splat('[');
    const close: [100_000]u8 = @splat(']');
    for ([_]usize{ 1000, 1001, open.len }) |levels| {
        const text = try std.mem.concat(arena, u8, &.{ open[0..levels], close[0..levels] });
        const words = [_][]const u8{ "JSON.SET", "j", "$", text };
        const reply = try stored_data.sendWords(client, arena, &words);
        try testing.expectEqual(levels > 1000, reply == .error_string);
    }
    try answers.expect(client, &.{
        .{ "JSON.SET j $ {\"a\":[]}", "OK" },
        .{ "JSON.ARRAPPEND j $..a [1]", "[1]" },
        .{ "JSON.ARRINSERT j $..a 0 [2]", "[2]" },
        .{ "JSON.GET j", "{\"a\":[[2],[1]]}" },
    });

    // With a list at level 999
    const text = try std.mem.concat(arena, u8, &.{ open[0..997], "{\"a\":[]}", close[0..997] });
    const words = [_][]const u8{ "JSON.SET", "j", "$", text };
    try testing.expect(try stored_data.sendWords(client, arena, &words) != .error_string);
    try answers.expect(client, &.{
        .{ "JSON.ARRAPPEND j $..a [1]", "ERR the document would be too deep" },
        .{ "JSON.ARRINSERT j $..a 0 [1]", "ERR the document would be too deep" },
        .{ "JSON.MERGE j $..a {\"b\":[1]}", "ERR the document would be too deep" },
        .{ "JSON.ARRAPPEND j $..a 1", "[1]" },
    });
}

test "a cuckoo filter has all that was added, also when buckets are full" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    try answers.expect(client, &.{.{ "CF.RESERVE cf 64", "OK" }});

    var buf: [32]u8 = undefined;
    var is_added: [300]bool = undefined;
    for (&is_added, 0..) |*added, i| {
        const line = try std.fmt.bufPrint(&buf, "CF.ADD cf item{d}", .{i});
        added.* = try stored_data.send(client, arena_state.allocator(), line) == .integer;
    }
    // Some found no room, and those that were there before did not go for them
    try testing.expect(std.mem.findScalar(bool, &is_added, false) != null);
    for (is_added, 0..) |added, i| if (added) {
        const line = try std.fmt.bufPrint(&buf, "CF.EXISTS cf item{d}", .{i});
        const reply = try stored_data.send(client, arena_state.allocator(), line);
        try testing.expectEqual(1, reply.integer);
    };
}

/// These stop the server, wait, change the connection, or write files where the test runs.
const left_out =
    \\ACL AUTH BGREWRITEAOF BGSAVE BLMOVE BLMPOP BLPOP BRPOP BRPOPLPUSH BZMPOP BZPOPMAX BZPOPMIN
    \\CLIENT CLUSTER CONFIG DEBUG FAILOVER HELLO MIGRATE MODULE MONITOR MULTI PSUBSCRIBE PSYNC QUIT
    \\REPLICAOF RESET SAVE SELECT SENTINEL SHUTDOWN SLAVEOF SSUBSCRIBE SUBSCRIBE SWAPDB SYNC WAIT
    \\WAITAOF XREAD XREADGROUP
;

const setup = [_][]const u8{
    "FLUSHALL",              "SET s hello",          "SET n 9223372036854775807",
    "RPUSH l a b c 1 2",     "SADD S a b c",         "SADD I 1 2 3",
    "HSET h f 1 g 2 a x",    "ZADD z 1 a 2 b 3 c",   "XADD x 1-1 f v",
    "XADD x 2-1 f v",        "XGROUP CREATE x g 0",  "PFADD p a b",
    "JSON.SET j $ [1,2,3]",  "BF.ADD bf a",          "CF.ADD cf a",
    "GEOADD geo 13 38 a",    "CMS.INITBYDIM cm 9 3", "TOPK.RESERVE tk 3",
    "TDIGEST.CREATE td",     "TDIGEST.ADD td 1 2 3", "TS.ADD ts 100 1",
    "VADD v VALUES 2 1 2 a",
};
const key_names = "s n l S I h z x p j bf cf geo cm tk td ts v missing";
const numbers = "0 1 -1 2 -2 3 100 4294967295 1099511627776 9223372036854775807 " ++
    "-9223372036854775808 9223372036854775806 18446744073709551615 99999999999999999999 1.5 -1.5 1e400 " ++
    "1e308 nan inf -inf 0-0 1-1 5-* 0x10";
const other_words = "a b f g . * $ > = ~ - + ( [ [a (1 { \\ \xff\xfe 한글 $.a [1,2] EX PX EXAT NX " ++
    "XX GT LT CH INCR WITHSCORES WITHVALUES LIMIT COUNT MATCH TYPE BYSCORE BYLEX REV AGGREGATE " ++
    "SUM MIN MAX WEIGHTS STORE BY GET ASC DESC ALPHA LEFT RIGHT BEFORE AFTER RANK MAXLEN MINID " ++
    "NOMKSTREAM STREAMS GROUP CREATE DESTROY SETID CREATECONSUMER MKSTREAM ENTRIESREAD IDLE " ++
    "JUSTID FIELDS FNX PERSIST BIT BYTE AND OR XOR NOT u8 i64 SET INCRBY OVERFLOW SAT FAIL " ++
    "FROMMEMBER FROMLONLAT BYRADIUS BYBOX km WITHCOORD ANY REPLACE ABSTTL DB LEN IDX CAPACITY " ++
    "ERROR EXPANSION BUCKETSIZE LABELS RETENTION TIMESTAMP VALUES ELE";

test "random arguments never end the server" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    var names_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer names_state.deinit();
    const table = try stored_data.send(client, names_state.allocator(), "COMMAND");

    // The same commands in every run. Where the server ends, its trace shows the place.
    var prng: std.Random.DefaultPrng = .init(18);
    const random = prng.random();
    for (0..50_000) |i| {
        defer _ = arena_state.reset(.retain_capacity);
        const arena = arena_state.allocator();
        if (i % 400 == 0) for (setup) |line| {
            _ = try stored_data.send(client, arena, line);
        };
        const command = table.array[random.uintLessThan(usize, table.array.len)].array;
        const name = try std.ascii.allocUpperString(arena, command[0].bulk_string);
        var skipped = std.mem.tokenizeAny(u8, left_out, " \n");
        const is_skipped = while (skipped.next()) |other| {
            if (std.mem.eql(u8, name, other)) break true;
        } else false;
        if (is_skipped) continue;

        // Mostly as many as the command takes
        const least = @abs(command[1].integer) - 1;
        const more = if (random.boolean()) 0 else random.uintLessThan(usize, 7);
        var line: std.ArrayList(u8) = .empty;
        try line.appendSlice(arena, name);
        for (0..least + more) |position| {
            const words = if (position == 0 and random.uintLessThan(u8, 4) > 0)
                key_names
            else switch (random.uintLessThan(u8, 5)) {
                0 => key_names,
                1, 2 => numbers,
                else => other_words,
            };
            try line.append(arena, ' ');
            try line.appendSlice(arena, randomWord(random, words));
        }
        errdefer std.debug.print("{s}\n", .{line.items});
        const reply = try stored_data.send(client, arena, line.items);
        if (reply != .error_string) continue;
        // What the server says when a command failed in a way that it did not foresee
        try testing.expect(!std.mem.startsWith(u8, reply.error_string, "ERR Internal"));
    }
}

fn randomWord(random: std.Random, words: []const u8) []const u8 {
    const count = std.mem.countScalar(u8, words, ' ') + 1;
    var rest = std.mem.splitScalar(u8, words, ' ');
    for (0..random.uintLessThan(usize, count)) |_| _ = rest.next();
    return rest.next().?;
}
