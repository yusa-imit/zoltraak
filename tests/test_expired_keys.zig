//! A key that has expired is not there, for every command and every type of value.

const std = @import("std");
const testing = std.testing;
const running_server = @import("running_server.zig");
const session = @import("session.zig");
const stored_data = @import("stored_data.zig");
const write_script = @import("write_script.zig");
const zoltraak = @import("zoltraak");

const CommandTurn = zoltraak.command_turn.CommandTurn;
const Io = std.Io;
const Running = running_server.Running;
const Storage = zoltraak.storage.Storage;

/// What makes the key `K` so that it expires, or some of its fields do, and what makes a key that
/// lacks from the start what has expired. Commands are separated by `;`, words by spaces.
const setups = [_]Setup{
    .{ .expiring = "SET K 5;PEXPIRE K 1" },
    .{ .expiring = "RPUSH K a b c;PEXPIRE K 1" },
    .{ .expiring = "SADD K a b 1;PEXPIRE K 1" },
    .{ .expiring = "HSET K f 1 g 2;PEXPIRE K 1" },
    .{ .expiring = "ZADD K 1 a 2 b;PEXPIRE K 1" },
    .{ .expiring = "XADD K 1-1 f v;XGROUP CREATE K grp 0;PEXPIRE K 1" },
    .{ .expiring = "PFADD K a b c;PEXPIRE K 1" },
    .{ .expiring = "JSON.SET K $ {\"a\":1};PEXPIRE K 1" },
    .{ .expiring = "HSET K f 1 g 2;HPEXPIRE K 1 FIELDS 2 f g" },
    .{ .expiring = "HSET K f 1 g 2;HPEXPIRE K 1 FIELDS 1 f", .missing = "HSET K g 2" },
};

const Setup = struct { expiring: []const u8, missing: []const u8 = "" };

/// Commands that read or change `K`, which may take part in them along with other keys. Inside a
/// word `^` stands for a space.
const commands =
    \\SET K v
    \\SET K v NX
    \\SET K v XX
    \\SET K v GET
    \\SET K v KEEPTTL
    \\GETSET K v
    \\GETDEL K
    \\GETEX K PERSIST
    \\SETNX K v
    \\MSETNX K v
    \\MSET K v
    \\APPEND K v
    \\INCR K
    \\DECRBY K 2
    \\INCRBYFLOAT K 1.5
    \\SETRANGE K 1 zz
    \\SETBIT K 1 1
    \\BITFIELD K SET u8 0 65
    \\BITOP NOT K K
    \\STRLEN K
    \\GETRANGE K 0 -1
    \\GETBIT K 1
    \\BITCOUNT K
    \\LCS K K
    \\LPUSH K x y
    \\RPUSH K x y
    \\LPUSHX K x
    \\RPUSHX K x
    \\LPOP K
    \\RPOP K 2
    \\LREM K 0 a
    \\LSET K 0 z
    \\LTRIM K 0 0
    \\LINSERT K BEFORE a z
    \\LMOVE K TO LEFT RIGHT
    \\LMOVE LIST K LEFT RIGHT
    \\RPOPLPUSH K K
    \\LMPOP 1 K LEFT
    \\BLPOP K 0.001
    \\LLEN K
    \\LINDEX K 0
    \\LPOS K a
    \\LRANGE K 0 -1
    \\SADD K x y
    \\SREM K a
    \\SPOP K
    \\SMOVE K TO a
    \\SMOVE SET K m
    \\SINTERSTORE K SET SET
    \\SINTERSTORE TO K SET
    \\SUNIONSTORE TO K SET
    \\SDIFFSTORE TO SET K
    \\SCARD K
    \\SISMEMBER K a
    \\SMISMEMBER K a b
    \\SRANDMEMBER K 2
    \\SINTERCARD 1 K
    \\SSCAN K 0
    \\HSET K f 9
    \\HMSET K x 9
    \\HSETNX K f 9
    \\HINCRBY K f 1
    \\HINCRBYFLOAT K f 1.5
    \\HDEL K f
    \\HGET K f
    \\HMGET K f g
    \\HLEN K
    \\HSTRLEN K f
    \\HEXISTS K f
    \\HKEYS K
    \\HVALS K
    \\HRANDFIELD K
    \\HSCAN K 0
    \\HGETALL K
    \\HPEXPIREAT K 9999999999999 NX FIELDS 2 f g
    \\HPEXPIREAT K 9999999999999 LT FIELDS 1 f
    \\HEXPIREAT K 99999999999 XX FIELDS 1 f
    \\HPERSIST K FIELDS 2 f g
    \\HTTL K FIELDS 2 f g
    \\HPEXPIRETIME K FIELDS 2 f g
    \\HGETDEL K FIELDS 2 f g
    \\HGETEX K PERSIST FIELDS 2 f g
    \\HSETEX K FNX FIELDS 1 f 9
    \\HSETEX K FXX FIELDS 1 f 9
    \\HSETEX K KEEPTTL FIELDS 1 f 9
    \\SORT K BY nosort GET K->f
    \\ZADD K 5 x
    \\ZADD K XX 5 a
    \\ZADD K INCR 1 a
    \\ZINCRBY K 1 a
    \\ZREM K a
    \\ZPOPMIN K
    \\ZMPOP 1 K MIN
    \\ZREMRANGEBYRANK K 0 0
    \\ZREMRANGEBYSCORE K 0 9
    \\ZUNIONSTORE K 1 SORTED
    \\ZUNIONSTORE TO 2 K SORTED
    \\ZINTERSTORE TO 2 K SORTED
    \\ZDIFFSTORE TO 2 SORTED K
    \\ZRANGESTORE TO K 0 -1
    \\ZRANGESTORE K SORTED 0 -1
    \\ZCARD K
    \\ZSCORE K a
    \\ZRANK K a
    \\ZCOUNT K -inf +inf
    \\ZRANGE K 0 -1
    \\ZRANDMEMBER K
    \\ZUNION 2 K SORTED
    \\ZINTERCARD 2 K SORTED
    \\ZSCAN K 0
    \\GEOADD K 1 2 x
    \\GEOPOS K a
    \\PFADD K x
    \\PFCOUNT K
    \\PFMERGE TO K LOG
    \\XADD K 5-1 a b
    \\XADD K NOMKSTREAM 5-1 a b
    \\XLEN K
    \\XRANGE K - +
    \\XREAD COUNT 1 STREAMS K 0
    \\XDEL K 1-1
    \\XTRIM K MAXLEN 0
    \\XGROUP CREATE K g2 0
    \\XGROUP CREATE K g2 0 MKSTREAM
    \\XGROUP DESTROY K grp
    \\XREADGROUP GROUP grp c STREAMS K >
    \\XACK K grp 1-1
    \\XPENDING K grp
    \\XINFO STREAM K
    \\JSON.SET K $ 1
    \\JSON.GET K
    \\JSON.DEL K
    \\DEL K
    \\UNLINK K
    \\EXISTS K
    \\TOUCH K
    \\TYPE K
    \\EXPIREAT K 99999999999
    \\EXPIREAT K 99999999999 NX
    \\PERSIST K
    \\TTL K
    \\EXPIRETIME K
    \\RENAME K TO
    \\RENAMENX TEXT K
    \\COPY K TO
    \\COPY TEXT K
    \\MOVE K 9
    \\DUMP K
    \\OBJECT ENCODING K
    \\SORT K ALPHA STORE TO
    \\EVAL return^redis.call('SADD',KEYS[1],'z') 1 K
    \\EVAL return^redis.call('EXISTS',KEYS[1]) 1 K
;

/// The other keys that a command may name.
const others = [_][2][]const u8{
    .{ "LIST", "RPUSH LIST m n" },
    .{ "SET", "SADD SET m n a" },
    .{ "SORTED", "ZADD SORTED 1 m 2 a" },
    .{ "LOG", "PFADD LOG q" },
    .{ "TEXT", "SET TEXT o" },
};

test "every command treats what has expired as if it were not there" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    // Database 0 has what expires, database 1 lacks it. All the rest is the same.
    var cases = Cases{};
    while (cases.next()) |case| {
        try prepare(client, arena, case, case.setup.expiring);
        _ = arena_state.reset(.retain_capacity);
    }
    _ = try stored_data.send(client, arena, "SELECT 1");
    cases = .{};
    while (cases.next()) |case| {
        try prepare(client, arena, case, case.setup.missing);
        _ = arena_state.reset(.retain_capacity);
    }
    try testing.io.sleep(.fromMilliseconds(5), .awake);

    cases = .{};
    while (cases.next()) |case| {
        // Each reply takes a megabyte to read
        defer _ = arena_state.reset(.retain_capacity);
        const missing = try sendFor(client, arena, case.command, case.index);
        // What MOVE has moved there must not be in the way of the same key
        _ = try stored_data.send(client, arena, "SELECT 9");
        _ = try stored_data.send(client, arena, "FLUSHDB");
        _ = try stored_data.send(client, arena, "SELECT 0");
        const expired = try sendFor(client, arena, case.command, case.index);
        _ = try stored_data.send(client, arena, "SELECT 9");
        _ = try stored_data.send(client, arena, "FLUSHDB");
        _ = try stored_data.send(client, arena, "SELECT 1");
        testing.expectEqualDeep(missing, expired) catch |err| {
            std.debug.print("{s} after {s}\n", .{ case.command, case.setup.expiring });
            return err;
        };
    }
    const data = try stored_data.read(client);
    defer testing.allocator.free(data);
    const start_of_missing = std.mem.indexOf(u8, data, "\n1 ").? + 1;
    try expectSameKeys(data[start_of_missing..], data[0..start_of_missing]);
}

/// Every command after every setup.
const Cases = struct {
    setup_index: usize = 0,
    commands: std.mem.SplitIterator(u8, .scalar) = std.mem.splitScalar(u8, commands, '\n'),
    index: usize = 0,

    const Case = struct { index: usize, setup: Setup, command: []const u8 };

    fn next(self: *Cases) ?Case {
        if (self.commands.peek() == null) {
            self.setup_index += 1;
            self.commands.reset();
        }
        if (self.setup_index == setups.len) return null;
        defer self.index += 1;
        return .{
            .index = self.index,
            .setup = setups[self.setup_index],
            .command = self.commands.next().?,
        };
    }
};

/// Make the key and the other keys that the command of a case names.
fn prepare(
    client: Io.net.Stream,
    arena: std.mem.Allocator,
    case: Cases.Case,
    setup: []const u8,
) !void {
    var steps = std.mem.tokenizeScalar(u8, setup, ';');
    while (steps.next()) |step| {
        const reply = try sendFor(client, arena, step, case.index);
        try testing.expect(reply != .failure);
    }
    for (others) |other| {
        var words = std.mem.splitScalar(u8, case.command, ' ');
        _ = words.next(); // The name of the command
        const is_named = while (words.next()) |word| {
            if (std.mem.eql(u8, word, other[0])) break true;
        } else false;
        if (is_named) _ = try sendFor(client, arena, other[1], case.index);
    }
}

/// Send a command whose keys get the number of a case, so that no case has a key of another.
fn sendFor(
    client: Io.net.Stream,
    arena: std.mem.Allocator,
    line: []const u8,
    index: usize,
) !zoltraak.Reply {
    var numbered = std.ArrayList(u8).empty;
    var words = std.mem.splitScalar(u8, line, ' ');
    try numbered.appendSlice(arena, words.next().?);
    while (words.next()) |word| {
        try numbered.print(arena, " {s}", .{word});
        const is_key = for ([_][]const u8{ "K", "TO" }) |name| {
            if (std.mem.eql(u8, word, name)) break true;
        } else for (others) |other| {
            if (std.mem.eql(u8, word, other[0])) break true;
        } else false;
        if (is_key) try numbered.print(arena, "{d}", .{index});
    }
    return stored_data.send(client, arena, numbered.items);
}

/// Each line begins with the number of a database, which is not compared.
fn expectSameKeys(expected: []const u8, actual: []const u8) !void {
    var expected_lines = std.mem.splitScalar(u8, expected, '\n');
    var actual_lines = std.mem.splitScalar(u8, actual, '\n');
    while (expected_lines.next()) |line| {
        const other = actual_lines.next() orelse "";
        try testing.expectEqualStrings(line[@min(line.len, 2)..], other[@min(other.len, 2)..]);
    }
    try testing.expectEqual(null, actual_lines.next());
}

test "SET with a time that has passed deletes the key" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    for ([_][]const u8{ "SET a v EXAT 1000", "SET a v", "SET a v PXAT 1000" }) |line| {
        try testing.expectEqualStrings("OK", (try stored_data.send(client, arena, line)).status);
    }
    try testing.expectEqual(@as(i64, 0), (try stored_data.send(client, arena, "EXISTS a")).integer);
    try waitFor(client, arena, "PING", "DBSIZE", 0);
}

test "what has expired goes without anybody asking for it, however it got its time" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    for ([_][]const u8{
        "SET stays v",
        "HSET fields a 1 b 2",
        "HPEXPIRE fields 60 FIELDS 1 a",
        "SET a v PX 60",
        "PSETEX b 60 v",
        "MSETEX 1 c v PX 60",
        "SET d v",
        "GETEX d PX 60",
        "RPUSH e a b",
        "PEXPIRE e 60",
        "HSET f a 1 b 2",
        "HPEXPIRE f 60 FIELDS 2 a b",
        "HSETEX g PX 60 FIELDS 1 a v",
        "SET h v PX 60",
        "RENAME h i",
        "COPY i j",
        "SET k v PX 60",
        "MOVE k 3",
        "EVAL redis.call('SET',KEYS[1],1,'PX',60) 1 l",
        "MULTI",
        "ZADD m 1 a",
        "PEXPIRE m 60",
        "EXEC",
        "SET n v PX 100000",
        "PEXPIRE n 60 LT",
        // These do not go after all
        "SET stays2 v PX 60",
        "PERSIST stays2",
        "SET stays3 v PX 60",
        "SET stays3 v",
        "SET stays4 v PX 60",
        "PEXPIRE stays4 100000",
    }) |line| {
        errdefer std.debug.print("{s}\n", .{line});
        const reply = try stored_data.send(client, arena, line);
        try testing.expect(reply != .failure);
    }
    // DBSIZE counts what is there and looks at no key
    try waitFor(client, arena, "SELECT 3", "DBSIZE", 0);
    try waitFor(client, arena, "SELECT 0", "DBSIZE", 5);
    try waitFor(client, arena, "SELECT 0", "HLEN fields", 1);
    const info = (try stored_data.send(client, arena, "INFO")).text;
    for ([_][]const u8{ "expired_keys:13\r\n", "db0:keys=5,expires=1,avg_ttl=" }) |text| {
        errdefer std.debug.print("{s} is not in {s}\n", .{ text, info });
        try testing.expect(std.mem.find(u8, info, text) != null);
    }
}

test "keys that have expired stay while CLIENT PAUSE or DEBUG say so" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    try running.allowDebug();
    const client = try running.connect();
    defer client.close(testing.io);
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    for ([_][2][]const u8{
        .{ "DEBUG SET-ACTIVE-EXPIRE 0", "DEBUG SET-ACTIVE-EXPIRE 1" },
        .{ "CLIENT PAUSE 100000 WRITE", "CLIENT UNPAUSE" },
    }) |switches| {
        _ = try stored_data.send(client, arena, "SET a 1 PX 20");
        _ = try stored_data.send(client, arena, switches[0]);
        try testing.io.sleep(.fromMilliseconds(250), .awake);
        const reply = try stored_data.send(client, arena, "DBSIZE");
        try testing.expectEqual(@as(i64, 1), reply.integer);
        _ = try stored_data.send(client, arena, switches[1]);
        try waitFor(client, arena, "PING", "DBSIZE", 0);
    }
}

/// Repeat both commands until the reply to the second one is `expected`.
fn waitFor(
    client: Io.net.Stream,
    arena: std.mem.Allocator,
    first: []const u8,
    second: []const u8,
    expected: i64,
) !void {
    for (0..2000) |_| {
        _ = try stored_data.send(client, arena, first);
        if ((try stored_data.send(client, arena, second)).integer == expected) return;
        try testing.io.sleep(.fromMilliseconds(10), .awake);
    }
    const reply = try stored_data.send(client, arena, second);
    try testing.expectEqual(expected, reply.integer);
}

test "the places of keys that have expired are given back, and others keep theirs" {
    const storage = try Storage.init(testing.allocator, testing.io, 6379, "127.0.0.1");
    defer storage.deinit();
    var name_buf: [16]u8 = undefined;
    for (0..10_000) |index| {
        const name = try std.fmt.bufPrint(&name_buf, "{d}", .{index});
        const later_ms: ?i64 = if (index % 20 == 0) std.math.maxInt(i64) - 1 else null;
        try storage.putText(name, "value", if (index % 10 == 0) later_ms else 1);
    }
    const map = &storage.data.map;
    try testing.expectEqual(10_000, map.count());
    const capacity = map.places.capacity();

    var cleaner: zoltraak.expiry.Cleaner = .{};
    var removed_count: u32 = 0;
    while (true) {
        const step = cleaner.step(storage[0..1]);
        removed_count += step.removed_count;
        if (step.is_end) break;
    }
    try testing.expectEqual(9000, removed_count);
    try testing.expectEqual(1000, map.count());
    try testing.expectEqual(500, map.expiring_count);
    try testing.expect(map.places.capacity() <= capacity / 4);
    for (0..1000) |index| {
        const name = try std.fmt.bufPrint(&name_buf, "{d}", .{index * 10});
        try testing.expectEqualStrings("value", (try session.textOf(storage, name)).?);
    }
}

test "the cleaner removes whatever has expired and nothing else, however its time has changed" {
    const gpa = testing.allocator;
    const storage = try Storage.init(gpa, testing.io, 6379, "127.0.0.1");
    defer storage.deinit();
    const map = &storage.data.map;
    var random_state: std.Random.DefaultPrng = .init(testing.random_seed);
    const random = random_state.random();
    // What each key has: no time, one that is over, or one that is far away
    const times = [_]?i64{ null, 1, std.math.maxInt(i64) - 1 };
    var expected: [3000]??i64 = @splat(null);
    var cleaner: zoltraak.expiry.Cleaner = .{};
    var name_buf: [16]u8 = undefined;
    for (0..20) |_| {
        for (0..2000) |_| {
            const index = random.uintLessThan(usize, expected.len);
            const name = try std.fmt.bufPrint(&name_buf, "{d}", .{index});
            const time_ms = times[random.uintLessThan(usize, times.len)];
            if (map.getPtr(name)) |value| {
                if (value.data == .hash and value.isExpired(2)) continue;
                value.setExpiration(time_ms);
                map.noteChange(name);
            } else if (index % 2 == 0) {
                try storage.putText(name, "value", time_ms);
            } else {
                // As a whole it does not expire, but its only field does
                const fields = try storage.findOrMake(name, .hash);
                _ = try fields.put(gpa, "field", "value", .{ .at_ms = time_ms }, 0);
                map.noteChange(name);
            }
            expected[index] = time_ms;
        }
        while (!cleaner.step(storage[0..1]).is_end) {}
        var expiring_count: usize = 0;
        for (&expected, 0..) |*time_ms, index| {
            if (time_ms.* != null and time_ms.*.? == 1) time_ms.* = null;
            const name = try std.fmt.bufPrint(&name_buf, "{d}", .{index});
            try testing.expectEqual(time_ms.* != null, map.contains(name));
            const pair = map.get(name) orelse continue;
            expiring_count += @intFromBool(pair.value.firstExpiration() != null);
        }
        try testing.expectEqual(expiring_count, map.expiring_count);
    }
}

test "keys that come and go do not make it slower to look for others" {
    const storage = try Storage.init(testing.allocator, testing.io, 6379, "127.0.0.1");
    defer storage.deinit();
    const map = &storage.data.map;
    var name_buf: [16]u8 = undefined;
    // As full as the map gets before it grows
    const stays_count = 1600;
    for (0..stays_count) |index| {
        try storage.putText(try std.fmt.bufPrint(&name_buf, "{d}", .{index}), "value", null);
    }
    try testing.expectEqual(2048, map.places.capacity());
    for (stays_count..50_000) |index| {
        const name = try std.fmt.bufPrint(&name_buf, "{d}", .{index});
        try storage.putText(name, "value", null);
        storage.destroyKey(name);
        var marks_count: u32 = 0;
        const part = map.places.partAt(0).?;
        for (part.map.metadata.?[0..2048]) |place| {
            marks_count += @intFromBool(place.isTombstone());
        }
        try testing.expect(marks_count <= part.marks.count);
        // Whoever looks for a key goes on until it comes to a place without key and mark
        try testing.expect(marks_count <= (2048 - stays_count) / 2 + 1);
    }
    try testing.expectEqual(stays_count, map.count());
    for (0..stays_count) |index| {
        try testing.expect(map.contains(try std.fmt.bufPrint(&name_buf, "{d}", .{index})));
    }
}

test "a replica keeps an expired key that a client reads until its primary has changed it" {
    const gpa = testing.allocator;
    const storage = try Storage.init(gpa, testing.io, 6379, "127.0.0.1");
    defer storage.deinit();
    var turn: CommandTurn = .{ .io = testing.io, .is_taken = true };
    storage.turn = &turn;
    turn.clock.stopped_ms = 1000;
    try storage.putText("counter", "5", 2000);

    // A client reads it too late, but the primary has still used it in time
    turn.clock.stopped_ms = 3000;
    turn.keeps_expired = true;
    try testing.expectEqual(null, try session.textOf(storage, "counter"));
    try testing.expect(!storage.data.contains("counter"));
    turn.keeps_expired = false;
    turn.clock.stopped_ms = 1500;
    try testing.expectEqualStrings("5", (try session.textOf(storage, "counter")).?);

    // Whatever takes its place does not wait for the primary
    turn.clock.stopped_ms = 3000;
    turn.keeps_expired = true;
    try storage.putText("counter", "7", null);
    turn.keeps_expired = false;
    turn.clock.stopped_ms = 1500;
    try testing.expectEqualStrings("7", (try session.textOf(storage, "counter")).?);
    try testing.expectEqual(@as(usize, 1), storage.data.count());
}

test "a snapshot whose keys expire later loads without them" {
    const gpa = testing.allocator;
    const names = [_][]const u8{ "string", "list", "set", "sorted", "hash" };
    var turn: CommandTurn = .{ .io = testing.io, .is_taken = true };
    turn.clock.stopped_ms = 1000;
    const storage = try Storage.init(gpa, testing.io, 6379, "127.0.0.1");
    defer storage.deinit();
    storage.turn = &turn;
    try session.fill(storage, &.{
        "SET string v",      "RPUSH list a b",                    "SADD set a b",  "ZADD sorted 1 a 2 b",
        "HSET hash f 1 g 2", "HPEXPIREAT hash 1500 FIELDS 2 f g", "RPUSH stays a",
    });
    for (names) |name| storage.data.getPtr(name).?.setExpiration(2000);
    const bytes = try zoltraak.persistence.Persistence.saveToBytes(storage[0..1], gpa);
    defer gpa.free(bytes);

    for ([_]i64{ 1000, 2000 }) |time_ms| {
        const loaded = try Storage.init(gpa, testing.io, 6379, "127.0.0.1");
        defer loaded.deinit();
        turn.clock.stopped_ms = time_ms;
        loaded.turn = &turn;
        const count = try zoltraak.persistence.Persistence.loadFromBytes(loaded[0..1], bytes);
        const count_expected: usize = if (time_ms < 2000) names.len + 1 else 1;
        try testing.expectEqual(count_expected, count);
        try testing.expectEqual(count_expected, loaded.data.count());
        for (names) |name| {
            try testing.expectEqual(time_ms < 2000, loaded.data.contains(name));
        }
    }
}

test "a field of a hash that gets a new value keeps its expiry only where Redis keeps it" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    for ([_][2][]const u8{
        .{ "HSET h f 1 g 2", ":2\r\n" },
        .{ "HEXPIRE h 100 FIELDS 3 f x g", "*3\r\n:1\r\n:-2\r\n:1\r\n" },
        .{ "HTTL h FIELDS 1 f", "*1\r\n:100\r\n" },
        .{ "HINCRBY h f 1", ":2\r\n" },
        .{ "HTTL h FIELDS 1 f", "*1\r\n:100\r\n" },
        .{ "HSET h f 3", ":0\r\n" },
        .{ "HTTL h FIELDS 2 f g", "*2\r\n:-1\r\n:100\r\n" },
        .{ "HEXPIRE h 50 GT FIELDS 2 f g", "*2\r\n:0\r\n:0\r\n" },
        .{ "HEXPIRE h 50 LT FIELDS 2 f g", "*2\r\n:1\r\n:1\r\n" },
        .{ "HEXPIRE h 60 NX FIELDS 1 f", "*1\r\n:0\r\n" },
        .{ "HPERSIST h FIELDS 3 f f x", "*3\r\n:1\r\n:-1\r\n:-2\r\n" },
        .{ "HEXPIREAT h 1 FIELDS 1 f", "*1\r\n:2\r\n" },
        .{ "HGETALL h", "*2\r\n$1\r\ng\r\n$1\r\n2\r\n" },
        .{ "HPEXPIRE h 0 FIELDS 1 g", "*1\r\n:2\r\n" },
        .{ "EXISTS h", ":0\r\n" },
        .{
            "HEXPIRE h 9223372036854775807 FIELDS 1 f",
            "-ERR invalid expire time in 'hexpire' command\r\n",
        },
        .{
            "HEXPIRE h 1 FIELDS 2 f",
            "-ERR The `numfields` parameter must match the number of arguments\r\n",
        },
    }) |step| {
        var request_buf: [256]u8 = undefined;
        const request = try write_script.encode(&request_buf, step[0]);
        try running_server.exchange(client, request, step[1]);
    }
}
