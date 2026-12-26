//! What a server does with `maxmemory`, and how much memory it says that it has, compared with
//! redis-server 7.0.15.

const std = @import("std");
const testing = std.testing;
const answers = @import("answers.zig");
const running_server = @import("running_server.zig");
const stored_data = @import("stored_data.zig");

const Allocator = std.mem.Allocator;
const Io = std.Io;
const Running = running_server.Running;

const Storage = @import("zoltraak").storage.Storage;

const refusal = "OOM command not allowed when used memory > 'maxmemory'.";

test "without a policy a server that has too much refuses what may need more" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    const other = try running.connect();
    defer other.close(testing.io);
    try answers.expect(client, &.{
        .{ "SET a 1", "OK" },
        .{ "RPUSH l x", "1" },
        .{ "MULTI", "OK" },
        .{ "APPEND a 1", "QUEUED" },
        .{ "CONFIG SET maxmemory 1", "QUEUED" },
        .{ "EXEC", "[2 OK]" },
        .{ "SET a 2", refusal },
        .{ "GET a", "11" },
        .{ "LPUSH l y", refusal },
        .{ "DEL l", "1" },
        .{ "EXPIRE a 100", "1" },
        .{ "PUBLISH a b", "0" },
        .{ "EVAL return^redis.call('GET',KEYS[1]) 1 a", "11" },
        .{ "EVAL return^redis.call('SET',KEYS[1],1) 1 a", refusal },
        .{ "GET a", "11" },
        // A script that has changed something comes to its end
        .{ "EVAL redis.call('DEL',KEYS[1])return^redis.call('SET',KEYS[1],3) 1 a", "OK" },
        .{ "GET a", "3" },
        .{ "MULTI", "OK" },
        .{ "GET a", refusal },
        .{ "EXEC", "EXECABORT Transaction discarded because of previous errors." },
        .{ "MULTI", "OK" },
        .{ "DISCARD", "OK" },
        .{ "CONFIG SET maxmemory 0", "OK" },
        .{ "MULTI", "OK" },
        .{ "SET a 4", "QUEUED" },
    });
    try answers.expect(other, &.{.{ "CONFIG SET maxmemory 1b", "OK" }});
    try answers.expect(client, &.{
        .{ "EXEC", "EXECABORT Transaction discarded because of: " ++ refusal },
        .{ "GET a", "3" },
        .{ "CONFIG SET maxmemory 0", "OK" },
        .{ "SET a 5", "OK" },
        .{ "INFO stats", "# Stats" },
    });
}

test "a script that says that it needs no memory runs without" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    try answers.expect(client, &.{.{ "CONFIG SET maxmemory 1", "OK" }});
    for ([_][3][]const u8{
        .{ "EVAL", "#!lua\nreturn 'yes'", refusal },
        .{ "EVAL", "#!lua flags=no-writes\nreturn 'yes'", "yes" },
        .{ "EVAL_RO", "#!lua flags=no-writes\nreturn 'yes'", "yes" },
        .{ "EVAL", "#!lua flags=allow-oom\nredis.call('SET','a',1) return 'yes'", "yes" },
    }) |case| {
        const reply = try stored_data.sendWords(client, arena, &.{ case[0], case[1], "0" });
        const text = if (reply == .error_string) reply.error_string else reply.bulk_string;
        try testing.expectStringStartsWith(text, case[2]);
    }
}

/// Of the 40 keys of a test, `k00` is the one of most use and `k39` the one of least.
const keys_count = 40;

const Filling = struct {
    expires: bool = false,
    /// What RESTORE takes about the use of a key, and the number for the first key.
    use: ?[]const u8 = null,
    first: i64 = 0,
    /// How much more it is for each key that follows.
    step: i64 = 0,
};

/// Put `prefix`00 and those that follow it into the server, each about a kilobyte.
fn fill(client: Io.net.Stream, arena: Allocator, prefix: []const u8, options: Filling) !void {
    const value: [1000]u8 = @splat('v');
    _ = try stored_data.sendWords(client, arena, &.{ "SET", "source", &value });
    const dump = (try stored_data.send(client, arena, "DUMP source")).bulk_string;
    _ = try stored_data.send(client, arena, "DEL source");
    for (0..keys_count) |index| {
        const key = try std.fmt.allocPrint(arena, "{s}{d:0>2}", .{ prefix, index });
        const number = options.first + options.step * @as(i64, @intCast(index));
        // The keys of least use go soonest
        const left_ms: usize = if (options.expires) 100_000 * (keys_count - index) else 0;
        const words = [_][]const u8{
            "RESTORE",
            key,
            try std.fmt.allocPrint(arena, "{d}", .{left_ms}),
            dump,
            options.use orelse "",
            try std.fmt.allocPrint(arena, "{d}", .{number}),
        };
        const count: usize = if (options.use == null) 4 else 6;
        const reply = try stored_data.sendWords(client, arena, words[0..count]);
        try testing.expectEqualStrings("OK", reply.simple_string);
    }
}

/// Allow so many bytes less than the server has now. It has nearly that at the end.
fn shrink(running: *Running, client: Io.net.Stream, arena: Allocator, bytes: u64) !void {
    const used = running.server.state.memory.used();
    const line = try std.fmt.allocPrint(arena, "CONFIG SET maxmemory {d}", .{used - bytes});
    _ = try stored_data.send(client, arena, line);
    _ = try stored_data.send(client, arena, "PING");
    // The server can still hold what the last command needed when its reply is here
    for (0..5000) |_| {
        if (running.server.state.memory.used() < used - bytes / 2) return;
        try testing.io.sleep(.fromMilliseconds(1), .awake);
    }
    return error.TooMuchMemory;
}

/// Which keys with that prefix are left, in their order.
fn keysLeft(client: Io.net.Stream, arena: Allocator, prefix: []const u8) ![]const []const u8 {
    const line = try std.fmt.allocPrint(arena, "KEYS {s}*", .{prefix});
    const reply = try stored_data.send(client, arena, line);
    const keys = try arena.alloc([]const u8, reply.array.len);
    for (keys, reply.array) |*key, item| key.* = item.bulk_string;
    std.mem.sort([]const u8, keys, {}, struct {
        fn isLess(_: void, a: []const u8, b: []const u8) bool {
            return std.mem.lessThan(u8, a, b);
        }
    }.isLess);
    return keys;
}

test "the keys that go are those of least use" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    // So many that a search looks at each key
    _ = try stored_data.send(client, arena, "CONFIG SET maxmemory-samples 64");
    for ([_][]const u8{
        "allkeys-lru",  "allkeys-lfu",  "allkeys-random",
        "volatile-lru", "volatile-lfu", "volatile-random",
        "volatile-ttl",
    }) |policy| {
        errdefer std.debug.print("{s}\n", .{policy});
        defer _ = arena_state.reset(.retain_capacity);
        const is_volatile = std.mem.startsWith(u8, policy, "volatile");
        const line = try std.fmt.allocPrint(arena, "CONFIG SET maxmemory-policy {s}", .{policy});
        _ = try stored_data.send(client, arena, line);
        if (std.mem.endsWith(u8, policy, "lru")) {
            const use = "IDLETIME";
            try fill(client, arena, "k", .{ .expires = is_volatile, .use = use, .step = 10 });
        } else if (std.mem.endsWith(u8, policy, "lfu")) {
            var options: Filling = .{ .use = "FREQ", .first = 100, .step = -2 };
            options.expires = is_volatile;
            try fill(client, arena, "k", options);
        } else {
            try fill(client, arena, "k", .{ .expires = is_volatile });
        }
        if (is_volatile) try fill(client, arena, "stays", .{});
        try shrink(&running, client, arena, 20 * 1024);

        const left = try keysLeft(client, arena, "k");
        try testing.expect(left.len >= 10 and left.len <= 25);
        if (!std.mem.endsWith(u8, policy, "random")) for (left, 0..) |key, index| {
            try testing.expectEqual(index, try std.fmt.parseInt(usize, key[1..], 10));
        };
        if (is_volatile) {
            // Those that never expire do not go, and then there is nothing left to do
            try shrink(&running, client, arena, 40 * 1024);
            try testing.expectEqual(0, (try keysLeft(client, arena, "k")).len);
            try testing.expectEqual(keys_count, (try keysLeft(client, arena, "stays")).len);
            try answers.expect(client, &.{.{ "SET a 1", refusal }});
        }
        try answers.expect(client, &.{ .{ "FLUSHALL", "OK" }, .{ "CONFIG SET maxmemory 0", "OK" } });
    }
}

test "a key that goes is gone for everybody" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    const listener = try running.connect();
    defer listener.close(testing.io);
    try running_server.speak_resp3(listener);
    try answers.expect(client, &.{
        .{ "CONFIG SET notify-keyspace-events Ee", "OK" },
        .{ "CONFIG SET maxmemory-policy allkeys-lru", "OK" },
        .{ "SET a 1", "OK" },
    });
    try running_server.run_unread(listener, "SUBSCRIBE __keyevent@0__:evicted");
    try running_server.run_unread(listener, "CLIENT TRACKING on");
    try running_server.exchange(listener, "*2\r\n$3\r\nGET\r\n$1\r\na\r\n", "$1\r\n1\r\n");
    try answers.expect(client, &.{
        .{ "WATCH a", "OK" },
        .{ "CONFIG SET maxmemory 1", "OK" },
        // It does not help, but all that may go has gone
        .{ "SET b 1", refusal },
        .{ "DBSIZE", "0" },
        .{ "CONFIG SET maxmemory 0", "OK" },
        .{ "MULTI", "OK" },
        .{ "PING", "QUEUED" },
        .{ "EXEC", "nil" },
    });
    const event = ">3\r\n$7\r\nmessage\r\n$22\r\n__keyevent@0__:evicted\r\n$1\r\na\r\n";
    const news = ">2\r\n$10\r\ninvalidate\r\n*1\r\n$1\r\na\r\n";
    try running_server.expect_reply(listener, event ++ news);
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const info = (try stored_data.send(client, arena_state.allocator(), "INFO stats")).bulk_string;
    try testing.expect(std.mem.find(u8, info, "\r\nevicted_keys:1\r\n") != null);
}

test "how long ago and how often a key was used" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    try fill(client, arena, "k", .{ .use = "IDLETIME", .first = 100, .step = 1 });
    try answers.expect(client, &.{
        .{ "OBJECT IDLETIME k00", "100" },
        .{ "OBJECT FREQ k00", "ERR An LFU maxmemory policy is not selected" },
        // To ask about a key is no use of it
        .{ "EXISTS k00", "1" },
        .{ "TTL k00", "-1" },
        .{ "TYPE k00", "string" },
        .{ "OBJECT ENCODING k00", "raw" },
        .{ "MEMORY USAGE k00", "1" },
        .{ "OBJECT IDLETIME k00", "100" },
        .{ "STRLEN k00", "1000" },
        .{ "OBJECT IDLETIME k00", "0" },
        .{ "CLIENT NO-TOUCH on", "OK" },
        .{ "STRLEN k01", "1000" },
        .{ "EVAL return^redis.call('STRLEN',KEYS[1]) 1 k01", "1000" },
        .{ "OBJECT IDLETIME k01", "101" },
        .{ "TOUCH k01", "1" },
        .{ "OBJECT IDLETIME k01", "0" },
        .{ "CLIENT NO-TOUCH off", "OK" },
        .{ "EVAL return^redis.call('STRLEN',KEYS[1]) 1 k02", "1000" },
        .{ "OBJECT IDLETIME k02", "0" },
        .{ "RENAME k03 a", "OK" },
        .{ "CONFIG SET maxmemory-policy ALLKEYS-lfu", "OK" },
        .{ "CONFIG GET maxmemory-policy", "[maxmemory-policy allkeys-lfu]" },
        .{ "OBJECT IDLETIME k00", "ERR An LFU maxmemory policy is selected" },
        .{ "SET new 1", "OK" },
        .{ "OBJECT FREQ new", "5" },
        .{ "GET new", "1" },
        .{ "OBJECT FREQ new", "6" },
    });
    _ = try stored_data.send(client, arena, "FLUSHALL");
    try fill(client, arena, "k", .{ .use = "FREQ", .first = 200, .step = 1 });
    try answers.expect(client, &.{
        .{ "OBJECT FREQ k09", "209" },
        // A new value is a use of the key like any other
        .{ "CONFIG SET lfu-log-factor 0", "OK" },
        .{ "SET k09 1", "OK" },
        .{ "OBJECT FREQ k09", "210" },
    });
}

test "a server says how much memory it has" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const before = try memoryLine(client, arena, "used_memory");
    try testing.expect(before <= try memoryLine(client, arena, "used_memory_peak"));
    const million = 1 << 20;
    const bytes = try arena.alloc(u8, million);
    @memset(bytes, 'v');
    _ = try stored_data.sendWords(client, arena, &.{ "SET", "a", bytes });
    const with_value = try memoryLine(client, arena, "used_memory");
    try testing.expect(with_value >= before + million and with_value < before + 2 * million);
    try testing.expect(try memoryLine(client, arena, "used_memory_dataset") >= million);
    try testing.expect(try memoryLine(client, arena, "used_memory_rss") >= million);
    const usage = (try stored_data.send(client, arena, "MEMORY USAGE a")).integer;
    try testing.expect(usage >= million and usage < million + 8192); // In whole pages

    const stats = (try stored_data.send(client, arena, "MEMORY STATS")).array;
    try testing.expectEqualStrings("total.allocated", stats[2].bulk_string);
    try testing.expect(stats[3].integer >= before + million);
    try testing.expectEqualStrings("fragmentation.bytes", stats[stats.len - 2].bulk_string);

    try answers.expect(client, &.{.{ "DEL a", "1" }});
    const after = try memoryLine(client, arena, "used_memory");
    try testing.expect(after < before + million / 2);
    try testing.expect(try memoryLine(client, arena, "used_memory_peak") >= with_value);
    try answers.expect(client, &.{
        .{ "MEMORY USAGE a", "nil" },
        .{ "MEMORY USAGE a SAMPLES", "ERR syntax error" },
        .{ "MEMORY USAGE a SAMPLES 5", "nil" },
        .{ "MEMORY USAGE a SAMPLES -1", "ERR syntax error" },
        .{ "MEMORY PURGE", "OK" },
        .{ "MEMORY DOCTOR", "This server uses very little memory" },
        .{ "MEMORY foo", "ERR unknown subcommand 'foo'. Try MEMORY HELP." },
        .{ "MEMORY USAGE", "ERR wrong number of arguments for 'memory|usage' command" },
        .{ "MEMORY HELP", "[MEMORY <subcommand>" },
    });
}

fn memoryLine(client: Io.net.Stream, arena: Allocator, name: []const u8) !u64 {
    const info = (try stored_data.send(client, arena, "INFO memory")).bulk_string;
    var lines = std.mem.tokenizeSequence(u8, info, "\r\n");
    while (lines.next()) |line| {
        const colon = std.mem.findScalar(u8, line, ':') orelse continue;
        if (std.mem.eql(u8, line[0..colon], name)) {
            return std.fmt.parseInt(u64, line[colon + 1 ..], 10);
        }
    }
    return error.NoSuchLine;
}

test "the settings about memory take what Redis takes" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try answers.expect(client, &.{
        .{ "CONFIG SET maxmemory 2mb", "OK" },
        .{ "CONFIG GET maxmemory", "[maxmemory 2097152]" },
        .{ "CONFIG SET maxmemory -1", "ERR" },
        .{ "CONFIG SET maxmemory-policy foo", "ERR" },
        .{ "CONFIG SET maxmemory-samples 0", "ERR" },
        .{ "CONFIG SET maxmemory-samples 100", "OK" },
        .{ "CONFIG SET maxmemory-eviction-tenacity 101", "ERR" },
        .{ "CONFIG SET maxmemory-eviction-tenacity 100", "OK" },
        .{ "CONFIG SET lfu-log-factor -1", "ERR" },
        .{ "CONFIG SET lfu-log-factor 1000", "OK" },
        .{ "CONFIG SET lfu-decay-time -1", "ERR" },
        .{ "CONFIG SET lfu-decay-time 0", "OK" },
        .{ "CONFIG GET lfu*", "[" },
    });
    const limits = running.server.state.config.limits;
    try testing.expectEqual(2 << 20, limits.bytes_max);
    try testing.expectEqual(100, limits.samples_count);
    try testing.expectEqual(1000, limits.log_factor);
    try testing.expectEqual(0, limits.decay_minutes);
}

test "modules hear how much of maxmemory is in use" {
    const storage = try Storage.init(testing.allocator, testing.io, 6379, "127.0.0.1");
    defer storage.deinit();
    const modules = &storage.server.modules;
    try testing.expectEqual(0, modules.getUsedMemoryRatio());
    const used = storage.server.memory.used();
    try testing.expect(used > 0);
    storage.server.config.limits.bytes_max = used * 2;
    try testing.expectApproxEqAbs(@as(f32, 0.5), modules.getUsedMemoryRatio(), 0.001);
}
