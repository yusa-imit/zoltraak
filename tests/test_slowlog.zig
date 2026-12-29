//! What the server says of the commands that have run: SLOWLOG, LATENCY and INFO commandstats.

const std = @import("std");
const testing = std.testing;
const running_server = @import("running_server.zig");
const streams = @import("stream_helpers.zig");

const Io = std.Io;
const Running = running_server.Running;
const exchange = running_server.exchange;

/// A script that takes 300 ms or more. On a busy machine any command may take 10 ms.
const slow_script = "\"local t=redis.call('TIME') local e=t[1]*1e6+t[2]+300000 repeat " ++
    "t=redis.call('TIME') until t[1]*1e6+t[2]>=e return 1\" 0";

/// The reply to a command, as text without its lengths and with `<n>` for each number.
fn ask(client: Io.net.Stream, arena: std.mem.Allocator, line: []const u8) ![]const u8 {
    try running_server.write_all(client, line);
    try running_server.write_all(client, "\r\nECHO the-end\r\n");
    var raw: std.ArrayList(u8) = .empty;
    const end = "$7\r\nthe-end\r\n";
    while (!std.mem.endsWith(u8, raw.items, end)) {
        var buffer: [4096]u8 = undefined;
        const len = try streams.read_some(client, &buffer);
        if (len == 0) return error.EndOfStream;
        try raw.appendSlice(arena, buffer[0..len]);
    }
    var text: std.ArrayList(u8) = .empty;
    var lines = std.mem.splitSequence(u8, raw.items[0 .. raw.items.len - end.len], "\r\n");
    while (lines.next()) |part| {
        if (part.len == 0 or part[0] == '$') continue;
        try text.appendSlice(arena, if (part[0] == ':') "<n>" else part);
        try text.append(arena, ' ');
    }
    return text.items;
}

/// The line of INFO commandstats for a command, without the times.
fn statsOf(
    client: Io.net.Stream,
    arena: std.mem.Allocator,
    comptime name: []const u8,
) !?[]const u8 {
    const info = try ask(client, arena, "INFO commandstats");
    const start = "cmdstat_" ++ name ++ ":";
    const place = std.mem.find(u8, info, start) orelse return null;
    const line = info[place + start.len ..];
    const calls = line[0..std.mem.findScalar(u8, line, ',').?];
    const refused = line[std.mem.find(u8, line, "rejected_calls").?..];
    const end = std.mem.findScalar(u8, refused, ' ').?;
    return try std.fmt.allocPrint(arena, "{s},{s}", .{ calls, refused[0..end] });
}

test "SLOWLOG shows the commands that took long, by whoever they ran" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try exchange(client, "CONFIG SET slowlog-log-slower-than 150000\r\n", "+OK\r\n");
    try exchange(client, "PING\r\nSLOWLOG LEN\r\n", "+PONG\r\n:0\r\n");
    try exchange(client, "CLIENT SETNAME me\r\nEVAL " ++ slow_script ++ "\r\n", "+OK\r\n:1\r\n");
    try exchange(client, "BLPOP none 0.4\r\nSLOWLOG LEN\r\n", "*-1\r\n:1\r\n");
    const entry = try ask(client, arena, "SLOWLOG GET");
    try testing.expect(std.mem.startsWith(u8, entry, "*1 *6 <n> <n> <n> *3 EVAL local t="));
    try testing.expect(std.mem.endsWith(u8, entry, " me "));

    // 0 stands for all commands, and -1 for none
    try exchange(client, "CONFIG SET slowlog-log-slower-than 0\r\nSLOWLOG RESET\r\n", "+OK\r\n+OK\r\n");
    try exchange(client, "MULTI\r\nSET k v\r\nEXEC\r\n", "+OK\r\n+QUEUED\r\n*1\r\n+OK\r\n");
    try exchange(client, "EVAL \"return redis.call('GET','k')\" 0\r\n", "$1\r\nv\r\n");
    _ = try ask(client, arena, "NOSUCH");
    _ = try ask(client, arena, "GET");
    _ = try ask(client, arena, "INCR k");
    try exchange(client, "CONFIG SET requirepass x\r\n", "+OK\r\n");
    try exchange(client, "CONFIG SET slowlog-log-slower-than -1\r\n", "+OK\r\n");
    const all = try ask(client, arena, "SLOWLOG GET -1");
    const words = [_][]const u8{
        "ECHO the-end",                        "CONFIG SET requirepass (redacted)", "ECHO the-end",
        "INCR k",                              "ECHO the-end",                      "ECHO the-end",
        "EVAL return redis.call('GET','k') 0", "GET k",                             "SET k v",
        "MULTI",                               "SLOWLOG RESET",
    };
    var rest = all;
    // The setting holds before the command that has set it ends
    for (words[1..]) |expected| {
        const place = std.mem.find(u8, rest, expected) orelse {
            std.debug.print("no {s} in {s}\n", .{ expected, all });
            return error.NotLogged;
        };
        rest = rest[place + expected.len ..];
    }
    for ([_][]const u8{ "NOSUCH", "EXEC", "GET ?:0" }) |missing| {
        try testing.expect(std.mem.find(u8, all, missing) == null);
    }
    try testing.expect(std.mem.find(u8, all, "GET k ?:0") != null);

    try exchange(client, "CONFIG SET slowlog-max-len 2\r\nSLOWLOG LEN\r\n", "+OK\r\n:2\r\n");
    try exchange(client, "SLOWLOG GET 0\r\n", "*0\r\n");
    const refusal = "-ERR count should be greater than or equal to -1\r\n";
    try exchange(client, "SLOWLOG GET -2\r\nSLOWLOG GET x\r\n", refusal ++ refusal);
    try exchange(client, "SLOWLOG RESET\r\nSLOWLOG LEN\r\n", "+OK\r\n:0\r\n");
}

test "LATENCY takes note of what is above its threshold" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try exchange(client, "EVAL " ++ slow_script ++ "\r\nLATENCY LATEST\r\n", ":1\r\n*0\r\n");
    const none = "-ERR No samples available for event 'command'\r\n";
    try exchange(client, "LATENCY GRAPH command\r\nLATENCY HISTORY command\r\n", none ++ "*0\r\n");
    try exchange(client, "CONFIG SET latency-monitor-threshold 150\r\n", "+OK\r\n");
    try exchange(client, "EVAL " ++ slow_script ++ "\r\n", ":1\r\n");
    const latest = try ask(client, arena, "LATENCY LATEST");
    try testing.expectEqualStrings("*1 *4 command <n> <n> <n> ", latest);
    const history = try ask(client, arena, "LATENCY HISTORY command");
    try testing.expectEqualStrings("*1 *2 <n> <n> ", history);
    const graph = try ask(client, arena, "LATENCY GRAPH command");
    try testing.expect(std.mem.startsWith(u8, graph, "command - high "));
    try testing.expect(std.mem.find(u8, graph, "########") != null);
    const doctor = try ask(client, arena, "LATENCY DOCTOR");
    try testing.expect(std.mem.startsWith(u8, doctor, "command: 1 seconds"));
    try exchange(client, "LATENCY RESET nosuch command\r\nLATENCY RESET\r\n", ":1\r\n:0\r\n");
    try exchange(client, "LATENCY LATEST\r\n", "*0\r\n");
}

test "INFO commandstats and LATENCY HISTOGRAM count the commands by what became of them" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    for ([_][]const u8{
        "SET k v", "get k", "GET k", "GET", "INCR k", "CONFIG GET port", "CONFIG RESETSTAT",
    }) |line| _ = try ask(client, arena, line);
    try testing.expectEqual(null, try statsOf(client, arena, "nosuch"));
    const script = "EVAL \"return redis.pcall('INCR','k') and 1\" 0";
    for ([_][]const u8{
        "SET k v", "get k",  "GET k",   "GET",  "INCR k",
        "MULTI",   "INCR n", "EXEC",    script, "CONFIG GET port",
        "MULTI",   "INCR n", "DISCARD",
    }) |line| {
        try running_server.write_all(client, line);
        try running_server.write_all(client, "\r\n");
    }
    _ = try ask(client, arena, "PING");
    const cases = .{
        .{ "set", "calls=1,rejected_calls=0,failed_calls=0" },
        .{ "get", "calls=2,rejected_calls=1,failed_calls=0" },
        // One runs in EXEC, and two fail
        .{ "incr", "calls=3,rejected_calls=0,failed_calls=2" },
        .{ "multi", "calls=2,rejected_calls=0,failed_calls=0" },
        .{ "exec", "calls=1,rejected_calls=0,failed_calls=0" },
        .{ "eval", "calls=1,rejected_calls=0,failed_calls=0" },
        .{ "config|get", "calls=1,rejected_calls=0,failed_calls=0" },
    };
    inline for (cases) |case| {
        try testing.expectEqualStrings(case[1], (try statsOf(client, arena, case[0])).?);
    }
    const histogram = try ask(client, arena, "LATENCY HISTOGRAM set nosuch config");
    try testing.expect(std.mem.startsWith(u8, histogram, "*6 set *4 calls <n> histogram_usec *2 <n> <n> config|"));
}

test "INFO latencystats says how long the commands took" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try exchange(client, "EVAL " ++ slow_script ++ "\r\nCONFIG SET timeout 0\r\n", ":1\r\n+OK\r\n");
    const info = try ask(client, arena, "INFO latencystats");
    // 300 ms or more, in microseconds
    const start = "latency_percentiles_usec_eval:p50=";
    const place = std.mem.find(u8, info, start) orelse return error.TestUnexpectedResult;
    const line = info[place + start.len ..];
    const median = line[0..std.mem.findScalar(u8, line, ',').?];
    try testing.expect(try std.fmt.parseFloat(f64, median) >= 300_000);
    const end = std.mem.findScalar(u8, line, ' ').?;
    const all = try std.fmt.allocPrint(arena, "{s},p99={s},p99.9={s}", .{ median, median, median });
    try testing.expectEqualStrings(all, line[0..end]);
    try testing.expect(std.mem.find(u8, info, "latency_percentiles_usec_config|set:p50=") != null);
    try testing.expect(std.mem.find(u8, info, "usec_get:") == null);
}
