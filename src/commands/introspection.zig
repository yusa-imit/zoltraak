const std = @import("std");
const numbers = @import("../utils/numbers.zig");
const memory_mod = @import("../storage/memory.zig");
const ListWriter = @import("../utils/list_writer.zig").ListWriter;
const Storage = memory_mod.Storage;
const Writer = @import("../protocol/writer.zig").Writer;
const LatencyMonitor = @import("../storage/latency.zig").LatencyMonitor;
const EventType = @import("../storage/latency.zig").EventType;
const client_mod = @import("./client.zig");
const RespProtocol = client_mod.RespProtocol;

/// SLOWLOG GET - Get slow log entries
pub fn cmdSlowlogGet(allocator: std.mem.Allocator, storage: *Storage, count: ?usize, protocol_version: RespProtocol) ![]const u8 {
    const entries = storage.server.slowlog.getEntries(count);

    var buf = std.ArrayList(u8).empty;
    errdefer buf.deinit(allocator);

    const w = ListWriter.init(&buf, allocator);

    // Redis returns entries in reverse chronological order (most recent first)
    try w.print("*{d}\r\n", .{entries.len});

    // Iterate in reverse to show most recent first
    var i: usize = entries.len;
    while (i > 0) {
        i -= 1;
        const entry = entries[i];

        // Command (as array of strings) - split by spaces
        var cmd_parts = std.ArrayList([]const u8).empty;
        defer cmd_parts.deinit(allocator);

        var iter = std.mem.splitSequence(u8, entry.command, " ");
        while (iter.next()) |part| {
            if (part.len > 0) {
                try cmd_parts.append(allocator, part);
            }
        }

        if (protocol_version == .RESP3) {
            // RESP3: each entry is a map with 6 named fields
            try w.writeAll("%6\r\n");
            try w.print("$2\r\nid\r\n:{d}\r\n", .{entry.id});
            try w.print("$9\r\ntimestamp\r\n:{d}\r\n", .{@divTrunc(entry.timestamp, 1_000_000)});
            try w.print("$8\r\nduration\r\n:{d}\r\n", .{entry.duration_us});
            try w.print("$4\r\nargs\r\n*{d}\r\n", .{cmd_parts.items.len});
            for (cmd_parts.items) |part| {
                try w.print("${d}\r\n{s}\r\n", .{ part.len, part });
            }
            try w.print("$11\r\nclient-addr\r\n${d}\r\n{s}\r\n", .{ entry.client_addr.len, entry.client_addr });
            try w.print("$11\r\nclient-name\r\n${d}\r\n{s}\r\n", .{ entry.client_name.len, entry.client_name });
        } else {
            // RESP2: each entry is a 6-element array
            try w.writeAll("*6\r\n");
            try w.print(":{d}\r\n", .{entry.id});
            try w.print(":{d}\r\n", .{@divTrunc(entry.timestamp, 1_000_000)});
            try w.print(":{d}\r\n", .{entry.duration_us});
            try w.print("*{d}\r\n", .{cmd_parts.items.len});
            for (cmd_parts.items) |part| {
                try w.print("${d}\r\n{s}\r\n", .{ part.len, part });
            }
            try w.print("${d}\r\n{s}\r\n", .{ entry.client_addr.len, entry.client_addr });
            try w.print("${d}\r\n{s}\r\n", .{ entry.client_name.len, entry.client_name });
        }
    }

    return buf.toOwnedSlice(allocator);
}

/// SLOWLOG LEN - Get slow log length
pub fn cmdSlowlogLen(allocator: std.mem.Allocator, storage: *Storage) ![]const u8 {
    const length = storage.server.slowlog.len();
    return std.fmt.allocPrint(allocator, ":{d}\r\n", .{length});
}

/// SLOWLOG RESET - Reset slow log
pub fn cmdSlowlogReset(allocator: std.mem.Allocator, storage: *Storage) ![]const u8 {
    storage.server.slowlog.reset();
    return std.fmt.allocPrint(allocator, "+OK\r\n", .{});
}

/// SLOWLOG HELP - Return SLOWLOG command help
pub fn cmdSlowlogHelp(allocator: std.mem.Allocator) ![]const u8 {
    var buf = std.ArrayList(u8).empty;
    errdefer buf.deinit(allocator);

    const help = [_][]const u8{
        "SLOWLOG GET [count] - Get the slow log entries",
        "SLOWLOG LEN - Get the length of the slow log",
        "SLOWLOG RESET - Clear the slow log",
        "SLOWLOG HELP - Show this help message",
    };

    try buf.appendSlice(allocator, "*");
    try buf.print(allocator, "{d}", .{help.len});
    try buf.appendSlice(allocator, "\r\n");

    for (help) |line| {
        try buf.appendSlice(allocator, "$");
        try buf.print(allocator, "{d}", .{line.len});
        try buf.appendSlice(allocator, "\r\n");
        try buf.appendSlice(allocator, line);
        try buf.appendSlice(allocator, "\r\n");
    }

    return buf.toOwnedSlice(allocator);
}

/// SLOWLOG command dispatcher
pub fn cmdSlowlog(
    allocator: std.mem.Allocator,
    storage: *Storage,
    args: []const []const u8,
    protocol_version: RespProtocol,
) ![]const u8 {
    if (args.len < 1) {
        return std.fmt.allocPrint(allocator, "-ERR wrong number of arguments for 'slowlog' command\r\n", .{});
    }

    const subcommand = args[0];

    if (std.ascii.eqlIgnoreCase(subcommand, "get")) {
        var count: ?usize = null;
        if (args.len > 1) {
            count = numbers.parseCount(args[1]) catch {
                return std.fmt.allocPrint(allocator, "-ERR value is not an integer or out of range\r\n", .{});
            };
        }
        return cmdSlowlogGet(allocator, storage, count, protocol_version);
    } else if (std.ascii.eqlIgnoreCase(subcommand, "len")) {
        return cmdSlowlogLen(allocator, storage);
    } else if (std.ascii.eqlIgnoreCase(subcommand, "reset")) {
        return cmdSlowlogReset(allocator, storage);
    } else if (std.ascii.eqlIgnoreCase(subcommand, "help")) {
        return cmdSlowlogHelp(allocator);
    } else {
        return std.fmt.allocPrint(allocator, "-ERR unknown subcommand for 'slowlog' command. Try SLOWLOG HELP.\r\n", .{});
    }
}

test "SLOWLOG GET empty" {
    const allocator = std.testing.allocator;
    var storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const result = try cmdSlowlogGet(allocator, storage, null, .RESP2);
    defer allocator.free(result);
    try std.testing.expectEqualStrings("*0\r\n", result);
}

test "SLOWLOG LEN" {
    const allocator = std.testing.allocator;
    var storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const result = try cmdSlowlogLen(allocator, storage);
    defer allocator.free(result);
    try std.testing.expectEqualStrings(":0\r\n", result);
}

test "SLOWLOG RESET" {
    const allocator = std.testing.allocator;
    var storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const result = try cmdSlowlogReset(allocator, storage);
    defer allocator.free(result);
    try std.testing.expectEqualStrings("+OK\r\n", result);
}

test "SLOWLOG integration" {
    const allocator = std.testing.allocator;
    var storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    // Add slow entries directly
    _ = try storage.server.slowlog.logCommand(15000, "GET key1", "127.0.0.1:12345", "client1");
    _ = try storage.server.slowlog.logCommand(20000, "SET key2 value2", "127.0.0.1:12346", "");

    // Test LEN
    const len_result = try cmdSlowlogLen(allocator, storage);
    defer allocator.free(len_result);
    try std.testing.expectEqualStrings(":2\r\n", len_result);

    // Test GET
    const get_result = try cmdSlowlogGet(allocator, storage, null, .RESP2);
    defer allocator.free(get_result);
    try std.testing.expect(std.mem.find(u8, get_result, "GET key1") != null);
    try std.testing.expect(std.mem.find(u8, get_result, "SET key2 value2") != null);

    // Test GET with count
    const get_one = try cmdSlowlogGet(allocator, storage, 1, .RESP2);
    defer allocator.free(get_one);
    try std.testing.expect(std.mem.find(u8, get_one, "*1\r\n") != null);

    // Test RESET
    const reset_result = try cmdSlowlogReset(allocator, storage);
    defer allocator.free(reset_result);
    try std.testing.expectEqualStrings("+OK\r\n", reset_result);

    // Verify empty after reset
    const len_after = try cmdSlowlogLen(allocator, storage);
    defer allocator.free(len_after);
    try std.testing.expectEqualStrings(":0\r\n", len_after);
}

/// LATENCY LATEST - Get latest latency samples for all event types
///
/// Returns an array where each entry is a 4-element array:
///   [event_name, unix_timestamp_sec, latest_latency_ms, all_time_max_latency_ms]
/// This matches the Redis LATENCY LATEST wire format exactly.
pub fn cmdLatencyLatest(
    allocator: std.mem.Allocator,
    storage: *Storage,
    protocol_version: RespProtocol,
) ![]const u8 {
    const latest = try storage.server.latency_monitor.getAllLatest(allocator);
    defer allocator.free(latest);

    var buf = std.ArrayList(u8).empty;
    errdefer buf.deinit(allocator);

    const w = ListWriter.init(&buf, allocator);
    const resp3 = protocol_version == .RESP3;

    try w.print("*{d}\r\n", .{latest.len});

    for (latest) |entry| {
        const event_name = entry.event.toString();
        const latest_ms = @divTrunc(entry.sample.latency, 1000);
        const max_ms = @divTrunc(entry.max_latency, 1000);

        if (resp3) {
            // RESP3: each entry is a %4 map with named keys
            // timestamp in milliseconds (field name ends with -msec)
            try w.writeAll("%4\r\n");
            try w.print("$10\r\nevent-name\r\n${d}\r\n{s}\r\n", .{ event_name.len, event_name });
            try w.print("$27\r\nlatest-event-timestamp-msec\r\n:{d}\r\n", .{entry.sample.timestamp});
            try w.print("$19\r\nlatest-latency-msec\r\n:{d}\r\n", .{latest_ms});
            try w.print("$21\r\nall-time-latency-msec\r\n:{d}\r\n", .{max_ms});
        } else {
            // RESP2: each entry is *4 [name, timestamp_sec, latest_ms, max_ms]
            try w.writeAll("*4\r\n");
            try w.print("${d}\r\n{s}\r\n", .{ event_name.len, event_name });
            const timestamp_sec = @divTrunc(entry.sample.timestamp, 1000);
            try w.print(":{d}\r\n", .{timestamp_sec});
            try w.print(":{d}\r\n", .{latest_ms});
            try w.print(":{d}\r\n", .{max_ms});
        }
    }

    return buf.toOwnedSlice(allocator);
}

/// LATENCY HISTORY - Get latency history for a specific event
///
/// Returns an array where each entry is a 2-element array:
///   [unix_timestamp_sec, latency_ms]
/// This matches the Redis LATENCY HISTORY wire format exactly.
pub fn cmdLatencyHistory(
    allocator: std.mem.Allocator,
    storage: *Storage,
    event_name: []const u8,
) ![]const u8 {
    const event_type = EventType.fromString(event_name) orelse {
        // Unknown event type → return empty array (Redis behavior)
        return std.fmt.allocPrint(allocator, "*0\r\n", .{});
    };

    const history = try storage.server.latency_monitor.getHistory(event_type, allocator);
    defer if (history) |h| allocator.free(h);

    var buf = std.ArrayList(u8).empty;
    errdefer buf.deinit(allocator);

    const w = ListWriter.init(&buf, allocator);

    if (history) |h| {
        try w.print("*{d}\r\n", .{h.len});
        for (h) |sample| {
            // Each entry: *2 [timestamp_sec, latency_ms]
            try w.writeAll("*2\r\n");
            // Timestamp stored in ms → convert to seconds
            const timestamp_sec = @divTrunc(sample.timestamp, 1000);
            try w.print(":{d}\r\n", .{timestamp_sec});
            // Latency stored in microseconds → convert to milliseconds
            const latency_ms = @divTrunc(sample.latency, 1000);
            try w.print(":{d}\r\n", .{latency_ms});
        }
    } else {
        try w.writeAll("*0\r\n");
    }

    return buf.toOwnedSlice(allocator);
}

/// LATENCY RESET - Reset latency events
pub fn cmdLatencyReset(
    allocator: std.mem.Allocator,
    storage: *Storage,
    event_names: []const []const u8,
) ![]const u8 {
    var reset_count: i64 = 0;

    if (event_names.len == 0) {
        // Reset all events
        storage.server.latency_monitor.resetAll();
        reset_count = 11; // All event types
    } else {
        // Reset specific events
        for (event_names) |event_name| {
            const event_type = EventType.fromString(event_name) orelse continue;
            if (storage.server.latency_monitor.resetEvent(event_type)) {
                reset_count += 1;
            }
        }
    }

    return std.fmt.allocPrint(allocator, ":{d}\r\n", .{reset_count});
}

/// LATENCY GRAPH - Generate ASCII art latency graph
pub fn cmdLatencyGraph(
    allocator: std.mem.Allocator,
    storage: *Storage,
    event_name: []const u8,
) ![]const u8 {
    const event_type = EventType.fromString(event_name) orelse {
        return std.fmt.allocPrint(allocator, "-ERR Invalid event type\r\n", .{});
    };

    const history = try storage.server.latency_monitor.getHistory(event_type, allocator);
    defer if (history) |h| allocator.free(h);

    var buf = std.ArrayList(u8).empty;
    errdefer buf.deinit(allocator);

    const w = ListWriter.init(&buf, allocator);

    if (history == null or history.?.len == 0) {
        const msg = "No latency data available for this event";
        try w.print("${d}\r\n{s}\r\n", .{ msg.len, msg });
        return buf.toOwnedSlice(allocator);
    }

    const h = history.?;

    // Find max latency for scaling
    var max_latency: u32 = 0;
    for (h) |sample| {
        if (sample.latency > max_latency) {
            max_latency = sample.latency;
        }
    }

    // Generate simple ASCII graph
    var graph = std.ArrayList(u8).empty;
    defer graph.deinit(allocator);

    const graph_w = ListWriter.init(&graph, allocator);
    try graph_w.print("{s}\n", .{event_name});
    try graph_w.print("Max latency: {d} us\n", .{max_latency});
    try graph_w.print("Samples: {d}\n\n", .{h.len});

    // Simple bar chart (last 40 samples)
    const start_idx = if (h.len > 40) h.len - 40 else 0;
    for (h[start_idx..]) |sample| {
        const bar_len = if (max_latency > 0) (sample.latency * 50) / max_latency else 0;
        var i: u32 = 0;
        while (i < bar_len) : (i += 1) {
            try graph_w.writeAll("#");
        }
        try graph_w.print(" {d}us\n", .{sample.latency});
    }

    const graph_str = try graph.toOwnedSlice(allocator);
    defer allocator.free(graph_str);

    try w.print("${d}\r\n{s}\r\n", .{ graph_str.len, graph_str });
    return buf.toOwnedSlice(allocator);
}

/// LATENCY HISTOGRAM - Get per-command latency histogram
pub fn cmdLatencyHistogram(
    allocator: std.mem.Allocator,
    storage: *Storage,
    command_names: []const []const u8,
) ![]const u8 {
    var buf = std.ArrayList(u8).empty;
    errdefer buf.deinit(allocator);

    const w = ListWriter.init(&buf, allocator);

    if (command_names.len == 0) {
        // Return all command histograms
        const commands = try storage.server.latency_monitor.getAllCommands(allocator);
        defer allocator.free(commands);

        try w.print("*{d}\r\n", .{commands.len});

        for (commands) |cmd| {
            const hist = storage.server.latency_monitor.getHistogram(cmd) orelse continue;

            try w.writeAll("*2\r\n");
            try w.print("${d}\r\n{s}\r\n", .{ cmd.len, cmd });

            // Histogram data as map
            try w.print("*{d}\r\n", .{hist.buckets.len * 2});
            for (hist.buckets) |bucket| {
                const key = if (bucket.latency_usec == std.math.maxInt(u32)) "inf" else try std.fmt.allocPrint(allocator, "{d}", .{bucket.latency_usec});
                defer if (bucket.latency_usec != std.math.maxInt(u32)) allocator.free(key);

                try w.print("${d}\r\n{s}\r\n", .{ key.len, key });
                try w.print(":{d}\r\n", .{bucket.count});
            }
        }
    } else {
        // Return specific command histograms
        try w.print("*{d}\r\n", .{command_names.len});

        for (command_names) |cmd| {
            const hist = storage.server.latency_monitor.getHistogram(cmd);

            if (hist) |h| {
                try w.writeAll("*2\r\n");
                try w.print("${d}\r\n{s}\r\n", .{ cmd.len, cmd });

                try w.print("*{d}\r\n", .{h.buckets.len * 2});
                for (h.buckets) |bucket| {
                    const key = if (bucket.latency_usec == std.math.maxInt(u32)) "inf" else try std.fmt.allocPrint(allocator, "{d}", .{bucket.latency_usec});
                    defer if (bucket.latency_usec != std.math.maxInt(u32)) allocator.free(key);

                    try w.print("${d}\r\n{s}\r\n", .{ key.len, key });
                    try w.print(":{d}\r\n", .{bucket.count});
                }
            } else {
                try w.writeAll("*0\r\n");
            }
        }
    }

    return buf.toOwnedSlice(allocator);
}

/// LATENCY DOCTOR - Provide automated latency analysis
pub fn cmdLatencyDoctor(
    allocator: std.mem.Allocator,
    storage: *Storage,
) ![]const u8 {
    const latest = try storage.server.latency_monitor.getAllLatest(allocator);
    defer allocator.free(latest);

    var buf = std.ArrayList(u8).empty;
    errdefer buf.deinit(allocator);

    const w = ListWriter.init(&buf, allocator);

    try w.writeAll("Latency Analysis Report:\n\n");

    if (latest.len == 0) {
        try w.writeAll("No latency events recorded.\n");
    } else {
        var high_latency_count: usize = 0;

        for (latest) |entry| {
            const event_name = entry.event.toString();
            const latency_ms = entry.sample.latency / 1000;

            // Check for high latency (>10ms)
            if (latency_ms > 10) {
                high_latency_count += 1;
                try w.print("WARNING: High latency detected in {s}: {d}ms\n", .{ event_name, latency_ms });
            }
        }

        if (high_latency_count == 0) {
            try w.writeAll("All latency events are within acceptable ranges.\n");
        } else {
            try w.print("\nRecommendations:\n", .{});
            try w.writeAll("- Check for slow commands in SLOWLOG\n");
            try w.writeAll("- Consider enabling AOF less frequently\n");
            try w.writeAll("- Monitor system CPU and I/O usage\n");
        }
    }

    const report = try buf.toOwnedSlice(allocator);
    defer allocator.free(report);

    return std.fmt.allocPrint(allocator, "${d}\r\n{s}\r\n", .{ report.len, report });
}

/// LATENCY HELP - Show LATENCY command help
pub fn cmdLatencyHelp(allocator: std.mem.Allocator) ![]const u8 {
    var buf = std.ArrayList(u8).empty;
    errdefer buf.deinit(allocator);

    const help = [_][]const u8{
        "LATENCY LATEST - Get latest latency samples for all events",
        "LATENCY HISTORY <event> - Get latency history for specific event",
        "LATENCY RESET [event ...] - Reset latency data",
        "LATENCY GRAPH <event> - Generate ASCII art latency graph",
        "LATENCY HISTOGRAM [command ...] - Get per-command latency histogram",
        "LATENCY DOCTOR - Get automated latency analysis",
        "LATENCY HELP - Show this help message",
    };

    try buf.appendSlice(allocator, "*");
    try buf.print(allocator, "{d}", .{help.len});
    try buf.appendSlice(allocator, "\r\n");

    for (help) |line| {
        try buf.appendSlice(allocator, "$");
        try buf.print(allocator, "{d}", .{line.len});
        try buf.appendSlice(allocator, "\r\n");
        try buf.appendSlice(allocator, line);
        try buf.appendSlice(allocator, "\r\n");
    }

    return buf.toOwnedSlice(allocator);
}

/// LATENCY command dispatcher
pub fn cmdLatency(
    allocator: std.mem.Allocator,
    storage: *Storage,
    args: []const []const u8,
    protocol_version: RespProtocol,
) ![]const u8 {
    if (args.len < 1) {
        return std.fmt.allocPrint(allocator, "-ERR wrong number of arguments for 'latency' command\r\n", .{});
    }

    const subcommand = args[0];

    if (std.ascii.eqlIgnoreCase(subcommand, "latest")) {
        if (args.len != 1) {
            return std.fmt.allocPrint(allocator, "-ERR wrong number of arguments for 'latency latest'\r\n", .{});
        }
        return cmdLatencyLatest(allocator, storage, protocol_version);
    } else if (std.ascii.eqlIgnoreCase(subcommand, "history")) {
        if (args.len != 2) {
            return std.fmt.allocPrint(allocator, "-ERR wrong number of arguments for 'latency history'\r\n", .{});
        }
        return cmdLatencyHistory(allocator, storage, args[1]);
    } else if (std.ascii.eqlIgnoreCase(subcommand, "reset")) {
        const events = if (args.len > 1) args[1..] else &[_][]const u8{};
        return cmdLatencyReset(allocator, storage, events);
    } else if (std.ascii.eqlIgnoreCase(subcommand, "graph")) {
        if (args.len != 2) {
            return std.fmt.allocPrint(allocator, "-ERR wrong number of arguments for 'latency graph'\r\n", .{});
        }
        return cmdLatencyGraph(allocator, storage, args[1]);
    } else if (std.ascii.eqlIgnoreCase(subcommand, "histogram")) {
        const commands = if (args.len > 1) args[1..] else &[_][]const u8{};
        return cmdLatencyHistogram(allocator, storage, commands);
    } else if (std.ascii.eqlIgnoreCase(subcommand, "doctor")) {
        if (args.len != 1) {
            return std.fmt.allocPrint(allocator, "-ERR wrong number of arguments for 'latency doctor'\r\n", .{});
        }
        return cmdLatencyDoctor(allocator, storage);
    } else if (std.ascii.eqlIgnoreCase(subcommand, "help")) {
        return cmdLatencyHelp(allocator);
    } else {
        return std.fmt.allocPrint(allocator, "-ERR unknown LATENCY subcommand '{s}'\r\n", .{subcommand});
    }
}

// Unit tests for LATENCY commands
test "cmdLatencyLatest with no events" {
    var storage = try Storage.init(std.testing.allocator, std.testing.io, "127.0.0.1", 6379);
    defer storage.deinit();

    const result = try cmdLatencyLatest(std.testing.allocator, &storage, .RESP2);
    defer std.testing.allocator.free(result);

    try std.testing.expect(std.mem.find(u8, result, "*0\r\n") != null);
}

test "cmdLatencyLatest with events" {
    var storage = try Storage.init(std.testing.allocator, std.testing.io, "127.0.0.1", 6379);
    defer storage.deinit();

    // Record 1ms (1000us) for command and 5ms (5000us) for fork
    try storage.server.latency_monitor.recordEvent(.command, 1000);
    try storage.server.latency_monitor.recordEvent(.fork, 5000);

    const result = try cmdLatencyLatest(std.testing.allocator, &storage, .RESP2);
    defer std.testing.allocator.free(result);

    // Should start with *2 (2 event entries)
    try std.testing.expect(std.mem.find(u8, result, "*2\r\n") != null);
    // Each entry should be *4 (name, timestamp_sec, latest_ms, max_ms)
    try std.testing.expect(std.mem.find(u8, result, "*4\r\n") != null);
    // Event names present
    try std.testing.expect(std.mem.find(u8, result, "command") != null);
    try std.testing.expect(std.mem.find(u8, result, "fork") != null);
    // Latencies in milliseconds: 1000us → 1ms, 5000us → 5ms
    try std.testing.expect(std.mem.find(u8, result, ":1\r\n") != null);
    try std.testing.expect(std.mem.find(u8, result, ":5\r\n") != null);
}

test "cmdLatencyLatest max_latency tracking" {
    var storage = try Storage.init(std.testing.allocator, std.testing.io, "127.0.0.1", 6379);
    defer storage.deinit();

    // Record multiple events - max should be 10000us = 10ms
    try storage.server.latency_monitor.recordEvent(.command, 2000);
    try storage.server.latency_monitor.recordEvent(.command, 10000);
    try storage.server.latency_monitor.recordEvent(.command, 3000);

    const result = try cmdLatencyLatest(std.testing.allocator, &storage, .RESP2);
    defer std.testing.allocator.free(result);

    // Latest latency: 3ms (3000us), max latency: 10ms (10000us)
    try std.testing.expect(std.mem.find(u8, result, ":10\r\n") != null); // max_ms
    try std.testing.expect(std.mem.find(u8, result, ":3\r\n") != null); // latest_ms
}

test "cmdLatencyHistory" {
    var storage = try Storage.init(std.testing.allocator, std.testing.io, "127.0.0.1", 6379);
    defer storage.deinit();

    // Record 500us and 1500us events
    try storage.server.latency_monitor.recordEvent(.aof_write, 500);
    try storage.server.latency_monitor.recordEvent(.aof_write, 1500);

    const result = try cmdLatencyHistory(std.testing.allocator, &storage, "aof-write");
    defer std.testing.allocator.free(result);

    // Should have 2 entries
    try std.testing.expect(std.mem.find(u8, result, "*2\r\n") != null);
    // Each entry should be [timestamp_sec, latency_ms]
    // 500us → 0ms, 1500us → 1ms
    try std.testing.expect(std.mem.find(u8, result, ":0\r\n") != null); // 500us → 0ms
    try std.testing.expect(std.mem.find(u8, result, ":1\r\n") != null); // 1500us → 1ms
}

test "cmdLatencyHistory unknown event returns empty array" {
    // Regression test: unknown event types were returning ERR instead of empty array.
    // Redis behavior: LATENCY HISTORY <unknown> returns *0\r\n (empty array).
    var storage = try Storage.init(std.testing.allocator, std.testing.io, "127.0.0.1", 6379);
    defer storage.deinit();

    const result = try cmdLatencyHistory(std.testing.allocator, &storage, "not-a-real-event");
    defer std.testing.allocator.free(result);

    // Should return empty array, not an error
    try std.testing.expectEqualStrings("*0\r\n", result);
}

test "cmdLatencyHistory returns correct Redis format" {
    var storage = try Storage.init(std.testing.allocator, std.testing.io, "127.0.0.1", 6379);
    defer storage.deinit();

    // Record 5ms (5000us) event
    try storage.server.latency_monitor.recordEvent(.command, 5000);

    const result = try cmdLatencyHistory(std.testing.allocator, &storage, "command");
    defer std.testing.allocator.free(result);

    // Should have 1 entry: *1 then *2 [timestamp_sec, 5ms]
    try std.testing.expect(std.mem.startsWith(u8, result, "*1\r\n"));
    try std.testing.expect(std.mem.find(u8, result, "*2\r\n") != null);
    try std.testing.expect(std.mem.find(u8, result, ":5\r\n") != null); // 5ms
}

test "cmdLatencyReset specific event" {
    var storage = try Storage.init(std.testing.allocator, std.testing.io, "127.0.0.1", 6379);
    defer storage.deinit();

    try storage.server.latency_monitor.recordEvent(.command, 1000);

    const events = [_][]const u8{"command"};
    const result = try cmdLatencyReset(std.testing.allocator, &storage, &events);
    defer std.testing.allocator.free(result);

    try std.testing.expectEqualStrings(":1\r\n", result);

    // Verify reset
    const latest = try cmdLatencyLatest(std.testing.allocator, &storage, .RESP2);
    defer std.testing.allocator.free(latest);
    try std.testing.expect(std.mem.find(u8, latest, "*0\r\n") != null);
}

test "cmdLatencyReset all events" {
    var storage = try Storage.init(std.testing.allocator, std.testing.io, "127.0.0.1", 6379);
    defer storage.deinit();

    try storage.server.latency_monitor.recordEvent(.command, 1000);
    try storage.server.latency_monitor.recordEvent(.fork, 5000);

    const result = try cmdLatencyReset(std.testing.allocator, &storage, &[_][]const u8{});
    defer std.testing.allocator.free(result);

    try std.testing.expectEqualStrings(":11\r\n", result);
}

test "cmdLatencyGraph" {
    var storage = try Storage.init(std.testing.allocator, std.testing.io, "127.0.0.1", 6379);
    defer storage.deinit();

    try storage.server.latency_monitor.recordEvent(.fork, 5000);

    const result = try cmdLatencyGraph(std.testing.allocator, &storage, "fork");
    defer std.testing.allocator.free(result);

    try std.testing.expect(std.mem.find(u8, result, "fork") != null);
    try std.testing.expect(std.mem.find(u8, result, "5000us") != null);
}

test "cmdLatencyHistogram" {
    var storage = try Storage.init(std.testing.allocator, std.testing.io, "127.0.0.1", 6379);
    defer storage.deinit();

    try storage.server.latency_monitor.recordCommandLatency("GET", 100);
    try storage.server.latency_monitor.recordCommandLatency("SET", 200);

    const result = try cmdLatencyHistogram(std.testing.allocator, &storage, &[_][]const u8{});
    defer std.testing.allocator.free(result);

    try std.testing.expect(std.mem.find(u8, result, "GET") != null);
    try std.testing.expect(std.mem.find(u8, result, "SET") != null);
}

test "cmdLatencyDoctor" {
    var storage = try Storage.init(std.testing.allocator, std.testing.io, "127.0.0.1", 6379);
    defer storage.deinit();

    const result = try cmdLatencyDoctor(std.testing.allocator, &storage);
    defer std.testing.allocator.free(result);

    try std.testing.expect(std.mem.find(u8, result, "Latency Analysis") != null);
}

test "cmdLatencyHelp" {
    const result = try cmdLatencyHelp(std.testing.allocator);
    defer std.testing.allocator.free(result);

    try std.testing.expect(std.mem.find(u8, result, "LATENCY LATEST") != null);
    try std.testing.expect(std.mem.find(u8, result, "LATENCY HELP") != null);
}

test "SLOWLOG GET RESP2 returns flat arrays" {
    const allocator = std.testing.allocator;
    var storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    _ = try storage.server.slowlog.logCommand(15000, "GET mykey", "127.0.0.1:12345", "myapp");

    const result = try cmdSlowlogGet(allocator, storage, null, .RESP2);
    defer allocator.free(result);

    // RESP2: outer array with 1 entry, each entry is *6 array
    try std.testing.expect(std.mem.startsWith(u8, result, "*1\r\n"));
    try std.testing.expect(std.mem.find(u8, result, "*6\r\n") != null);
    // Should NOT contain map marker
    try std.testing.expect(std.mem.find(u8, result, "%6\r\n") == null);
    try std.testing.expect(std.mem.find(u8, result, "GET") != null);
    try std.testing.expect(std.mem.find(u8, result, "mykey") != null);
    try std.testing.expect(std.mem.find(u8, result, "127.0.0.1:12345") != null);
    try std.testing.expect(std.mem.find(u8, result, "myapp") != null);
}

test "SLOWLOG GET RESP3 returns maps" {
    const allocator = std.testing.allocator;
    var storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    _ = try storage.server.slowlog.logCommand(20000, "SET foo bar", "127.0.0.1:9999", "client1");

    const result = try cmdSlowlogGet(allocator, storage, null, .RESP3);
    defer allocator.free(result);

    // RESP3: outer array with 1 entry, each entry is %6 map
    try std.testing.expect(std.mem.startsWith(u8, result, "*1\r\n"));
    try std.testing.expect(std.mem.find(u8, result, "%6\r\n") != null);
    // Should NOT contain RESP2 array-per-entry marker
    try std.testing.expect(std.mem.find(u8, result, "*6\r\n") == null);
    // Map keys present
    try std.testing.expect(std.mem.find(u8, result, "id") != null);
    try std.testing.expect(std.mem.find(u8, result, "timestamp") != null);
    try std.testing.expect(std.mem.find(u8, result, "duration") != null);
    try std.testing.expect(std.mem.find(u8, result, "args") != null);
    try std.testing.expect(std.mem.find(u8, result, "client-addr") != null);
    try std.testing.expect(std.mem.find(u8, result, "client-name") != null);
    // Values present
    try std.testing.expect(std.mem.find(u8, result, "SET") != null);
    try std.testing.expect(std.mem.find(u8, result, "foo") != null);
    try std.testing.expect(std.mem.find(u8, result, "127.0.0.1:9999") != null);
}

test "SLOWLOG GET RESP3 empty returns empty outer array" {
    const allocator = std.testing.allocator;
    var storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const result = try cmdSlowlogGet(allocator, storage, null, .RESP3);
    defer allocator.free(result);

    try std.testing.expectEqualStrings("*0\r\n", result);
}

test "SLOWLOG GET RESP3 duration field reflects microseconds" {
    const allocator = std.testing.allocator;
    var storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    _ = try storage.server.slowlog.logCommand(12345, "HSET myhash f1 v1", "127.0.0.1:1111", "");

    const result = try cmdSlowlogGet(allocator, storage, null, .RESP3);
    defer allocator.free(result);

    // Duration 12345 µs should appear as integer after "duration" key
    try std.testing.expect(std.mem.find(u8, result, "duration") != null);
    try std.testing.expect(std.mem.find(u8, result, ":12345\r\n") != null);
}
