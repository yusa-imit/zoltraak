//! INFO (`src/commands/info.zig`): which parts of it a client gets.

const std = @import("std");
const testing = std.testing;
const running_server = @import("running_server.zig");

const Io = std.Io;
const Running = running_server.Running;

const io = testing.io;

/// The titles of all parts, in one line.
fn titlesOf(client: Io.net.Stream, request: []const u8, buffer: []u8) ![]const u8 {
    try running_server.write_all(client, request);
    var read_buffer: [4096]u8 = undefined;
    var reader = client.reader(io, &read_buffer);
    const head = try reader.interface.takeDelimiterInclusive('\n');
    var left = try std.fmt.parseInt(usize, std.mem.trimEnd(u8, head[1..], "\r\n"), 10) + 2;
    var titles: Io.Writer = .fixed(buffer);
    while (left > 0) {
        const line = try reader.interface.takeDelimiterInclusive('\n');
        left -= line.len;
        if (line[0] == '#') try titles.print("{s} ", .{std.mem.trimEnd(u8, line[2..], "\r\n")});
    }
    return titles.buffered();
}

test "INFO: the parts that Redis 7.0 gives" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(io);
    const all = "Server Clients Memory Persistence Stats Replication CPU Modules Commandstats " ++
        "Errorstats Latencystats Cluster Keyspace ";
    const usual = "Server Clients Memory Persistence Stats Replication CPU Modules Errorstats " ++
        "Cluster Keyspace ";
    for ([_][2][]const u8{
        .{ "INFO\r\n", usual },
        .{ "INFO default\r\n", usual },
        .{ "INFO all\r\n", all },
        .{ "INFO everything\r\n", all },
        .{ "INFO CPU\r\n", "CPU " },
        // More than one, in the usual order and each once
        .{ "INFO keyspace server Server\r\n", "Server Keyspace " },
        .{ "INFO default commandstats latencystats\r\n", all },
        .{ "INFO nosuch\r\n", "" },
        .{ "INFO nosuch stats\r\n", "Stats " },
    }) |pair| {
        var buffer: [512]u8 = undefined;
        try testing.expectEqualStrings(pair[1], try titlesOf(client, pair[0], &buffer));
    }
}
