//! What a server says about its commands, and about words that are none.

const std = @import("std");
const testing = std.testing;
const answers = @import("answers.zig");
const running_server = @import("running_server.zig");
const stored_data = @import("stored_data.zig");

const Running = running_server.Running;

test "a server without a cluster has every slot, at the address where the client has found it" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const port = running.port;
    const id = (try stored_data.send(client, arena, "CLUSTER MYID")).text;
    try testing.expectEqual(40, id.len);
    const expected = [_][2][]const u8{
        .{ "CLUSTER SLOTS", try std.fmt.allocPrint(arena, "[[0 16383 [127.0.0.1 {d} {s} []]]]", .{
            port, id,
        }) },
        .{ "CLUSTER NODES", try std.fmt.allocPrint(arena, "{s} 127.0.0.1:{d}@{d} myself,master - " ++
            "0 0 1 connected 0-16383\n", .{ id, port, std.math.add(u16, port, 10_000) catch 0 }) },
        .{ "CLUSTER SHARDS", try std.fmt.allocPrint(arena, "[[slots [0 16383] nodes [[id {s} port " ++
            "{d} ip 127.0.0.1 endpoint 127.0.0.1 role master replication-offset 0 health " ++
            "online]]]]", .{ id, port }) },
        .{ try std.mem.concat(arena, u8, &.{ "CLUSTER REPLICAS ", id }), "[]" },
    };
    for (expected) |case| {
        var text: std.Io.Writer.Allocating = .init(arena);
        try answers.write(&text.writer, try stored_data.send(client, arena, case[0]));
        try testing.expectEqualStrings(case[1], text.written());
    }
    const shard = (try stored_data.send(client, arena, "CLUSTER MYSHARDID")).text;
    try testing.expectEqual(40, shard.len);
    try testing.expect(!std.mem.eql(u8, id, shard));
}

test "the README lists the commands of the server" {
    var names: std.StringArrayHashMapUnmanaged(void) = .empty;
    defer names.deinit(testing.allocator);
    defer for (names.keys()) |name| testing.allocator.free(name);
    try readCommands(&names);
    try testing.expect(names.count() > 200);

    const readme = @embedFile("readme");
    const start = std.mem.find(u8, readme, "\n## Commands\n").? + 1;
    const end = std.mem.findPos(u8, readme, start, "\n## ").?;
    var parts = std.mem.splitScalar(u8, readme[start..end], '`');
    while (parts.next()) |_| {
        const listed = parts.next() orelse break;
        var buffer: [32]u8 = undefined;
        const name = names.fetchSwapRemove(std.ascii.lowerString(&buffer, listed)) orelse {
            std.log.err("no command, or listed twice: {s}", .{listed});
            return error.TestUnexpectedResult;
        };
        testing.allocator.free(name.key);
    }
    for (names.keys()) |name| std.log.err("not in the README: {s}", .{name});
    try testing.expectEqual(0, names.count());
}

/// The names that COMMAND LIST gives. The caller frees them.
fn readCommands(names: *std.StringArrayHashMapUnmanaged(void)) !void {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try running_server.write_all(client, "COMMAND LIST\r\nPING ready\r\n");
    var buffer: [256]u8 = undefined;
    var reader = client.reader(testing.io, &buffer);
    while (true) {
        const line = try reader.interface.takeDelimiterInclusive('\n');
        const name = std.mem.trimEnd(u8, line, "\r\n");
        if (std.mem.eql(u8, name, "ready")) return;
        if (name[0] == '*' or name[0] == '$') continue;
        if (std.mem.findScalar(u8, name, '|') != null) continue; // A subcommand
        const copy = try testing.allocator.dupe(u8, name);
        errdefer testing.allocator.free(copy);
        try names.put(testing.allocator, copy, {});
    }
}
