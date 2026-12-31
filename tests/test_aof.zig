//! What is in the append-only log, piece by piece. `test_restart.zig` has the way through a whole server.

const std = @import("std");
const testing = std.testing;
const Running = @import("running_server.zig").Running;
const Session = @import("session.zig").Session;
const zoltraak = @import("zoltraak");

const aof_file = zoltraak.aof_file;
const command_table = zoltraak.command_table;

test "a cut file ends after its last whole command or transaction" {
    const del = "*2\r\n$3\r\nDEL\r\n$1\r\na\r\n";
    const whole = del ++ "#TS:12\r\n" ++ "*1\r\n$8\r\nFLUSHALL\r\n";
    const transaction = "*1\r\n$5\r\nMULTI\r\n" ++ whole ++ "*1\r\n$4\r\nEXEC\r\n";
    const data = whole ++ transaction;
    for (0..data.len + 1) |len| {
        const found = aof_file.extent(.{ .data = data[0..len] });
        const ends = [_]usize{ 0, del.len, del.len + 8, whole.len, data.len };
        var end: usize = 0;
        for (ends) |candidate| {
            if (candidate <= len) end = candidate;
        }
        try testing.expectEqual(end, found.end);
        try testing.expectEqual(end == len, found.reason == .complete);
        try testing.expect(found.reason != .damaged);
    }
}

test "bytes that are no record are damage, wherever they stand" {
    const whole = "*1\r\n$8\r\nFLUSHALL\r\n";
    const tails = [_][]const u8{
        "\x00\x00", "x",               "*0\r\n",    "*x\r\n",      "*1\r\nx",
        "*1\r\r",   "*1\r\n$1\r\nabc", "#TX:1\r\n", "$1\r\na\r\n", "*99999999999999999999999\r\n",
    };
    for (tails) |tail| {
        var buf: [64]u8 = undefined;
        const data = try std.fmt.bufPrint(&buf, "{s}{s}", .{ whole, tail });
        const found = aof_file.extent(.{ .data = data });
        try testing.expectEqual(.damaged, found.reason);
        try testing.expectEqual(whole.len, found.end);
    }
}

/// Takes the place of a group, and keeps the commands that go into its log.
const Recorder = struct {
    text: std.ArrayList(u8) = .empty,

    fn sink(self: *Recorder) zoltraak.aof.Sink {
        const record_len_max = 1 << 20;
        return .{
            .context = self,
            .append = append,
            .note = note,
            .record_len_max = record_len_max,
            .fail = fail,
        };
    }

    fn append(_: *anyopaque, _: []const u8) error{NotRecorded}!void {}

    fn fail(_: *anyopaque) void {}

    fn note(context: *anyopaque, _: u16, words: []const []const u8) void {
        const self: *Recorder = @ptrCast(@alignCast(context));
        for (words, 0..) |word, index| {
            // A dump is no text
            const is_dump = index == 3 and std.mem.eql(u8, words[0], "RESTORE");
            const shown = if (is_dump) "dump" else word;
            const separator = if (index > 0) " " else "";
            self.text.print(testing.allocator, "{s}{s}", .{ separator, shown }) catch
                @panic("no memory");
        }
        self.text.append(testing.allocator, '\n') catch @panic("no memory");
    }
};

test "the record of a command has what changed data and nothing else" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var other: Running = undefined;
    try other.start();
    defer other.deinit();
    var session: Session = undefined;
    try session.init(testing.allocator);
    defer session.deinit();
    var recorder: Recorder = .{};
    defer recorder.text.deinit(testing.allocator);
    const aof = try zoltraak.aof.Aof.forGroup(testing.allocator, testing.io, recorder.sink());
    defer aof.close();
    session.aof = aof;

    const cases = [_][2][]const u8{
        .{ "SET k v", "SET k v\n" },
        .{ "SET k w NX", "" },
        .{ "DEL k none", "DEL k none\n" },
        .{ "SADD s a", "SADD s a\n" },
        .{ "SPOP s 0", "" },
        .{ "SPOP s", "SREM s a\n" },
        .{ "SPOP s", "" },
        .{ "SADD s a", "SADD s a\n" },
        .{ "SPOP s 5", "SREM s a\n" },
        .{ "RPUSH l 2 1", "RPUSH l 2 1\n" },
        .{ "SORT l", "" },
        // A key named like an option is none
        .{ "SORT l BY store GET limit STORE by", "RESTORE by 0 dump REPLACE\n" },
        .{ "SORT none STORE by", "DEL by\n" },
        .{ "SORT none STORE by", "" },
        .{ "BLPOP none l 0", "BLPOP none l 0\n" },
        .{ "FLUSHALL ASYNC", "FLUSHALL ASYNC\n" },
        // Keys that MIGRATE has moved are gone, even if it failed for another one
        .{ "MSET a 1 b 2 c 3", "MSET a 1 b 2 c 3\n" },
        .{ "MIGRATE 127.0.0.1 PORT b 0 1000 COPY", "" },
        .{ "MIGRATE 127.0.0.1 PORT '' 0 1000 KEYS a b none c", "DEL a c\n" },
    };
    const port = try std.fmt.allocPrint(arena, "{d}", .{other.port});
    for (cases) |case| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        var words = std.ArrayList([]const u8).empty;
        var it = std.mem.splitScalar(u8, case[0], ' ');
        while (it.next()) |word| {
            const is_empty = std.mem.eql(u8, word, "''");
            const is_port = std.mem.eql(u8, word, "PORT");
            try words.append(arena, if (is_empty) "" else if (is_port) port else word);
        }
        recorder.text.clearRetainingCapacity();
        _ = try session.execute(arena, words.items);
        try testing.expectEqualStrings(case[1], recorder.text.items);
    }
}

test "SORT and GEORADIUS change data only if they store the result" {
    const lines = [_][]const u8{
        "SORT k",
        "SORT k BY store",
        "SORT k LIMIT 0 1 GET store ASC",
        "GEORADIUS store 1 2 3 km",
        "GEORADIUSBYMEMBER k store 3 km WITHCOORD",
    };
    for (lines) |line| {
        var words: [8][]const u8 = undefined;
        var count: usize = 0;
        var it = std.mem.splitScalar(u8, line, ' ');
        while (it.next()) |word| : (count += 1) words[count] = word;
        const info = command_table.findCalled(words[0..count]).?;
        try testing.expect(!zoltraak.write_commands.isWrite(info, words[0..count]));
    }
}
