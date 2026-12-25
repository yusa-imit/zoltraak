//! The append-only file, piece by piece. `test_restart.zig` has the way through a whole server.

const std = @import("std");
const testing = std.testing;
const zoltraak = @import("zoltraak");

const aof = zoltraak.aof;
const RespValue = zoltraak.protocol.RespValue;

test "a cut file ends after its last whole command or transaction" {
    const del = "*2\r\n$3\r\nDEL\r\n$1\r\na\r\n";
    const whole = del ++ "#TS:12\r\n" ++ "*1\r\n$8\r\nFLUSHALL\r\n";
    const transaction = "*1\r\n$5\r\nMULTI\r\n" ++ whole ++ "*1\r\n$4\r\nEXEC\r\n";
    const data = whole ++ transaction;
    for (0..data.len + 1) |len| {
        const found = aof.extent(.{ .data = data[0..len] });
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
        const found = aof.extent(.{ .data = data });
        try testing.expectEqual(.damaged, found.reason);
        try testing.expectEqual(whole.len, found.end);
    }
}

test "the record of a command has what changed data and nothing else" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const storage = try zoltraak.storage.Storage.init(testing.allocator, testing.io, 6379, "::1");
    defer storage.deinit();
    try storage.set("here", "v", null);

    const Case = struct { command: []const u8, reply: []const u8, recorded: ?[]const u8 };
    const cases = [_]Case{
        .{ .command = "SET k v", .reply = "+OK\r\n", .recorded = "SET k v" },
        .{ .command = "SET k v NX", .reply = "$-1\r\n", .recorded = null },
        .{ .command = "SET k v NX", .reply = "_\r\n", .recorded = null },
        // There was no old value
        .{ .command = "SET k v get", .reply = "$-1\r\n", .recorded = "SET k v get" },
        .{ .command = "SET get get XX", .reply = "$-1\r\n", .recorded = null },
        .{ .command = "GETSET k v", .reply = "$-1\r\n", .recorded = "GETSET k v" },
        .{ .command = "LPOP k", .reply = "$-1\r\n", .recorded = null },
        .{ .command = "LPUSH k v", .reply = "-WRONGTYPE\r\n", .recorded = null },
        .{ .command = "SPOP k", .reply = "$1\r\na\r\n", .recorded = "SREM k a" },
        .{ .command = "SPOP k 2", .reply = "*2\r\n$1\r\na\r\n$1\r\nb\r\n", .recorded = "SREM k a b" },
        .{ .command = "SPOP k 2", .reply = "~2\r\n$1\r\na\r\n$1\r\nb\r\n", .recorded = "SREM k a b" },
        .{ .command = "SPOP k 2", .reply = "*0\r\n", .recorded = null },
        .{ .command = "SORT k STORE gone", .reply = ":0\r\n", .recorded = "DEL gone" },
        // A key named like an option is none
        .{
            .command = "SORT k BY store GET limit STORE by",
            .reply = ":0\r\n",
            .recorded = "DEL by",
        },
        .{
            .command = "XREADGROUP GROUP block c COUNT 1 BLOCK 0 STREAMS block >",
            .reply = "*1\r\n",
            .recorded = "XREADGROUP GROUP block c COUNT 1 STREAMS block >",
        },
        // Keys that MIGRATE has moved are gone, even if it failed for another one
        .{ .command = "MIGRATE h 1 k 0 9", .reply = "+OK\r\n", .recorded = "DEL k" },
        .{ .command = "MIGRATE h 1 here 0 9 COPY", .reply = "+OK\r\n", .recorded = null },
        .{
            .command = "MIGRATE h 1 \"\" 0 9 KEYS k here l",
            .reply = "-ERR\r\n",
            .recorded = "DEL k l",
        },
    };
    for (cases) |case| {
        var values = std.ArrayList(RespValue).empty;
        var it = std.mem.splitScalar(u8, case.command, ' ');
        while (it.next()) |word| try values.append(arena, .{ .bulk_string = word });
        const name = values.items[0].bulk_string;
        try testing.expect(zoltraak.write_commands.isWrite(name, values.items));
        const words =
            try zoltraak.write_commands.record(arena, storage, name, values.items, case.reply);
        const text = if (words) |list| try std.mem.join(arena, " ", list) else null;
        try testing.expectEqualDeep(case.recorded, text);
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
        var values: [8]RespValue = undefined;
        var count: usize = 0;
        var it = std.mem.splitScalar(u8, line, ' ');
        while (it.next()) |word| : (count += 1) values[count] = .{ .bulk_string = word };
        const name = values[0].bulk_string;
        try testing.expect(!zoltraak.write_commands.isWrite(name, values[0..count]));
    }
}

test "the keys that a command names are found" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const cases = [_][2][]const u8{
        .{ "SET a 1 EX 10", "a" },
        .{ "del a b", "a b" },
        .{ "MSET a 1 b 2", "a b" },
        .{ "RENAME a b", "a b" },
        .{ "BLPOP a b 5", "a b" },
        .{ "ZUNIONSTORE a 2 b c", "a" },
        .{ "LMPOP 1 a LEFT", "1 a LEFT" },
        .{ "FLUSHALL", "" },
        .{ "SET", "" },
    };
    for (cases) |case| {
        var words = std.ArrayList(RespValue).empty;
        var it = std.mem.splitScalar(u8, case[0], ' ');
        while (it.next()) |word| try words.append(arena, .{ .bulk_string = word });
        const keys = try zoltraak.restore.namedKeys(arena, words.items);
        try testing.expectEqualStrings(case[1], try std.mem.join(arena, " ", keys));
    }
}
