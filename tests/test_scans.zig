//! SCAN and its relatives, which clients call in steps.

const std = @import("std");
const testing = std.testing;
const answers = @import("answers.zig");
const running_server = @import("running_server.zig");
const stored_data = @import("stored_data.zig");
const zoltraak = @import("zoltraak");

const RespValue = zoltraak.protocol.RespValue;
const Running = running_server.Running;

const wrong_type = "WRONGTYPE Operation against a key holding the wrong kind of value";
const no_integer = "ERR value is not an integer or out of range";

test "one step is enough for a small collection" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try answers.expect(client, &.{
        .{ "SCAN 0", "[0 []]" },
        .{ "HSCAN none 0", "[0 []]" },
        .{ "HSCAN none 0 COUNT x OVER", "[0 []]" },
        .{ "HSCAN none x", "ERR invalid cursor" },
        .{ "HSCAN none -", "ERR invalid cursor" },
        .{ "HSCAN none 18446744073709551616", "ERR invalid cursor" },
        // Any number that has a place in 64 bits is one, however it is written
        .{ "HSCAN none 18446744073709551615", "[0 []]" },
        .{ "HSCAN none -0", "[0 []]" },
        .{ "HSCAN none +01", "[0 []]" },
        .{ "HSET h a 1 b 2", "2" },
        .{ "HSCAN h 0", "[0 [a 1 b 2]]" },
        .{ "HSCAN h 0 COUNT 1", "[0 [a 1 b 2]]" },
        .{ "HSCAN h 0 MATCH b*", "[0 [b 2]]" },
        .{ "HSCAN h 0 match z* count 5", "[0 []]" },
        .{ "HSCAN h 0 COUNT 0", "ERR syntax error" },
        .{ "HSCAN h 0 COUNT x", no_integer },
        .{ "HSCAN h 0 COUNT", "ERR syntax error" },
        .{ "HSCAN h 0 TYPE string", "ERR syntax error" },
        .{ "SADD s 1", "1" },
        .{ "SSCAN s 0", "[0 [1]]" },
        .{ "SSCAN h 0", wrong_type },
        .{ "ZADD z 1.5 a 1 b", "2" },
        .{ "ZSCAN z 0", "[0 [b 1 a 1.5]]" },
        .{ "ZSCAN z 0 MATCH a", "[0 [a 1.5]]" },
        .{ "ZSCAN s 0", wrong_type },
        .{ "HSCAN z 0", wrong_type },
        .{ "SCAN 0 TYPE zset", "[0 [z]]" },
        .{ "SCAN 0 TYPE ZSET COUNT 100", "[0 [z]]" },
        .{ "SCAN 0 TYPE nothing", "[0 []]" },
        .{ "SCAN 0 MATCH ?", "[" },
        .{ "SCAN 0 MATCH s", "[0 [s]]" },
        .{ "SCAN x", "ERR invalid cursor" },
        .{ "SCAN 0 COUNT -1", "ERR syntax error" },
    });
    // Redis has this since version 7.4
    try answers.expect(client, &.{
        .{ "HSCAN h 0 NOVALUES", "[0 [a b]]" },
        .{ "HSCAN h 0 NOVALUES MATCH a", "[0 [a]]" },
        .{ "SSCAN s 0 NOVALUES", "ERR NOVALUES option can only be used in HSCAN" },
    });
}

test "a scan and KEYS reply with arrays in RESP3 too" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    _ = try stored_data.send(client, arena, "HELLO 3");
    _ = try stored_data.send(client, arena, "ZADD z 1.5 a");
    const keys = try stored_data.send(client, arena, "KEYS *");
    try testing.expectEqualStrings("z", keys.array[0].bulk_string);
    const scan = try stored_data.send(client, arena, "SCAN 0");
    try testing.expectEqualStrings("z", scan.array[1].array[0].bulk_string);
    const zscan = try stored_data.send(client, arena, "ZSCAN z 0");
    try testing.expectEqualStrings("a", zscan.array[1].array[0].bulk_string);
    try testing.expectEqualStrings("1.5", zscan.array[1].array[1].bulk_string);
}

/// Something that a scan goes through: how to scan it, and to add an element and to remove one.
const Scanned = struct {
    scan: []const u8,
    add: []const u8,
    remove: []const u8,
    /// How many words of the reply are about one element.
    words_count: usize = 1,
};

const scanned = [_]Scanned{
    .{ .scan = "SCAN {d} COUNT 7", .add = "SET {d} v", .remove = "DEL {d}" },
    .{ .scan = "SSCAN s {d} COUNT 7", .add = "SADD s {d} x", .remove = "SREM s {d}" },
    .{
        .scan = "HSCAN h {d} COUNT 7",
        .add = "HSET h {d} v",
        .remove = "HDEL h {d}",
        .words_count = 2,
    },
    .{
        .scan = "ZSCAN z {d} COUNT 7",
        .add = "ZADD z 1 {d}",
        .remove = "ZREM z {d}",
        .words_count = 2,
    },
};

test "what stays is found while others come and go" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    var random_state = std.Random.DefaultPrng.init(testing.random_seed);
    inline for (scanned) |kind| try expectAllFound(client, random_state.random(), kind);
}

fn expectAllFound(
    client: std.Io.net.Stream,
    random: std.Random,
    comptime kind: Scanned,
) !void {
    const gpa = testing.allocator;
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    _ = try stored_data.send(client, arena, "FLUSHALL");

    // The even numbers stay, the odd ones go one after the other
    const staying = 600;
    for (0..2 * staying) |number| {
        const command = try std.fmt.allocPrint(arena, kind.add, .{number});
        _ = try stored_data.send(client, arena, command);
    }
    var found: std.AutoHashMapUnmanaged(usize, void) = .empty;
    defer found.deinit(gpa);
    var next_number: usize = 2 * staying;
    var cursor: u64 = 0;
    for (0..10 * staying) |_| {
        const command = try std.fmt.allocPrint(arena, kind.scan, .{cursor});
        const reply = (try stored_data.send(client, arena, command)).array;
        cursor = try std.fmt.parseInt(u64, reply[0].bulk_string, 10);
        var index: usize = 0;
        while (index < reply[1].array.len) : (index += kind.words_count) {
            const word = reply[1].array[index].bulk_string;
            const number = std.fmt.parseInt(usize, word, 10) catch continue;
            try found.put(gpa, number, {});
        }
        if (cursor == 0) break;
        for (0..random.uintAtMost(usize, 9)) |_| {
            const is_new = random.uintLessThan(u8, 3) == 0;
            const odd = 2 * random.uintLessThan(usize, staying) + 1;
            const change = if (is_new)
                try std.fmt.allocPrint(arena, kind.add, .{next_number})
            else
                try std.fmt.allocPrint(arena, kind.remove, .{odd});
            next_number += @intFromBool(is_new);
            _ = try stored_data.send(client, arena, change);
        }
    } else return error.EndlessScan;
    for (0..staying) |half| try testing.expect(found.contains(2 * half));
}
