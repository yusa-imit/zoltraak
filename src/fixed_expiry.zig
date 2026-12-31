//! Commands that say how long something lasts, as commands that say until when.
//!
//! A Redis before 7.0 passes on `EXPIRE k 10` as a client has sent it. Here it runs a little later,
//! and once more when the log is read after a restart, so the 10 seconds must not begin then.
//!
//! Allocation: the words that change, and the list of them.

const std = @import("std");
const numbers = @import("utils/numbers.zig");

const Allocator = std.mem.Allocator;

const Name = enum { expire, pexpire, setex, psetex, set, getex, restore };

/// The command as it is if it does not say how long, or if it cannot be read.
pub fn of(
    arena: Allocator,
    sent: []const []const u8,
    now_ms: i64,
) Allocator.Error![]const []const u8 {
    const name: Name = for (std.enums.values(Name)) |name| {
        if (isWord(sent[0], @tagName(name))) break name;
    } else return sent;
    const words = try arena.dupe([]const u8, sent);
    switch (name) {
        .expire, .pexpire => {
            if (words.len < 3) return words;
            const time = try end(arena, words[2], name == .expire, now_ms) orelse return words;
            words[0] = "PEXPIREAT";
            words[2] = time;
        },
        .setex, .psetex => {
            if (words.len != 4) return words;
            const time = try end(arena, words[2], name == .setex, now_ms) orelse return words;
            return arena.dupe([]const u8, &.{ "SET", words[1], words[3], "PXAT", time });
        },
        .set, .getex => {
            const options_index: usize = if (name == .set) 3 else 2;
            for (options_index..@max(options_index, words.len -| 1)) |index| {
                const is_seconds = isWord(words[index], "EX");
                if (!is_seconds and !isWord(words[index], "PX")) continue;
                const time = try end(arena, words[index + 1], is_seconds, now_ms) orelse continue;
                words[index] = "PXAT";
                words[index + 1] = time;
                break;
            }
        },
        .restore => {
            if (words.len < 4) return words;
            for (words[4..]) |word| if (isWord(word, "ABSTTL")) return words;
            if (std.mem.eql(u8, words[2], "0")) return words;
            const time = try end(arena, words[2], false, now_ms) orelse return words;
            words[2] = time;
            return std.mem.concat(arena, []const u8, &.{ words, &.{"ABSTTL"} });
        },
    }
    return words;
}

fn isWord(value: []const u8, word: []const u8) bool {
    return std.ascii.eqlIgnoreCase(value, word);
}

/// Null if there is no such time.
fn end(arena: Allocator, word: []const u8, is_seconds: bool, now_ms: i64) !?[]const u8 {
    const duration = numbers.parseInt(i64, word) catch return null;
    const time_ms = numbers.expiryMs(now_ms, duration, if (is_seconds) 1000 else 1) catch
        return null;
    return try std.fmt.allocPrint(arena, "{d}", .{time_ms});
}

test "how long something lasts becomes until when" {
    const testing = std.testing;
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    for ([_][2][]const u8{
        .{ "EXPIRE k 10", "PEXPIREAT k 15000" },
        .{ "expire k 10 NX", "PEXPIREAT k 15000 NX" },
        .{ "PEXPIRE k -1", "PEXPIREAT k 4999" },
        .{ "SETEX k 10 v", "SET k v PXAT 15000" },
        .{ "PSETEX k 10 v", "SET k v PXAT 5010" },
        .{ "SET k v NX EX 10", "SET k v NX PXAT 15000" },
        .{ "SET EX EX px 10 GET", "SET EX EX PXAT 5010 GET" },
        .{ "GETEX k EX 10", "GETEX k PXAT 15000" },
        .{ "RESTORE k 10 v REPLACE", "RESTORE k 5010 v REPLACE ABSTTL" },
        // Nothing to say about them
        .{ "RESTORE k 0 v", "RESTORE k 0 v" },
        .{ "RESTORE k 10 v ABSTTL", "RESTORE k 10 v ABSTTL" },
        .{ "SET k v", "SET k v" },
        .{ "SET k v EX", "SET k v EX" },
        .{ "SET k", "SET k" },
        .{ "GETEX k", "GETEX k" },
        .{ "GETEX", "GETEX" },
        .{ "PEXPIREAT k 10", "PEXPIREAT k 10" },
        .{ "EXPIRE k", "EXPIRE k" },
        .{ "EXPIRE k ten", "EXPIRE k ten" },
        .{ "EXPIRE k 9223372036854775807", "EXPIRE k 9223372036854775807" },
        .{ "SETEX k 10", "SETEX k 10" },
    }) |pair| {
        var words: std.ArrayList([]const u8) = .empty;
        var it = std.mem.splitScalar(u8, pair[0], ' ');
        while (it.next()) |word| try words.append(arena, word);
        var text: std.ArrayList(u8) = .empty;
        for (try of(arena, words.items, 5000), 0..) |word, index| {
            if (index > 0) try text.append(arena, ' ');
            try text.appendSlice(arena, word);
        }
        try testing.expectEqualStrings(pair[1], text.items);
    }
}
