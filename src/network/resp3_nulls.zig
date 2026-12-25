//! How a client that speaks RESP3 is told that there is nothing.
//!
//! The commands write their replies in the way of RESP2, which has two nulls: a string and an
//! array of the length -1. RESP3 has one of its own, and clients that speak it do not know the
//! others: some wait for a string that never comes.
//!
//! Allocation: a new reply, if there is a null in it.

const std = @import("std");
const Allocator = std.mem.Allocator;

const null_resp3 = "_\r\n";

/// The same reply with the nulls of RESP3.
pub fn convert(arena: Allocator, reply: []const u8) Allocator.Error![]const u8 {
    var converted = std.ArrayList(u8).empty;
    var copied: usize = 0;
    var pos: usize = 0;
    // The parts of an array follow it like values of their own, so depth does not matter
    while (pos < reply.len) {
        const start = pos;
        const line_len = std.mem.find(u8, reply[start..], "\r\n") orelse break;
        pos = start + line_len + "\r\n".len;
        switch (reply[start]) {
            // What follows them has any bytes in it, or for an array values of its own
            '$', '*', '!', '=' => |kind| {
                const len = std.fmt.parseInt(i64, reply[start + 1 ..][0 .. line_len - 1], 10) catch
                    break;
                if (len < 0) {
                    try converted.appendSlice(arena, reply[copied..start]);
                    try converted.appendSlice(arena, null_resp3);
                    copied = pos;
                } else if (kind != '*') {
                    pos += @intCast(len + "\r\n".len);
                }
            },
            else => {},
        }
    }
    if (copied == 0) return reply;
    try converted.appendSlice(arena, reply[copied..]);
    return converted.items;
}

test "convert finds the nulls and nothing that only looks like one" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const cases = [_][2][]const u8{
        .{ "$-1\r\n", "_\r\n" },
        .{ "*-1\r\n", "_\r\n" },
        .{ "+OK\r\n", "+OK\r\n" },
        .{ ":-1\r\n", ":-1\r\n" },
        .{ "", "" },
        .{ "$0\r\n\r\n$-1\r\n", "$0\r\n\r\n_\r\n" },
        // MGET, and a value that contains the bytes of a null
        .{
            "*4\r\n$-1\r\n$8\r\nx\r\n$-1\r\n\r\n$-1\r\n:2\r\n",
            "*4\r\n_\r\n$8\r\nx\r\n$-1\r\n\r\n_\r\n:2\r\n",
        },
        .{ "%1\r\n$1\r\na\r\n*2\r\n*-1\r\n,1.5\r\n", "%1\r\n$1\r\na\r\n*2\r\n_\r\n,1.5\r\n" },
        // Nothing to go by, so leave the rest as it is
        .{ "$-1\r\n$x\r\n$-1\r\n", "_\r\n$x\r\n$-1\r\n" },
        .{ "$5\r\nab", "$5\r\nab" },
    };
    for (cases) |case| try std.testing.expectEqualStrings(case[1], try convert(arena, case[0]));
}
