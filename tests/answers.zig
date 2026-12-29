//! Tables of commands with what the server has to answer, both as text.

const std = @import("std");
const testing = std.testing;
const stored_data = @import("stored_data.zig");
const zoltraak = @import("zoltraak");

const Io = std.Io;
const RespValue = zoltraak.protocol.RespValue;

/// A command as `write_script.encode` reads it, and its answer as `write` writes it. Of an error
/// only the start counts, and of a long answer or one that is `[`.
pub const Case = [2][]const u8;

/// Send all commands in their order. The test fails if any answer is another.
pub fn expect(client: Io.net.Stream, cases: []const Case) !void {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    var wrong_count: usize = 0;
    for (cases) |case| {
        defer _ = arena_state.reset(.retain_capacity);
        const reply = try stored_data.send(client, arena_state.allocator(), case[0]);
        var text: Io.Writer.Allocating = .init(arena_state.allocator());
        try write(&text.writer, reply);
        const answer = text.written();
        const is_prefix = reply == .error_string or answer.len > 60 or case[1].len == 1;
        const compared = if (is_prefix) answer[0..@min(answer.len, case[1].len)] else answer;
        if (std.mem.eql(u8, case[1], compared)) continue;
        wrong_count += 1;
        const start = answer[0..@min(answer.len, 100)];
        std.debug.print("{s}: {s} and not {s}\n", .{ case[0], start, case[1] });
    }
    try testing.expectEqual(0, wrong_count);
}

/// An array as `[a b c]`, and null as `nil`.
pub fn write(writer: *Io.Writer, reply: RespValue) !void {
    switch (reply) {
        inline .integer, .double => |number| try writer.print("{d}", .{number}),
        .simple_string, .bulk_string, .error_string => |text| try writer.writeAll(text),
        .array => |items| {
            try writer.writeByte('[');
            for (items, 0..) |item, i| {
                if (i > 0) try writer.writeByte(' ');
                try write(writer, item);
            }
            try writer.writeByte(']');
        },
        else => try writer.writeAll("nil"),
    }
}
