//! The longest common subsequence of two texts: the most bytes that are in both in the same order.

const std = @import("std");
const assert = std.debug.assert;

const Allocator = std.mem.Allocator;

/// Bytes that are next to each other in both texts.
pub const Run = struct { starts: [2]usize, length: usize };

/// It takes a table with a cell for each pair of bytes, and this is the size of one.
pub const cell_size = @sizeOf(u32);

/// The runs in the order of the texts. `cells_max` is how large the table may be.
///
/// If there are many of the same length, it is the one that Redis finds.
pub fn find(arena: Allocator, texts: [2][]const u8, cells_max: usize) ![]const Run {
    const rows = texts[0].len + 1;
    const columns = texts[1].len + 1;
    const cells_count = std.math.mul(usize, rows, columns) catch return error.TooLong;
    if (cells_count > cells_max or cells_max > std.math.maxInt(u32)) return error.TooLong;
    // How long it is for the first bytes of the texts, as many as the row and column say
    const lengths = try arena.alloc(u32, cells_count);
    @memset(lengths[0..columns], 0);
    for (1..rows) |row| {
        const above = lengths[(row - 1) * columns ..][0..columns];
        const current = lengths[row * columns ..][0..columns];
        current[0] = 0;
        for (texts[1], 1..) |byte, column| {
            current[column] = if (byte == texts[0][row - 1])
                above[column - 1] + 1
            else
                @max(above[column], current[column - 1]);
        }
    }

    var runs: std.ArrayList(Run) = .empty;
    var ends = [2]usize{ texts[0].len, texts[1].len };
    while (ends[0] > 0 and ends[1] > 0) {
        const length = commonEnd(texts[0][0..ends[0]], texts[1][0..ends[1]]);
        for (&ends) |*end| end.* -= length;
        if (length > 0) {
            try runs.append(arena, .{ .starts = ends, .length = length });
        } else {
            const above = lengths[(ends[0] - 1) * columns + ends[1]];
            const left = lengths[ends[0] * columns + ends[1] - 1];
            ends[@intFromBool(above <= left)] -= 1;
        }
    }
    std.mem.reverse(Run, runs.items);
    assert(totalLength(runs.items) == lengths[cells_count - 1]);
    return runs.items;
}

fn commonEnd(a: []const u8, b: []const u8) usize {
    var length: usize = 0;
    while (length < @min(a.len, b.len)) : (length += 1) {
        if (a[a.len - 1 - length] != b[b.len - 1 - length]) break;
    }
    return length;
}

pub fn totalLength(runs: []const Run) usize {
    var total: usize = 0;
    for (runs) |run| total += run.length;
    return total;
}

/// What the runs have in common, from the first of the texts.
pub fn join(arena: Allocator, text: []const u8, runs: []const Run) ![]const u8 {
    var common: std.ArrayList(u8) = .empty;
    for (runs) |run| try common.appendSlice(arena, text[run.starts[0]..][0..run.length]);
    return common.items;
}

const testing = std.testing;

test "the example of Redis' documentation" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const texts = [2][]const u8{ "ohmytext", "mynewtext" };
    const runs = try find(arena, texts, 1000);
    try testing.expectEqualSlices(Run, &.{
        .{ .starts = .{ 2, 0 }, .length = 2 },
        .{ .starts = .{ 4, 5 }, .length = 4 },
    }, runs);
    try testing.expectEqualStrings("mytext", try join(arena, texts[0], runs));
    try testing.expectError(error.TooLong, find(arena, texts, 89));
    for ([_][2][]const u8{ .{ "", "a" }, .{ "a", "" }, .{ "abc", "xyz" } }) |without_common| {
        try testing.expectEqual(0, (try find(arena, without_common, 1000)).len);
    }
}
