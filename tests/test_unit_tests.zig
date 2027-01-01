//! Tests run only if a program of tests names their file.

const std = @import("std");

const Io = std.Io;
const testing = std.testing;

/// Where the tests of a folder are, and the programs there that name the other files.
const Folder = struct { path: []const u8, programs: []const []const u8 };

const folders = [_]Folder{
    .{ .path = "src", .programs = &.{ "main.zig", "cli.zig" } },
    .{ .path = "tests", .programs = &.{ "all.zig", "table.zig" } },
};

test "every file that has a test is named by a program that runs it" {
    var missing_count: usize = 0;
    for (folders) |folder| missing_count += try countMissing(folder);
    try testing.expectEqual(0, missing_count);
}

fn countMissing(folder: Folder) !usize {
    const io = testing.io;
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const dir = try Io.Dir.cwd().openDir(io, folder.path, .{ .iterate = true });
    defer dir.close(io);
    var named: std.StringHashMapUnmanaged(void) = .empty;
    for (folder.programs) |program| {
        try named.put(arena, program, {});
        const text = try dir.readFileAlloc(io, program, arena, .unlimited);
        var lines = std.mem.splitScalar(u8, text, '\n');
        while (lines.next()) |line| {
            const start = "    _ = @import(\"";
            if (!std.mem.startsWith(u8, line, start)) continue;
            const end = std.mem.findScalarPos(u8, line, start.len, '"').?;
            try named.put(arena, line[start.len..end], {});
        }
    }
    try testing.expect(named.count() > 30);

    var missing_count: usize = 0;
    var walker = try dir.walk(testing.allocator);
    defer walker.deinit();
    while (try walker.next(io)) |entry| {
        if (entry.kind != .file or !std.mem.endsWith(u8, entry.path, ".zig")) continue;
        const text = try dir.readFileAlloc(io, entry.path, arena, .unlimited);
        if (std.mem.find(u8, text, "\ntest \"") == null or named.contains(entry.path)) continue;
        std.debug.print("nobody runs the tests of {s}/{s}\n", .{ folder.path, entry.path });
        missing_count += 1;
    }
    return missing_count;
}
