//! What each command is for. `command_docs.txt` has a line for each, and says the same as Redis 7.0
//! of what that has too. Between tabs there are the name, the version and the group, how the time
//! grows, and the summary. For a command that is only there for old programs, they are followed by
//! the version that has replaced it, and by what.

const std = @import("std");

const lines = @embedFile("command_docs.txt");

pub const Doc = struct {
    name: []const u8,
    since: []const u8,
    group: []const u8,
    /// Empty if nobody has said that.
    complexity: []const u8,
    summary: []const u8,
    deprecated_since: ?[]const u8,
    replaced_by: ?[]const u8,
};

pub const Iterator = struct {
    rest: std.mem.TokenIterator(u8, .scalar),

    pub fn next(self: *Iterator) ?Doc {
        var parts = std.mem.splitScalar(u8, self.rest.next() orelse return null, '\t');
        return .{
            .name = parts.first(),
            .since = parts.next().?,
            .group = parts.next().?,
            .complexity = parts.next().?,
            .summary = parts.next().?,
            .deprecated_since = parts.next(),
            .replaced_by = parts.next(),
        };
    }
};

pub fn iterate() Iterator {
    return .{ .rest = std.mem.tokenizeScalar(u8, lines, '\n') };
}

pub fn find(name: []const u8) ?Doc {
    var all = iterate();
    while (all.next()) |doc| {
        if (std.ascii.eqlIgnoreCase(doc.name, name)) return doc;
    }
    return null;
}

test "every command has a line, and every line is about a command" {
    const table = @import("command_table.zig");
    for (table.all) |command| {
        const doc = find(command.name) orelse return error.NoLine;
        try std.testing.expectEqualStrings(command.name, doc.name);
    }
    var all = iterate();
    while (all.next()) |doc| {
        try std.testing.expect(table.find(doc.name) != null);
        try std.testing.expect(doc.summary.len > 0 and doc.group.len > 0);
        _ = try std.SemanticVersion.parse(doc.since);
    }
}
