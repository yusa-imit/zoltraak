//! What helps somebody who types commands.

const std = @import("std");
const command_table = @import("../commands/command_table.zig");
const testing = std.testing;

const Allocator = std.mem.Allocator;
const Text = []const u8;

/// Whether a line has a word that a password can stand behind. Such a line is not remembered.
pub fn hasPassword(line: Text) bool {
    const names = [_]Text{ "auth", "auth2", "setuser", "requirepass", "masterauth" };
    var words = std.mem.tokenizeAny(u8, line, " \t\"'");
    while (words.next()) |word| {
        for (names) |name| if (std.ascii.eqlIgnoreCase(word, name)) return true;
    }
    return false;
}

/// The commands, or the subcommands of one, that the end of `text` can become. They are in the case
/// that it is in.
pub fn complete(text: Text, allocator: Allocator) anyerror![]const Text {
    const start = if (std.mem.findScalarLast(u8, text, ' ')) |space| space + 1 else 0;
    const begun = text[start..];
    const name = std.mem.trim(u8, text[0..start], " ");
    const commands = if (name.len == 0)
        command_table.all
    else if (command_table.find(name)) |command|
        command.subcommands
    else
        &.{};
    const prefix_len = if (name.len == 0) 0 else name.len + 1;
    var found: std.ArrayList(Text) = .empty;
    if (begun.len == 0) return found.items;
    errdefer found.deinit(allocator);
    errdefer for (found.items) |word| allocator.free(word);
    for (commands) |command| {
        const word = command.name[prefix_len..];
        if (!std.ascii.startsWithIgnoreCase(word, begun)) continue;
        try found.ensureUnusedCapacity(allocator, 1);
        found.appendAssumeCapacity(if (std.ascii.isUpper(begun[0]))
            try std.ascii.allocUpperString(allocator, word)
        else
            try allocator.dupe(u8, word));
    }
    return found.toOwnedSlice(allocator);
}

test "a line with a password is known" {
    const secret = [_]Text{
        "auth pw",
        "  AUTH ann pw",
        "ACL SETUSER ann on >pw",
        "hello 3 auth ann pw",
        "MIGRATE h 1 k 0 9 AUTH2 ann pw",
        "config set maxmemory 1 \"requirepass\" pw",
        "CONFIG SET masterauth 'pw",
    };
    for (secret) |line| try testing.expect(hasPassword(line));
    for ([_]Text{ "", "GET author", "SET k requirepassword" }) |line| {
        try testing.expect(!hasPassword(line));
    }
}

fn expectCompletions(text: Text, words: []const Text) !void {
    const found = try complete(text, testing.allocator);
    defer testing.allocator.free(found);
    defer for (found) |word| testing.allocator.free(word);
    try testing.expectEqual(words.len, found.len);
    for (words, found) |word, completion| try testing.expectEqualStrings(word, completion);
}

test "commands and subcommands are completed" {
    try expectCompletions("lin", &.{ "lindex", "linsert" });
    try expectCompletions(" LINS", &.{"LINSERT"});
    try expectCompletions("CONFIG Re", &.{ "RESETSTAT", "REWRITE" });
    try expectCompletions("memory  u", &.{"usage"});
    // Nothing is known of keys, and of all commands at once nobody wants to know.
    for ([_]Text{ "", "get l", "config get l", "nope l" }) |text| try expectCompletions(text, &.{});
}
