//! Which commands of a client may run one after another without that others get the turn between
//! them. That is much faster for a client that sends many at once, as what they change goes into
//! the log together, and nobody has to be woken for each.
//!
//! Allocation: none.

const std = @import("std");
const command_table = @import("command_table.zig");
const Command = command_table.Command;
const Use = @import("group_rules.zig").Use;

pub const TurnRule = enum {
    /// Those of the same client before and after it may have the same turn.
    shared,
    /// The same, but it runs others, and one of these may lend the turn. Whoever has that
    /// meanwhile must not see what is in no log yet, nor overtake a reply.
    settled,
    /// It has a turn of its own.
    alone,

    /// `info` is what the table says of the command, or null if it does not know it.
    pub fn of(words: []const []const u8, info: ?*const Command) TurnRule {
        const command = info orelse return .alone;
        if (special.get(command.name)) |rule| return rule;
        if (command.mayWait()) return .alone;
        return if (Use.of(words) == .data) .shared else .alone;
    }
};

/// Those of which the table does not say it.
const special = std.StaticStringMap(TurnRule).initComptime(.{
    .{ "debug", .alone },
    .{ "discard", .shared },
    .{ "echo", .shared },
    .{ "eval", .settled },
    .{ "eval_ro", .settled },
    .{ "evalsha", .settled },
    .{ "evalsha_ro", .settled },
    .{ "exec", .settled },
    .{ "fcall", .settled },
    .{ "fcall_ro", .settled },
    .{ "multi", .shared },
    .{ "ping", .shared },
    .{ "publish", .shared },
    .{ "select", .shared },
    .{ "spublish", .shared },
    .{ "unwatch", .shared },
});

fn expectRule(rule: TurnRule, words: []const []const u8) !void {
    try std.testing.expectEqual(rule, TurnRule.of(words, command_table.findCalled(words)));
}

test "what may share a turn" {
    try expectRule(.shared, &.{ "get", "a" });
    try expectRule(.shared, &.{ "SET", "a", "b" });
    try expectRule(.shared, &.{ "ZUNION", "1", "a" });
    try expectRule(.shared, &.{"PING"});
    try expectRule(.settled, &.{"EXEC"});
    try expectRule(.settled, &.{ "EVALSHA", "abc", "0" });
    try expectRule(.alone, &.{ "BLPOP", "a", "0" });
    try expectRule(.alone, &.{ "XREAD", "STREAMS", "a", "0" });
    try expectRule(.alone, &.{ "WAIT", "1", "0" });
    try expectRule(.alone, &.{ "CONFIG", "SET", "maxmemory", "1" });
    try expectRule(.alone, &.{ "SUBSCRIBE", "news" });
    try expectRule(.alone, &.{ "PSYNC", "?", "-1" });
    try expectRule(.alone, &.{"SHUTDOWN"});
    try expectRule(.alone, &.{ "DEBUG", "RELOAD" });
    try expectRule(.alone, &.{"NOSUCHCOMMAND"});
}
