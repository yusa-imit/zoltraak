//! What a server that is one of a group does not run (see `group.zig`): whatever would change who
//! leads, or make a copy of the data that the group knows nothing of, and on a server that does not
//! lead, all that has to do with the data. So a client that has the wrong server learns of it with
//! the first command, and never reads something old without having asked for that (READONLY).
//!
//! Allocation: only for a message.

const std = @import("std");
const command_table = @import("command_table.zig");
const ReplicationState = @import("../storage/replication.zig").ReplicationState;
const Storage = @import("../storage/memory.zig").Storage;

/// What a command does, as far as that matters here.
pub const Use = enum {
    /// Nothing of the kind below.
    none,
    /// It reads or changes data. The reply says something about it.
    data,
    /// It sends messages or listens to them. Without a cluster only the server that leads knows of
    /// all.
    messages,
    /// It changes the group itself.
    group,
    /// It is about servers that copy each other, or about the log of this one.
    copies,

    pub fn of(words: []const []const u8) Use {
        // An unknown command is refused as such
        const info = command_table.findCalled(words) orelse return .none;
        if (special.get(info.name)) |use| return use;
        if (info.hasFlag("stale")) return .none;
        const has_data = info.first_key != 0 or info.hasFlag("readonly") or info.hasFlag("write");
        return if (has_data) .data else .none;
    }
};

/// Those of which the table does not say it.
const special = std.StaticStringMap(Use).initComptime(.{
    .{ "debug", .data },
    .{ "eval", .data },
    .{ "eval_ro", .data },
    .{ "evalsha", .data },
    .{ "evalsha_ro", .data },
    .{ "exec", .data },
    .{ "fcall", .data },
    .{ "fcall_ro", .data },
    .{ "function|dump", .data },
    .{ "function|list", .data },
    .{ "watch", .data },
    .{ "lolwut", .none },
    .{ "psubscribe", .messages },
    .{ "publish", .messages },
    .{ "spublish", .messages },
    .{ "ssubscribe", .messages },
    .{ "subscribe", .messages },
    .{ "bgrewriteaof", .copies },
    .{ "failover", .copies },
    .{ "psync", .copies },
    .{ "raft|add", .group },
    .{ "raft|remove", .group },
    .{ "replconf", .copies },
    .{ "replicaof", .copies },
    .{ "slaveof", .copies },
    .{ "sync", .copies },
});

pub const not_in_group_message =
    "ERR This server is one of a group (raft-nodes), where that is not possible";

pub const too_long_message = "ERR That is more than the log of the group takes at once. " ++
    "raft-log-size has to be ten times as much on all servers";

/// Why the server must not run the command, or null if it may. `repl` is that of a server in a
/// group. `is_write` is whether the command may change data.
pub fn refusal(
    gpa: std.mem.Allocator,
    repl: *const ReplicationState,
    storage: *const Storage,
    words: []const []const u8,
    is_write: bool,
    client_id: u64,
) !?[]const u8 {
    const use: Use = .of(words);
    if (use == .copies) return not_in_group_message;
    if (repl.role == .primary or use == .none) return null;
    // In a cluster every server hears all, and shard channels have been looked at with the keys
    if (use == .messages and repl.group.?.cluster != null) return null;
    const is_old_enough = storage.cluster.hasReadonly(client_id);
    if (use == .data and !is_write and is_old_enough) return null;
    if (use == .messages and isAboutServers(words)) return null;
    const host = repl.primary_host orelse "";
    if (host.len == 0 or repl.link != .up) return "MASTERDOWN No server leads the group now";
    return try std.fmt.allocPrint(
        gpa,
        "READONLY You can't use a replica for that. {s}:{d} leads the group",
        .{ host, repl.primary_port },
    );
}

/// Whether a client wants to hear only what every server says by itself, as a Sentinel does: who
/// leads (`+switch-master`).
fn isAboutServers(words: []const []const u8) bool {
    for ([_][]const u8{ "SUBSCRIBE", "PSUBSCRIBE" }) |name| {
        if (std.ascii.eqlIgnoreCase(words[0], name)) break;
    } else return false;
    for (words[1..]) |channel| {
        if (channel.len == 0 or channel[0] != '+' and channel[0] != '-') return false;
    }
    return true;
}

test "only what the servers say can be heard everywhere" {
    try std.testing.expect(isAboutServers(&.{ "subscribe", "+switch-master", "-sdown" }));
    try std.testing.expect(isAboutServers(&.{ "PSUBSCRIBE", "+*" }));
    try std.testing.expect(!isAboutServers(&.{ "SUBSCRIBE", "+switch-master", "news" }));
    try std.testing.expect(!isAboutServers(&.{ "PSUBSCRIBE", "*" }));
    try std.testing.expect(!isAboutServers(&.{ "PUBLISH", "+switch-master", "me" }));
}

test "what a command does to the data of a group" {
    const expectEqual = std.testing.expectEqual;
    try expectEqual(Use.data, Use.of(&.{ "GET", "a" }));
    try expectEqual(Use.data, Use.of(&.{ "set", "a", "b" }));
    try expectEqual(Use.data, Use.of(&.{"dbsize"}));
    try expectEqual(Use.data, Use.of(&.{ "EVAL", "return 1", "0" }));
    try expectEqual(Use.data, Use.of(&.{"EXEC"}));
    try expectEqual(Use.none, Use.of(&.{"PING"}));
    try expectEqual(Use.none, Use.of(&.{"INFO"}));
    try expectEqual(Use.none, Use.of(&.{ "CLIENT", "LIST" }));
    try expectEqual(Use.none, Use.of(&.{ "CONFIG", "GET", "*" }));
    try expectEqual(Use.data, Use.of(&.{ "FUNCTION", "LIST" }));
    try expectEqual(Use.data, Use.of(&.{ "OBJECT", "ENCODING", "a" }));
    try expectEqual(Use.data, Use.of(&.{ "KEYS", "*" }));
    try expectEqual(Use.none, Use.of(&.{"MULTI"}));
    try expectEqual(Use.none, Use.of(&.{"NOSUCHCOMMAND"}));
    try expectEqual(Use.messages, Use.of(&.{ "SUBSCRIBE", "a" }));
    try expectEqual(Use.copies, Use.of(&.{ "REPLICAOF", "a", "1" }));
}
