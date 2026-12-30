//! The commands to publish messages and to listen to them.
//!
//! Who listens gets one answer for each channel that it names, in the same form as a message. In
//! RESP2 it cannot tell other answers from messages, so it may hardly send any other command.

const std = @import("std");
const glob = @import("../utils/glob.zig");
const Call = @import("call.zig").Call;
const Command = @import("call.zig").Command;
const Kind = @import("../storage/pubsub.zig").Kind;

pub const commands = [_]struct { []const u8, Command }{
    .{ "SUBSCRIBE", subscribe },
    .{ "UNSUBSCRIBE", unsubscribe },
    .{ "PSUBSCRIBE", psubscribe },
    .{ "PUNSUBSCRIBE", punsubscribe },
    .{ "SSUBSCRIBE", ssubscribe },
    .{ "SUNSUBSCRIBE", sunsubscribe },
    .{ "PUBLISH", publish },
    .{ "SPUBLISH", spublish },
    .{ "PUBSUB", pubsub },
    .{ "PING", ping },
};

/// Whether a client that speaks RESP2 may send a command while it listens to something.
pub fn mayRunWhileListening(name: []const u8) bool {
    const allowed = [_][]const u8{
        "SUBSCRIBE",    "UNSUBSCRIBE", "PSUBSCRIBE", "PUNSUBSCRIBE", "SSUBSCRIBE",
        "SUNSUBSCRIBE", "PING",        "QUIT",       "RESET",
    };
    for (allowed) |candidate| {
        if (std.mem.eql(u8, name, candidate)) return true;
    }
    return false;
}

/// SUBSCRIBE channel [channel ...]
fn subscribe(call: *Call) !void {
    try listen(call, .channel, "subscribe");
}

/// PSUBSCRIBE pattern [pattern ...]
fn psubscribe(call: *Call) !void {
    try listen(call, .pattern, "psubscribe");
}

/// SSUBSCRIBE shardchannel [shardchannel ...]
fn ssubscribe(call: *Call) !void {
    // EXEC has one reply for each command, and here there may be more
    if (call.client.is_in_exec) {
        return call.fail("ERR SSUBSCRIBE isn't allowed for a DENY BLOCKING client", .{});
    }
    try listen(call, .shard, "ssubscribe");
}

fn listen(call: *Call, kind: Kind, answer: []const u8) !void {
    const client = call.client;
    for (call.words[1..]) |name| {
        try client.pubsub.subscribe(client.id, kind, name, client.is_resp3);
        try writeAnswer(call, kind, answer, name);
    }
}

/// UNSUBSCRIBE [channel ...]
fn unsubscribe(call: *Call) !void {
    try stopListening(call, .channel, "unsubscribe");
}

/// PUNSUBSCRIBE [pattern ...]
fn punsubscribe(call: *Call) !void {
    try stopListening(call, .pattern, "punsubscribe");
}

/// SUNSUBSCRIBE [shardchannel ...]
fn sunsubscribe(call: *Call) !void {
    try stopListening(call, .shard, "sunsubscribe");
}

/// Without a name this ends all of a kind. There is one answer at least.
fn stopListening(call: *Call, kind: Kind, answer: []const u8) !void {
    const client = call.client;
    for (call.words[1..]) |name| {
        client.pubsub.unsubscribe(client.id, kind, name);
        try writeAnswer(call, kind, answer, name);
    }
    if (call.words.len > 1) return;
    const names = try call.arena.dupe([]const u8, client.pubsub.namesOf(client.id, kind));
    if (names.len == 0) return writeAnswer(call, kind, answer, null);
    for (names) |name| {
        // It goes with the last who listens to it
        const name_kept = try call.arena.dupe(u8, name);
        client.pubsub.unsubscribe(client.id, kind, name);
        try writeAnswer(call, kind, answer, name_kept);
    }
}

/// It says to how much the client listens now. A client may take 0 for the end of it all.
fn writeAnswer(call: *Call, kind: Kind, answer: []const u8, name: ?[]const u8) !void {
    const client = call.client;
    try call.reply.push(3);
    try call.reply.text(answer);
    if (name) |known| try call.reply.text(known) else try call.reply.nothing();
    try call.reply.integer(switch (kind) {
        .channel, .pattern => client.pubsub.namesOf(client.id, .channel).len +
            client.pubsub.namesOf(client.id, .pattern).len,
        .shard => client.pubsub.namesOf(client.id, .shard).len,
    });
}

/// PUBLISH channel message
fn publish(call: *Call) !void {
    const channel, const message = call.words[1..3].*;
    const listeners = call.client.pubsub;
    if (isInCluster(call)) try listeners.publishAbroad(channel, message);
    // Redis Cluster does not count those of other servers either
    try call.reply.integer(try listeners.publish(channel, message));
}

fn isInCluster(call: *const Call) bool {
    const repl = call.client.session.repl orelse return false;
    const group = repl.group orelse return false;
    return group.cluster != null;
}

/// SPUBLISH shardchannel message
fn spublish(call: *Call) !void {
    const channel, const message = call.words[1..3].*;
    try call.reply.integer(try call.client.pubsub.publishToShard(channel, message));
}

/// PING [message]
fn ping(call: *Call) !void {
    if (call.words.len > 2) {
        return call.fail("ERR wrong number of arguments for 'ping' command", .{});
    }
    const message = if (call.words.len == 2) call.words[1] else null;
    if (!call.client.is_resp3 and call.client.pubsub.isSubscriber(call.client.id)) {
        try call.reply.push(2);
        try call.reply.text("pong");
        return call.reply.text(message orelse "");
    }
    if (message) |text| try call.reply.text(text) else try call.reply.word("PONG");
}

const Subcommand = struct {
    /// The number of words with the first two. Null for any.
    words_max: ?usize = null,
    run: Command,
};

const subcommands = std.StaticStringMapWithEql(
    Subcommand,
    std.static_string_map.eqlAsciiIgnoreCase,
).initComptime(.{
    .{ "CHANNELS", Subcommand{ .run = channels } },
    .{ "NUMSUB", Subcommand{ .run = numsub } },
    .{ "NUMPAT", Subcommand{ .words_max = 2, .run = numpat } },
    .{ "SHARDCHANNELS", Subcommand{ .run = shardchannels } },
    .{ "SHARDNUMSUB", Subcommand{ .run = shardnumsub } },
    .{ "HELP", Subcommand{ .words_max = 2, .run = help } },
});

/// PUBSUB subcommand ...
fn pubsub(call: *Call) !void {
    const name = call.words[1];
    const subcommand = subcommands.get(name) orelse {
        return call.fail("ERR unknown subcommand '{s}'. Try PUBSUB HELP.", .{name});
    };
    if (call.words.len > subcommand.words_max orelse call.words.len) {
        const lower = try std.ascii.allocLowerString(call.arena, name);
        return call.fail("ERR wrong number of arguments for 'pubsub|{s}' command", .{lower});
    }
    try subcommand.run(call);
}

/// PUBSUB CHANNELS [pattern]
fn channels(call: *Call) !void {
    try writeNames(call, .channel);
}

/// PUBSUB SHARDCHANNELS [pattern]
fn shardchannels(call: *Call) !void {
    try writeNames(call, .shard);
}

fn writeNames(call: *Call, kind: Kind) !void {
    if (call.words.len > 3) return call.fail("ERR unknown subcommand or wrong number of " ++
        "arguments for '{s}'. Try PUBSUB HELP.", .{call.words[1]});
    const pattern = if (call.words.len == 3) call.words[2] else "*";
    var found: std.ArrayList([]const u8) = .empty;
    for (call.client.pubsub.allNames(kind)) |name| {
        if (glob.matchGlob(pattern, name)) try found.append(call.arena, name);
    }
    try call.reply.array(found.items.len);
    try call.reply.texts(found.items);
}

/// PUBSUB NUMSUB [channel ...]
fn numsub(call: *Call) !void {
    try writeCounts(call, .channel);
}

/// PUBSUB SHARDNUMSUB [shardchannel ...]
fn shardnumsub(call: *Call) !void {
    try writeCounts(call, .shard);
}

fn writeCounts(call: *Call, kind: Kind) !void {
    const names = call.words[2..];
    try call.reply.array(2 * names.len);
    for (names) |name| {
        try call.reply.text(name);
        try call.reply.integer(call.client.pubsub.listenersOf(kind, name));
    }
}

/// PUBSUB NUMPAT
fn numpat(call: *Call) !void {
    try call.reply.integer(call.client.pubsub.allNames(.pattern).len);
}

/// PUBSUB HELP
fn help(call: *Call) !void {
    const lines = [_][]const u8{
        "PUBSUB <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
        "CHANNELS [<pattern>]",
        "    Return the channels that somebody listens to, or those that match <pattern>.",
        "NUMPAT",
        "    Return how many patterns there are.",
        "NUMSUB [<channel> ...]",
        "    Return how many clients listen to each channel. Patterns do not count.",
        "SHARDCHANNELS [<pattern>]",
        "    Return the shard channels that somebody listens to, or those that match <pattern>.",
        "SHARDNUMSUB [<shardchannel> ...]",
        "    Return how many clients listen to each shard channel.",
        "HELP",
        "    Print this help.",
    };
    try call.reply.array(lines.len);
    for (lines) |line| try call.reply.word(line);
}
