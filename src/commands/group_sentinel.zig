//! SENTINEL on a server that is one of a group (see `group.zig`). Many clients know how to ask a
//! Sentinel for the server to write to, and to ask again when that one is gone. Every server of a
//! group answers that itself, so that nothing else has to run: such a client gets the addresses of
//! the servers as those of the Sentinels, and `raft-name` as the name to ask for.
//!
//! The group decides who leads. Whatever would tell a Sentinel to do so, or change what it looks
//! after, is refused.

const std = @import("std");
const group_rules = @import("group_rules.zig");
const synod_group = @import("synod").group;
const Call = @import("call.zig").Call;
const Group = @import("../group.zig").Group;

const Node = synod_group.Node;
const nodes_max = synod_group.nodes_max;

const Field = [2][]const u8;

const Subcommand = struct {
    run: *const fn (*Call, *Group) anyerror!void,
    /// Whether the name of the group comes after it.
    has_name: bool = true,
};

const subcommands: std.StaticStringMapWithEql(
    Subcommand,
    std.static_string_map.eqlAsciiIgnoreCase,
) = .initComptime(.{
    .{ "ckquorum", Subcommand{ .run = ckquorum } },
    .{ "get-master-addr-by-name", Subcommand{ .run = getMasterAddrByName } },
    .{ "master", Subcommand{ .run = master } },
    .{ "masters", Subcommand{ .run = masters, .has_name = false } },
    .{ "myid", Subcommand{ .run = myid, .has_name = false } },
    .{ "replicas", Subcommand{ .run = replicas } },
    .{ "sentinels", Subcommand{ .run = sentinels } },
    .{ "slaves", Subcommand{ .run = replicas } },
});

/// SENTINEL subcommand [name]
pub fn sentinel(call: *Call) !void {
    const group = call.client.session.repl.?.group.?;
    const found = subcommands.get(call.words[1]) orelse
        return call.fail("{s}", .{group_rules.not_in_group_message});
    if (call.words.len != @as(usize, if (found.has_name) 3 else 2)) {
        const name = try std.ascii.allocLowerString(call.arena, call.words[1]);
        return call.fail("ERR wrong number of arguments for 'sentinel|{s}' command", .{name});
    }
    if (found.has_name and !std.mem.eql(u8, call.words[2], group.options.name)) {
        if (found.run == &getMasterAddrByName) return call.reply.noArray();
        return call.fail("ERR No such master with that name", .{});
    }
    return found.run(call, group);
}

/// No address if this server knows of none that leads now. Then the client asks the next one, which
/// may know more: this one could be cut off from the others.
fn getMasterAddrByName(call: *Call, group: *Group) !void {
    const leader = group.leaderNow() orelse return call.reply.noArray();
    try call.reply.array(2);
    try call.reply.text(leader.host);
    try call.reply.text(try number(call, leader.port));
}

fn masters(call: *Call, group: *Group) !void {
    try call.reply.array(1);
    try master(call, group);
}

fn master(call: *Call, group: *Group) !void {
    const options = &group.options;
    const leader = group.leaderNow();
    // The address that is no more is still what the flags are about
    const node = leader orelse group.leaderBefore() orelse group.servers.own();
    var buffer: [nodes_max]*const Node = undefined;
    const voters_count = group.votersOf(&buffer).len;
    try writeFields(call, &(try ownFields(call, options.name, node, group) ++ [_]Field{
        .{ "flags", if (leader == null) "master,s_down,o_down" else "master" },
        .{ "role-reported", "master" },
        .{ "config-epoch", try number(call, group.state().term) },
        .{ "num-slaves", try number(call, voters_count -| 1) },
        .{ "num-other-sentinels", try number(call, voters_count -| 1) },
        .{ "quorum", try number(call, voters_count / 2 + 1) },
        .{ "failover-timeout", try number(call, options.timeout_ms) },
        .{ "parallel-syncs", "1" },
    }));
}

/// All that do not lead and have all of the data. Only the one that leads knows which of them are
/// there.
fn replicas(call: *Call, group: *Group) !void {
    const leader = group.leaderNow() orelse group.leaderBefore();
    var others_buffer: synod_group.OthersBuffer = undefined;
    const others = group.servers.others(&others_buffer);
    var buffer: [nodes_max]*const Node = undefined;
    const nodes = group.votersOf(&buffer);
    var count = nodes.len;
    for (nodes) |node| count -= @intFromBool(node == leader);
    try call.reply.array(count);
    for (nodes) |node| {
        if (node == leader) continue;
        const is_gone = for (others) |*other| {
            if (other.node == node) break !other.is_there;
        } else false;
        const name = try std.fmt.allocPrint(call.arena, "{s}:{d}", .{ node.host, node.port });
        try writeFields(call, &(try ownFields(call, name, node, group) ++ [_]Field{
            .{ "flags", if (is_gone) "slave,s_down,disconnected" else "slave" },
            .{ "role-reported", "slave" },
            .{ "master-link-status", if (is_gone or leader == null) "err" else "ok" },
            .{ "master-host", if (leader) |known| known.host else "?" },
            .{ "master-port", try number(call, if (leader) |known| known.port else 0) },
            .{ "slave-priority", "100" },
        }));
    }
}

/// The other servers, which can be asked just as well.
fn sentinels(call: *Call, group: *Group) !void {
    var buffer: [nodes_max]*const Node = undefined;
    const nodes = group.votersOf(&buffer);
    const own = group.servers.own();
    var count = nodes.len;
    for (nodes) |node| count -= @intFromBool(node == own);
    try call.reply.array(count);
    for (nodes) |node| {
        if (node == own) continue;
        const name = try runId(call, group, node);
        try writeFields(call, &(try ownFields(call, name, node, group) ++ [_]Field{
            .{ "flags", "sentinel" },
            .{ "voted-leader", "?" },
            .{ "voted-leader-epoch", "0" },
        }));
    }
}

/// Whether most of the servers are there.
fn ckquorum(call: *Call, group: *Group) !void {
    if (group.leaderNow() == null) return call.fail("NOQUORUM This server knows of none that " ++
        "leads. Most of the servers may be gone", .{});
    try call.reply.word("OK One of the servers leads, which has most of them behind it");
}

fn myid(call: *Call, group: *Group) !void {
    try call.reply.text(try runId(call, group, group.servers.own()));
}

/// What a Sentinel tells of everyone it knows.
fn ownFields(call: *Call, name: []const u8, node: *const Node, group: *Group) ![6]Field {
    return .{
        .{ "name", name },
        .{ "ip", node.host },
        .{ "port", try number(call, node.port) },
        .{ "runid", try runId(call, group, node) },
        .{ "link-pending-commands", "0" },
        .{ "down-after-milliseconds", try number(call, group.options.timeout_ms) },
    };
}

fn writeFields(call: *Call, fields: []const Field) !void {
    try call.reply.map(fields.len);
    for (fields) |*field| try call.reply.texts(field);
}

fn number(call: *Call, value: u64) ![]const u8 {
    return std.fmt.allocPrint(call.arena, "{d}", .{value});
}

/// 40 digits that every server of the group has for `node`, and no other server.
fn runId(call: *Call, group: *const Group, node: *const Node) ![]const u8 {
    const options = &group.options;
    var hash: std.crypto.hash.Sha1 = .init(.{});
    hash.update(options.name);
    hash.update(&std.mem.toBytes(std.mem.nativeToLittle(u32, node.id)));
    const digest = hash.finalResult();
    return std.fmt.allocPrint(call.arena, "{x}", .{&digest});
}
