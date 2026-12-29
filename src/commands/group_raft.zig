//! RAFT: the servers of a group (see `group.zig`), one more or one less of them. Redis has nothing
//! like it.

const std = @import("std");
const group_mod = @import("../group.zig");
const Call = @import("call.zig").Call;
const Command = @import("call.zig").Command;
const synod_group = @import("synod").group;

const Group = group_mod.Group;
const Node = synod_group.Node;

pub const commands = [_]struct { []const u8, Command }{
    .{ "RAFT", raft },
};

fn raft(call: *Call) !void {
    const repl = call.client.session.repl;
    const group = (if (repl) |state| state.group else null) orelse
        return call.fail("ERR This server is not one of a group (raft-nodes)", .{});
    // The number of words has been checked, and there is no other subcommand
    const name = call.words[1];
    if (std.ascii.eqlIgnoreCase(name, "add")) return add(call, group);
    if (std.ascii.eqlIgnoreCase(name, "remove")) return remove(call, group);
    return nodes(call, group);
}

/// RAFT ADD id host:port[@port]
fn add(call: *Call, group: *Group) !void {
    var node = Node.parse_address(call.words[3]) catch return call.fail(
        "ERR The address of a server looks like this: 10.0.0.4:6379",
        .{},
    );
    node.id = try number(call);
    group.addNode(&node) catch |err| return failChange(call, group, err);
    try call.reply.ok();
}

/// RAFT REMOVE id
fn remove(call: *Call, group: *Group) !void {
    group.removeNode(try number(call)) catch |err| return failChange(call, group, err);
    try call.reply.ok();
}

fn number(call: *Call) !u32 {
    const value = try call.integer(2);
    return std.math.cast(u32, value) orelse 0;
}

fn failChange(call: *Call, group: *Group, err: Group.ChangeError) Call.Error {
    return switch (err) {
        error.OutOfMemory => error.OutOfMemory,
        error.InvalidNumber => call.fail("ERR The number of a server is at least 1", .{}),
        error.NotLeader => call.fail("MASTERDOWN This server leads the group no more", .{}),
        error.NotRecorded => call.fail("ERR The log of the group could not take that", .{}),
        error.TooManyNodes => call.fail(
            "ERR A group has at most {d} servers",
            .{synod_group.nodes_max},
        ),
        error.AddressTaken => call.fail("ERR Another server of the group is there", .{}),
        error.NumberUsed => call.fail("ERR No server gets a number again, as it could come back " ++
            "without its data. Take {d}", .{group.servers.nodes.id_last +| 1}),
        error.NodeLeaving => call.fail("ERR That server is about to leave the group", .{}),
        error.UnknownNode => call.fail("ERR The group has no server with that number", .{}),
        error.NoMajority => call.fail("ERR Most of the servers that would stay are not there, " ++
            "so the group would stand still", .{}),
    };
}

/// RAFT NODES
fn nodes(call: *Call, group: *Group) !void {
    const leader = group.leaderNow();
    try call.reply.array(group.servers.nodes.all().len);
    for (group.servers.nodes.all()) |*node| {
        try call.reply.map(6);
        try call.reply.texts(&.{ "id", try text(call, node.id) });
        try call.reply.texts(&.{ "ip", node.host });
        try call.reply.texts(&.{ "port", try text(call, node.port) });
        try call.reply.texts(&.{ "raft-port", try text(call, node.group_port) });
        try call.reply.texts(&.{ "role", if (node == leader) "master" else "slave" });
        try call.reply.texts(&.{ "state", @tagName(group.servers.membership_of(node)) });
    }
}

fn text(call: *Call, value: u32) ![]const u8 {
    return std.fmt.allocPrint(call.arena, "{d}", .{value});
}
