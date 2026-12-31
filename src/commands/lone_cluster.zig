//! CLUSTER on a server that is in no cluster. To clients of Redis Cluster it is all of one, as it
//! has every slot, so that they work with it too. Whatever would change that is refused.
//!
//! READONLY and READWRITE are here as well, though a server of a group minds them.

const std = @import("std");
const call_mod = @import("call.zig");
const group_cluster = @import("group_cluster.zig");
const replies = @import("cluster_replies.zig");
const slot_count = @import("../cluster/slot.zig").slot_count;

const Call = call_mod.Call;

pub const commands = [_]struct { []const u8, call_mod.Command }{
    .{ "ASKING", asking },
    .{ "CLUSTER", cluster },
    .{ "READONLY", readOnly },
    .{ "READWRITE", readWrite },
};

const subcommands: std.StaticStringMapWithEql(
    call_mod.Command,
    std.static_string_map.eqlAsciiIgnoreCase,
) = .initComptime(.{
    .{ "info", info },
    .{ "links", links },
    .{ "myid", myId },
    .{ "myshardid", myShardId },
    .{ "nodes", nodes },
    .{ "replicas", replicas },
    .{ "shards", shards },
    .{ "slots", slots },
});

/// CLUSTER subcommand [argument ...]
fn cluster(call: *Call) !void {
    // The number of words has been checked
    const run = subcommands.get(call.words[1]) orelse
        return call.fail("ERR This instance has cluster support disabled", .{});
    return run(call);
}

/// No slot is ever on its way here.
fn asking(call: *Call) !void {
    try call.reply.ok();
}

/// READONLY: the client takes data from a server that does not lead, though it may be older.
fn readOnly(call: *Call) !void {
    call.client.session.client_registry.setReadsOldData(call.client.session.client_id, true);
    try call.reply.ok();
}

fn readWrite(call: *Call) !void {
    call.client.session.client_registry.setReadsOldData(call.client.session.client_id, false);
    try call.reply.ok();
}

/// This server, at the address where the client has found it.
fn own(call: *Call) !replies.Server {
    const session = call.client.session;
    const address = try session.client_registry.ownAddressOf(call.arena, session.client_id);
    const host_end = std.mem.findScalarLast(u8, address, ':') orelse address.len;
    return .{
        .id = call.storage.server.run_id,
        .host = std.mem.trim(u8, address[0..host_end], "[]"),
        .port = @intCast(call.storage.config.count("port")),
        .is_primary = true,
    };
}

fn myId(call: *Call) !void {
    try call.reply.text(&call.storage.server.run_id);
}

fn myShardId(call: *Call) !void {
    try call.reply.text(&group_cluster.nodeId(&call.storage.server.run_id, 0));
}

fn nodes(call: *Call) !void {
    const server = try own(call);
    // A port that is too high leaves none for the bus, which nobody needs
    const bus_port = std.math.add(u16, server.port, 10_000) catch 0;
    const format = "{s} {s}:{d}@{d} myself,master - 0 0 1 connected 0-{d}\n";
    try call.reply.verbatim(try std.fmt.allocPrint(call.arena, format, .{
        server.id, server.host, server.port, bus_port, slot_count - 1,
    }));
}

/// CLUSTER REPLICAS id
fn replicas(call: *Call) !void {
    if (!std.mem.eql(u8, call.words[2], &call.storage.server.run_id)) {
        return call.fail("ERR Unknown node {s}", .{call.words[2]});
    }
    try call.reply.array(0);
}

fn slots(call: *Call) !void {
    try call.reply.array(1);
    try call.reply.array(3);
    try call.reply.integer(0);
    try call.reply.integer(slot_count - 1);
    try replies.writeInSlots(call, try own(call));
}

fn shards(call: *Call) !void {
    try call.reply.array(1);
    try call.reply.map(2);
    try call.reply.text("slots");
    try call.reply.array(2);
    try call.reply.integer(0);
    try call.reply.integer(slot_count - 1);
    try call.reply.text("nodes");
    try call.reply.array(1);
    try replies.writeInShards(call, try own(call));
}

fn links(call: *Call) !void {
    try call.reply.array(0);
}

fn info(call: *Call) !void {
    try replies.writeFacts(call, .{
        .is_enabled = false,
        .is_up = true,
        .slots_assigned = slot_count,
        .servers_count = 1,
        .groups_count = 1,
        .epoch = 1,
        .own_epoch = 1,
    });
}
