//! How CLUSTER tells of a server and of the whole cluster, for `lone_cluster.zig` and
//! `group_cluster.zig`.

const std = @import("std");
const Call = @import("call.zig").Call;
const Id = @import("../cluster/table.zig").Id;

pub const Server = struct {
    id: Id,
    host: []const u8,
    port: u16,
    is_primary: bool,
};

/// One of the servers of a range in CLUSTER SLOTS.
pub fn writeInSlots(call: *Call, server: Server) !void {
    try call.reply.array(4);
    try call.reply.text(server.host);
    try call.reply.integer(server.port);
    try call.reply.text(&server.id);
    try call.reply.array(0);
}

/// One of the servers of a shard in CLUSTER SHARDS.
pub fn writeInShards(call: *Call, server: Server) !void {
    try call.reply.map(7);
    try call.reply.texts(&.{ "id", &server.id, "port" });
    try call.reply.integer(server.port);
    try call.reply.texts(&.{ "ip", server.host, "endpoint", server.host });
    try call.reply.texts(&.{ "role", if (server.is_primary) "master" else "replica" });
    try call.reply.text("replication-offset");
    try call.reply.integer(0);
    try call.reply.texts(&.{ "health", "online" });
}

pub const Facts = struct {
    is_enabled: bool,
    is_up: bool,
    slots_assigned: usize,
    servers_count: usize,
    /// Of those that have slots.
    groups_count: usize,
    epoch: u64,
    own_epoch: u64,
};

/// CLUSTER INFO
pub fn writeFacts(call: *Call, facts: Facts) !void {
    const text = try std.fmt.allocPrint(call.arena, "cluster_enabled:{d}\r\n" ++
        "cluster_state:{s}\r\ncluster_slots_assigned:{d}\r\ncluster_slots_ok:{d}\r\n" ++
        "cluster_slots_pfail:0\r\ncluster_slots_fail:0\r\ncluster_known_nodes:{d}\r\n" ++
        "cluster_size:{d}\r\ncluster_current_epoch:{d}\r\ncluster_my_epoch:{d}\r\n", .{
        @intFromBool(facts.is_enabled), if (facts.is_up) "ok" else "fail",
        facts.slots_assigned,           facts.slots_assigned,
        facts.servers_count,            facts.groups_count,
        facts.epoch,                    facts.own_epoch,
    });
    try call.reply.verbatim(text);
}
