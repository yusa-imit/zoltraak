//! How a group leaves its cluster, and how the others learn that one is gone for good.
//!
//! A group that has no slots any more leaves with CLUSTER RESET. It gets another ID then, so that
//! nothing can be meant for it that was meant for the group that it was. CLUSTER FORGET is for
//! groups whose servers are gone. If such a group is there after all, it says so as soon as it
//! hears that others think it gone, and is in the cluster again.

const std = @import("std");
const Call = @import("call.zig").Call;
const Cluster = @import("../cluster/cluster.zig").Cluster;
const Group = @import("../group.zig").Group;
const group_cluster = @import("group_cluster.zig");
const links = @import("../cluster/links.zig");
const strays = @import("../cluster/strays.zig");
const synod = @import("synod");
const table_mod = @import("../cluster/table.zig");

const Io = std.Io;
const Id = table_mod.Id;
const Node = synod.group.Node;

/// CLUSTER RESET [HARD|SOFT]: there is only one way to do it here.
pub fn reset(call: *Call, group: *Group) !void {
    try call.atMost(3);
    if (call.words.len == 3 and !call.is(2, "HARD") and !call.is(2, "SOFT")) {
        return call.failSyntax();
    }
    try refuseToWait(call, "RESET");
    const own = (try group_cluster.ownId(call, group)).*;
    try group_cluster.refuseUnlessLeading(call, group);
    const cluster = &group.cluster.?;
    const id = cluster.table.cluster orelse return call.reply.ok();
    if (cluster.ownSlots().count() > 0) return call.fail("ERR This group has slots, which other " ++
        "groups have to get first: CLUSTER MIGRATESLOTS", .{});
    const is_giving = if (group.migration) |migration| migration.is_busy else false;
    if (cluster.import != null or is_giving) return call.fail("TRYAGAIN Slots are on their way " ++
        "to this group, or from it", .{});
    if (!strays.areGone(group)) {
        group.strays_wanted.set(group.io);
        return call.fail("TRYAGAIN This group still removes keys of slots that it had", .{});
    }
    // Everything that the others have to hear, before it is forgotten here
    var facts: Io.Writer.Allocating = .init(call.arena);
    try facts.writer.print("cluster {s}\n", .{id});
    const known = cluster.table.groups.items[cluster.table.find(&own).?];
    try table_mod.Table.writeGone(&facts.writer, &known);
    var others: std.ArrayList([]const Node) = .empty;
    for (cluster.table.groups.items) |*other| {
        if (std.mem.eql(u8, &other.id, &own)) continue;
        try others.append(call.arena, try links.nodesOf(call.arena, other));
    }
    const next = Cluster.randomId(group.io);
    try group_cluster.change(call, group, .{ .reset = &next });
    if (!try tellOne(call, group, others.items, facts.written())) return call.fail("ERR This " ++
        "group has left the cluster, but no other group answers. Tell one of them: CLUSTER " ++
        "FORGET {s}", .{own});
    try call.reply.ok();
}

/// Who hears of it tells all others.
fn tellOne(
    call: *Call,
    group: *Group,
    others: []const []const Node,
    facts: []const u8,
) !bool {
    const words = [_][]const u8{ "CLUSTER", "FACTS", &links.digestOf(facts), facts };
    for (others) |nodes| for (nodes) |*node| {
        if (try ask(call, group, node, &words) != null) return true;
    };
    return false;
}

/// CLUSTER FORGET id
pub fn forget(call: *Call, group: *Group) !void {
    try refuseToWait(call, "FORGET");
    _ = try group_cluster.ownId(call, group);
    try group_cluster.refuseUnlessLeading(call, group);
    const found = try findOther(call, group);
    const id = found.id;
    const words = [_][]const u8{ "CLUSTER", "MYSHARDID" };
    for (try links.nodesOf(call.arena, found)) |*node| {
        const answer = try ask(call, group, node, &words) orelse continue;
        // Another group can have got the address
        if (std.mem.eql(u8, answer, &id)) return call.fail("ERR That group is there. CLUSTER " ++
            "RESET makes it leave, if one says that to the server that leads it", .{});
    }
    // Much can have happened meanwhile
    try group_cluster.refuseUnlessLeading(call, group);
    var fact: Io.Writer.Allocating = .init(call.arena);
    try table_mod.Table.writeGone(&fact.writer, try findOther(call, group));
    try group_cluster.change(call, group, .{ .facts = fact.written() });
    try call.reply.ok();
}

/// The group that the command names, if it can go.
fn findOther(call: *Call, group: *Group) !*const table_mod.Group {
    const cluster = &group.cluster.?;
    const other = group_cluster.findGroup(group, call.words[2]) orelse
        return call.fail("ERR Unknown node {s}", .{call.words[2]});
    if (std.mem.eql(u8, &other.id, &cluster.own.?)) {
        return call.fail("ERR I tried hard but I can't forget myself...", .{});
    }
    if (cluster.table.slotsOf(&other.id).count() > 0) {
        return call.fail("ERR That group has slots, whose keys would be lost", .{});
    }
    if (group.migration) |migration| {
        if (migration.is_busy and std.mem.eql(u8, &migration.target, &other.id)) {
            return call.fail("ERR Slots are on their way to that group", .{});
        }
    }
    return other;
}

fn refuseToWait(call: *Call, name: []const u8) !void {
    if (call.client.is_in_exec or call.client.is_in_script) return call.fail("ERR CLUSTER {s} " ++
        "has to wait for other servers, so it is not possible here", .{name});
}

/// What another server says, or null if that is nothing or an error. Others have the turn
/// meanwhile.
fn ask(call: *Call, group: *Group, node: *const Node, words: []const []const u8) !?[]const u8 {
    var asking: links.Asking = undefined;
    try asking.start(group, .{ .host = node.host, .port = node.port, .words = words });
    defer asking.end(group.io);
    try group_cluster.awaitAnswer(call, group, &asking);
    const answer = asking.outcome catch return null;
    if (answer != .facts) return null;
    return try call.arena.dupe(u8, answer.facts);
}
