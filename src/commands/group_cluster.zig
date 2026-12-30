//! CLUSTER on a server whose group is a part of a cluster (`docs/adr/0001`). To a client each group
//! looks like a primary with its replicas, as in Redis Cluster.
//!
//! What would change the cluster in ways that only fit servers without groups is refused.

const std = @import("std");
const slot_mod = @import("../cluster/slot.zig");
const table_mod = @import("../cluster/table.zig");
const synod_group = @import("synod").group;
const Call = @import("call.zig").Call;
const command_turn = @import("../storage/command_turn.zig");
const leaving = @import("cluster_leave.zig");
const moves = @import("cluster_moves.zig");
const links_mod = @import("../cluster/links.zig");
const Cluster = @import("../cluster/cluster.zig").Cluster;
const Group = @import("../group.zig").Group;

const Id = table_mod.Id;
const Io = std.Io;
const Node = synod_group.Node;
const Range = table_mod.Range;
const slot_count = slot_mod.slot_count;

const Subcommand = *const fn (*Call, *Group) anyerror!void;

const subcommands: std.StaticStringMapWithEql(
    Subcommand,
    std.static_string_map.eqlAsciiIgnoreCase,
) = .initComptime(.{
    .{ "addslots", addSlots },
    .{ "addslotsrange", addSlotsRange },
    .{ "cancelslotmigrations", moves.cancel },
    .{ "countkeysinslot", countKeysInSlot },
    .{ "facts", tradeFacts },
    .{ "forget", leaving.forget },
    .{ "getkeysinslot", getKeysInSlot },
    .{ "getslotmigrations", moves.list },
    .{ "import", moves.import },
    .{ "info", info },
    .{ "keyslot", keySlot },
    .{ "links", links },
    .{ "meet", meet },
    .{ "migrateslots", moves.migrate },
    .{ "myid", myId },
    .{ "myshardid", myShardId },
    .{ "nodes", nodes },
    .{ "publish", publish },
    .{ "replicas", replicas },
    .{ "reset", leaving.reset },
    .{ "shards", shards },
    .{ "slots", slots },
});

/// CLUSTER subcommand [argument ...]
pub fn cluster(call: *Call) !void {
    // The number of words has been checked
    const run = subcommands.get(call.words[1]) orelse return call.fail("ERR That is not " ++
        "possible in a cluster of groups. RAFT ADD and RAFT REMOVE change the servers of " ++
        "a group", .{});
    return run(call, call.client.session.repl.?.group.?);
}

/// ASKING: no server of such a cluster ever says ASK, so there is nothing to mind.
pub fn asking(call: *Call) !void {
    try call.reply.ok();
}

// ---- servers ------------------------------------------------------------------------------------

/// The servers of a group as clients see them, the one that leads first.
const Members = struct {
    group: *const table_mod.Group,
    buffer: [synod_group.nodes_max]*const Node = undefined,
    len: usize = 0,
    /// Whether the first one leads.
    has_leader: bool = false,

    fn init(own: *const Group, group: *const table_mod.Group) Members {
        var self: Members = .{ .group = group };
        const is_own = std.mem.eql(u8, &group.id, &own.cluster.?.own.?);
        // Of its own group a server knows more than it has told the cluster
        const all = if (is_own) own.servers.nodes.all() else if (group.nodes) |*known|
            known.all()
        else
            &.{};
        const leader = if (is_own) own.leaderNow() else group.leading();
        for (all) |*node| {
            if (node.state != .member) continue;
            self.buffer[self.len] = node;
            if (leader) |leading| if (leading.id == node.id) {
                std.mem.swap(*const Node, &self.buffer[0], &self.buffer[self.len]);
                self.has_leader = true;
            };
            self.len += 1;
        }
        return self;
    }

    fn items(self: *const Members) []const *const Node {
        return self.buffer[0..self.len];
    }

    fn idOf(self: *const Members, node: *const Node) Id {
        return nodeId(&self.group.id, node.id);
    }
};

/// It stays the same as long as the server is in its group.
pub fn nodeId(shard: *const Id, number: u32) Id {
    var hash: std.crypto.hash.Sha1 = .init(.{});
    hash.update(shard);
    hash.update(std.mem.asBytes(&std.mem.nativeToLittle(u32, number)));
    var digest: [std.crypto.hash.Sha1.digest_length]u8 = undefined;
    hash.final(&digest);
    return std.fmt.bytesToHex(digest, .lower);
}

pub fn ownId(call: *Call, group: *const Group) !*const Id {
    if (group.cluster.?.own) |*id| return id;
    return call.fail("CLUSTERDOWN The group of this server has had no leader yet", .{});
}

/// The group that has a server with this ID, or this ID itself.
pub fn findGroup(own: *const Group, id: []const u8) ?*const table_mod.Group {
    if (!table_mod.isId(id)) return null;
    for (own.cluster.?.table.groups.items) |*group| {
        if (std.mem.eql(u8, &group.id, id) and !group.isGone()) return group;
        const members: Members = .init(own, group);
        for (members.items()) |node| if (std.mem.eql(u8, &members.idOf(node), id)) return group;
    }
    return null;
}

fn myId(call: *Call, group: *Group) !void {
    try call.reply.text(&nodeId(try ownId(call, group), group.options.id));
}

fn myShardId(call: *Call, group: *Group) !void {
    try call.reply.text(try ownId(call, group));
}

/// CLUSTER NODES
fn nodes(call: *Call, group: *Group) !void {
    _ = try ownId(call, group);
    var text: Io.Writer.Allocating = .init(call.arena);
    for (group.cluster.?.table.groups.items, 0..) |*other, place| {
        const members: Members = .init(group, other);
        for (members.items(), 0..) |node, count| {
            try writeNode(&text.writer, group, &members, node, count);
            if (count == 0) {
                var ranges = group.cluster.?.table.rangesOf(@intCast(place));
                while (ranges.next()) |range| try text.writer.print(" {f}", .{range});
            }
            try text.writer.writeByte('\n');
        }
    }
    try call.reply.verbatim(text.written());
}

/// CLUSTER REPLICAS id
fn replicas(call: *Call, group: *Group) !void {
    _ = try ownId(call, group);
    for (group.cluster.?.table.groups.items) |*other| {
        const members: Members = .init(group, other);
        for (members.items(), 0..) |node, place| {
            if (!std.mem.eql(u8, &members.idOf(node), call.words[2])) continue;
            if (place != 0) return call.fail("ERR The specified node is not a master", .{});
            try call.reply.array(members.len - 1);
            for (members.items()[1..], 1..) |replica, count| {
                var line: Io.Writer.Allocating = .init(call.arena);
                try writeNode(&line.writer, group, &members, replica, count);
                try call.reply.text(line.written());
            }
            return;
        }
    }
    return call.fail("ERR Unknown node {s}", .{call.words[2]});
}

/// ID address flags primary ping pong epoch link
fn writeNode(
    writer: *Io.Writer,
    own: *const Group,
    members: *const Members,
    node: *const Node,
    place: usize,
) !void {
    const is_own_group = std.mem.eql(u8, &members.group.id, &own.cluster.?.own.?);
    const is_self = is_own_group and node.id == own.options.id;
    try writer.print("{s} {s}:{d}@{d} {s}{s} ", .{
        members.idOf(node),             node.host,
        node.port,                      node.group_port,
        if (is_self) "myself," else "", if (place == 0) "master" else "slave",
    });
    if (place == 0) try writer.writeByte('-') else try writer.writeAll(
        &members.idOf(members.buffer[0]),
    );
    try writer.print(" 0 0 {d} connected", .{members.group.term});
}

// ---- other groups -------------------------------------------------------------------------------

/// CLUSTER FACTS digest [facts [MEET]]: what another group says when it knows something new, or
/// asks whether this one does. See `links.zig`.
fn tradeFacts(call: *Call, group: *Group) !void {
    try call.atMost(5);
    const meets = call.words.len == 5;
    if (meets and !call.is(4, "MEET")) return call.failSyntax();
    _ = try ownId(call, group);
    try refuseUnlessLeading(call, group);
    // It may have left the cluster that this is about
    if (group.cluster.?.table.cluster == null and !meets) {
        return call.fail("ERR This group is in no cluster", .{});
    }
    const has_learned = call.words.len > 3 and try learn(call, group, call.words[3]);
    // What may still be undone is told when it is there for good, or with the reply to this
    if (!has_learned and !group.isClusterSettled()) return call.reply.text("");
    const facts = try links_mod.factsOf(call.arena, &group.cluster.?.table);
    const is_same = std.mem.eql(u8, call.words[2], &links_mod.digestOf(facts));
    try call.reply.text(if (is_same) "" else facts);
}

pub fn refuseUnlessLeading(call: *Call, group: *const Group) !void {
    if (group.server.repl.role == .primary) return;
    return call.fail("READONLY The server that leads the group has to do that", .{});
}

/// CLUSTER PUBLISH channel message [channel message ...]: what clients of another server say
fn publish(call: *Call, _: *Group) !void {
    const pairs = call.words[2..];
    if (pairs.len % 2 != 0) return call.failSyntax();
    var index: usize = 0;
    while (index < pairs.len) : (index += 2) {
        _ = try call.client.pubsub.publish(pairs[index], pairs[index + 1]);
    }
    try call.reply.ok();
}

/// Take what another group says. That can be how this one joins a cluster. Returns whether anything
/// is new.
pub fn learn(call: *Call, group: *Group, facts: []const u8) !bool {
    const table = &group.cluster.?.table;
    if (table.cluster == null) {
        if (!table_mod.namesCluster(facts)) return call.fail("ERR One of the groups has to " ++
            "begin a cluster before they meet: CLUSTER ADDSLOTSRANGE 0 {d}", .{slot_count - 1});
        try refuseKeys(call);
    }
    return group.learn(facts) catch |err| failToChange(call, err);
}

/// Put something new about the cluster into the log.
pub fn change(call: *Call, group: *Group, record: Cluster.Record) !void {
    group.changeCluster(record) catch |err| return failToChange(call, err);
}

fn failToChange(call: *Call, err: Group.ClusterError) (Call.Error || error{OutOfMemory}) {
    return switch (err) {
        error.OutOfMemory => error.OutOfMemory,
        error.OtherCluster => call.fail("ERR The groups are in different clusters", .{}),
        error.TooManyGroups => call.fail("ERR A cluster has at most {d} groups", .{
            table_mod.groups_max,
        }),
        error.InvalidFacts => call.fail("ERR These are no facts about a cluster", .{}),
        else => call.fail("ERR The log of the group could not take that", .{}),
    };
}

fn refuseKeys(call: *Call) !void {
    for (call.databases) |*storage| if (storage.data.count() > 0) {
        return call.fail("ERR A group that joins a cluster must not have any keys", .{});
    };
}

/// CLUSTER MEET host port: from now on the group of that server and this one are in one cluster.
/// One of them is in it already, and the other one has no keys.
fn meet(call: *Call, group: *Group) !void {
    try call.atMost(5); // Redis can take the port for its cluster bus too
    if (call.client.is_in_exec or call.client.is_in_script) return call.fail("ERR CLUSTER MEET " ++
        "has to wait for another server, so it is not possible here", .{});
    _ = try ownId(call, group);
    try refuseUnlessLeading(call, group);
    const table = &group.cluster.?.table;
    if (table.cluster == null) try refuseKeys(call);
    const facts = try links_mod.factsOf(call.arena, table);
    var trade: links_mod.Asking = undefined;
    try trade.start(group, .{
        .host = call.words[2],
        .port = std.fmt.parseInt(u16, call.words[3], 10) catch 0,
        .words = &.{ "CLUSTER", "FACTS", &links_mod.digestOf(facts), facts, "MEET" },
    });
    defer trade.end(group.io);
    try awaitAnswer(call, group, &trade);
    const answer = trade.outcome catch |err| return call.fail("ERR No answer from {s}:{s}: {t}", .{
        call.words[2], call.words[3], err,
    });
    switch (answer) {
        .refusal => |message| return call.fail("ERR {s}:{s} says: {s}", .{
            call.words[2], call.words[3], message,
        }),
        .facts => |known| {
            try refuseUnlessLeading(call, group); // Much can have happened meanwhile
            if (known.len > 0) _ = try learn(call, group, known);
        },
    }
    try call.reply.ok();
}

/// Others have the turn meanwhile.
pub fn awaitAnswer(call: *Call, group: *Group, trade: *links_mod.Asking) !void {
    const poll_ms = 5;
    const repl = &group.server.repl;
    var wait: command_turn.Wait = .initPolling(repl.turn, group.io, links_mod.answer_ms, poll_ms);
    defer wait.deinit();
    while (!trade.is_done.isSet()) {
        const wake = try wait.next();
        switch (wake) {
            .changed => {},
            .timed_out => return,
            .unblocked, .became_replica => return call.fail("{s}", .{wake.message()}),
        }
    }
}

// ---- slots --------------------------------------------------------------------------------------

/// CLUSTER SLOTS
fn slots(call: *Call, group: *Group) !void {
    _ = try ownId(call, group);
    const table = &group.cluster.?.table;
    var count: usize = 0;
    var pass: u2 = 0;
    while (pass < 2) : (pass += 1) {
        if (pass == 1) try call.reply.array(count);
        for (table.groups.items, 0..) |*other, place| {
            const members: Members = .init(group, other);
            if (members.len == 0) continue;
            var ranges = table.rangesOf(@intCast(place));
            while (ranges.next()) |range| {
                if (pass == 0) count += 1 else try writeRange(call, range, &members);
            }
        }
    }
}

fn writeRange(call: *Call, range: Range, members: *const Members) !void {
    try call.reply.array(2 + members.len);
    try call.reply.integer(range.first);
    try call.reply.integer(range.last);
    for (members.items()) |node| {
        try call.reply.array(4);
        try call.reply.text(node.host);
        try call.reply.integer(node.port);
        try call.reply.text(&members.idOf(node));
        try call.reply.array(0);
    }
}

/// CLUSTER SHARDS
fn shards(call: *Call, group: *Group) !void {
    _ = try ownId(call, group);
    const table = &group.cluster.?.table;
    var groups_count: usize = 0;
    for (table.groups.items) |*other| groups_count += @intFromBool(!other.isGone());
    try call.reply.array(groups_count);
    for (table.groups.items, 0..) |*other, place| {
        if (other.isGone()) continue;
        const members: Members = .init(group, other);
        try call.reply.map(2);
        try call.reply.text("slots");
        var count: usize = 0;
        var counted = table.rangesOf(@intCast(place));
        while (counted.next()) |_| count += 1;
        try call.reply.array(2 * count);
        var ranges = table.rangesOf(@intCast(place));
        while (ranges.next()) |range| {
            try call.reply.integer(range.first);
            try call.reply.integer(range.last);
        }
        try call.reply.text("nodes");
        try call.reply.array(members.len);
        for (members.items(), 0..) |node, number| {
            try call.reply.map(7);
            try call.reply.texts(&.{ "id", &members.idOf(node), "port" });
            try call.reply.integer(node.port);
            try call.reply.texts(&.{ "ip", node.host, "endpoint", node.host });
            try call.reply.texts(&.{ "role", if (number == 0) "master" else "replica" });
            try call.reply.text("replication-offset");
            try call.reply.integer(0);
            try call.reply.texts(&.{ "health", "online" });
        }
    }
}

fn keySlot(call: *Call, _: *Group) !void {
    try call.reply.integer(slot_mod.keySlot(call.words[2]));
}

fn slotAt(call: *Call, index: usize) !u16 {
    const slot = std.fmt.parseInt(u16, call.words[index], 10) catch slot_count;
    if (slot >= slot_count) return call.fail("ERR Invalid slot", .{});
    return slot;
}

/// CLUSTER COUNTKEYSINSLOT slot
fn countKeysInSlot(call: *Call, _: *Group) !void {
    const slot = try slotAt(call, 2);
    var count: usize = 0;
    var keys = call.storage.data.iterator();
    while (keys.next()) |entry| count += @intFromBool(slot_mod.keySlot(entry.key_ptr.*) == slot);
    try call.reply.integer(count);
}

/// CLUSTER GETKEYSINSLOT slot count
fn getKeysInSlot(call: *Call, _: *Group) !void {
    const slot = try slotAt(call, 2);
    const count_max = try call.count(3, "Invalid number of keys");
    var found: std.ArrayList([]const u8) = .empty;
    var keys = call.storage.data.iterator();
    while (keys.next()) |entry| {
        if (found.items.len == count_max) break;
        const key = entry.key_ptr.*;
        if (slot_mod.keySlot(key) == slot) try found.append(call.arena, key);
    }
    try call.reply.array(found.items.len);
    try call.reply.texts(found.items);
}

/// The groups have none of their own yet.
fn links(call: *Call, _: *Group) !void {
    try call.reply.array(0);
}

fn addSlots(call: *Call, group: *Group) !void {
    var given: std.StaticBitSet(slot_count) = .empty;
    for (2..call.words.len) |index| given.set(try slotAt(call, index));
    return begin(call, group, given.count());
}

/// CLUSTER ADDSLOTSRANGE start end [start end ...]
fn addSlotsRange(call: *Call, group: *Group) !void {
    if (call.words.len % 2 != 0) return call.fail("ERR wrong number of arguments for " ++
        "'cluster|addslotsrange' command", .{});
    return begin(call, group, (try slotsAt(call, 2, call.words.len)).count());
}

/// The words from `first_index` on are the first and the last slot of each range.
pub fn slotsAt(call: *Call, first_index: usize, end: usize) !table_mod.SlotSet {
    var given: table_mod.SlotSet = .empty;
    var index = first_index;
    while (index < end) : (index += 2) {
        const first = try slotAt(call, index);
        const last = try slotAt(call, index + 1);
        if (first > last) return call.fail("ERR start slot number {d} is greater than end slot " ++
            "number {d}", .{ first, last });
        (Range{ .first = first, .last = last }).addTo(&given);
    }
    return given;
}

/// Make a cluster of this group, which has all slots at first.
fn begin(call: *Call, group: *Group, count: usize) !void {
    const own = try ownId(call, group);
    try refuseUnlessLeading(call, group);
    if (group.cluster.?.table.cluster != null) return call.fail("ERR The slots have been given " ++
        "to groups already. They can only be moved", .{});
    if (count != slot_count) return call.fail("ERR A cluster begins with one group that has all " ++
        "slots: CLUSTER ADDSLOTSRANGE 0 {d}", .{slot_count - 1});
    for (call.databases[1..]) |*storage| if (storage.data.count() > 0) {
        return call.fail("ERR A cluster has only database 0, and there are keys in others", .{});
    };
    const facts = try std.fmt.allocPrint(call.arena, "cluster {s}\nslots {s} 1 0-{d}\n", .{
        Cluster.randomId(group.io), own, slot_count - 1,
    });
    try change(call, group, .{ .facts = facts });
    try call.reply.ok();
}

/// CLUSTER INFO
fn info(call: *Call, group: *Group) !void {
    const own = &group.cluster.?;
    const table = &own.table;
    var assigned: usize = 0;
    for (0..slot_count) |slot| assigned += @intFromBool(table.owners[slot].epoch > 0);
    var size: usize = 0;
    var known: usize = 0;
    var epoch: u64 = 0;
    if (own.own != null) for (table.groups.items, 0..) |*other, place| {
        known += Members.init(group, other).len;
        epoch = @max(epoch, other.term);
        var ranges = table.rangesOf(@intCast(place));
        size += @intFromBool(ranges.next() != null);
    };
    const is_up = assigned == slot_count and group.leaderNow() != null;
    const text = try std.fmt.allocPrint(call.arena, "cluster_enabled:1\r\ncluster_state:{s}\r\n" ++
        "cluster_slots_assigned:{d}\r\ncluster_slots_ok:{d}\r\ncluster_slots_pfail:0\r\n" ++
        "cluster_slots_fail:0\r\ncluster_known_nodes:{d}\r\ncluster_size:{d}\r\n" ++
        "cluster_current_epoch:{d}\r\ncluster_my_epoch:{d}\r\n", .{
        if (is_up) "ok" else "fail", assigned, assigned,           known,
        size,                        epoch,    group.state().term,
    });
    try call.reply.verbatim(text);
}
