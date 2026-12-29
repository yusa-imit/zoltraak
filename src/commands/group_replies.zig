//! What ROLE, WAIT, WAITAOF and INFO say on a server that is one of a group (see `group.zig`). The
//! one that leads is a master for them, and the others are its replicas, so that programs that look
//! after Redis servers understand it. Offsets are places in the log of the group.

const std = @import("std");
const command_turn = @import("../storage/command_turn.zig");
const synod_group = @import("synod").group;
const Group = @import("../group.zig").Group;
const ListWriter = @import("../utils/list_writer.zig").ListWriter;
const ReplicationState = @import("../storage/replication.zig").ReplicationState;

const Allocator = std.mem.Allocator;

/// How often to look whether other servers have caught up.
const poll_interval_ms = 5;

pub fn role(gpa: Allocator, repl: *const ReplicationState, group: *Group) ![]const u8 {
    var buffer: std.ArrayList(u8) = .empty;
    errdefer buffer.deinit(gpa);
    const w = ListWriter.init(&buffer, gpa);
    const state = group.state();
    if (repl.role == .replica) {
        const host = repl.primary_host orelse "";
        const link = if (repl.link == .up) "connected" else "connect";
        try w.print("*5\r\n$5\r\nslave\r\n${d}\r\n{s}\r\n:{d}\r\n${d}\r\n{s}\r\n:{d}\r\n", .{
            host.len, host, repl.primary_port, link.len, link, state.applied_index,
        });
        return buffer.toOwnedSlice(gpa);
    }
    var others_buffer: synod_group.OthersBuffer = undefined;
    const others = group.servers.others(&others_buffer);
    const there_count = countThere(others);
    try w.print("*3\r\n$6\r\nmaster\r\n:{d}\r\n*{d}\r\n", .{ state.last_index, there_count });
    for (others) |*other| {
        if (!other.is_there) continue;
        const node = other.node;
        try w.print("*3\r\n${d}\r\n{s}\r\n", .{ node.host.len, node.host });
        try w.print("${d}\r\n{d}\r\n", .{ std.fmt.count("{d}", .{node.port}), node.port });
        const index_len = std.fmt.count("{d}", .{other.matched_index});
        try w.print("${d}\r\n{d}\r\n", .{ index_len, other.matched_index });
    }
    return buffer.toOwnedSlice(gpa);
}

fn countThere(others: []const synod_group.Other) usize {
    var count: usize = 0;
    for (others) |*other| count += @intFromBool(other.is_there);
    return count;
}

/// WAIT numreplicas timeout. What the client has written before is on the disks of most servers
/// already, as it has got a reply to it. So this only waits if it wants more than these.
pub fn wait(gpa: Allocator, repl: *ReplicationState, needed: u32, timeout_ms: u64) ![]const u8 {
    const group = repl.group.?;
    const index = group.state().commit_index;
    var waiting = command_turn.Wait.initPolling(repl.turn, repl.io, timeout_ms, poll_interval_ms);
    defer waiting.deinit();
    while (true) {
        var others_buffer: synod_group.OthersBuffer = undefined;
        var count: u32 = 0;
        for (group.servers.others(&others_buffer)) |*other| {
            count += @intFromBool(other.matched_index >= index);
        }
        const wake = if (count >= needed) .timed_out else try waiting.next();
        switch (wake) {
            .changed => {},
            .timed_out => return std.fmt.allocPrint(gpa, ":{d}\r\n", .{count}),
            .unblocked, .became_replica => {
                return std.fmt.allocPrint(gpa, "-{s}\r\n", .{wake.message()});
            },
        }
    }
}

/// The lines of INFO about the others.
pub fn writeInfo(w: ListWriter, repl: *const ReplicationState, group: *Group) !void {
    const state = group.state();
    if (repl.role == .primary) {
        var others_buffer: synod_group.OthersBuffer = undefined;
        const others = group.servers.others(&others_buffer);
        try w.print("connected_slaves:{d}\r\n", .{countThere(others)});
        var number: u32 = 0;
        for (others) |*other| {
            if (!other.is_there) continue;
            const node = other.node;
            try w.print("slave{d}:ip={s},port={d},state=online,offset={d},lag={d}\r\n", .{
                number,                           node.host, node.port, other.matched_index,
                @divFloor(other.silent_ms, 1000),
            });
            number += 1;
        }
    } else {
        const is_up = repl.link == .up;
        try w.print("master_host:{s}\r\n", .{repl.primary_host orelse "unknown"});
        try w.print("master_port:{d}\r\n", .{repl.primary_port});
        try w.print("master_link_status:{s}\r\n", .{if (is_up) "up" else "down"});
        try w.print("master_last_io_seconds_ago:{d}\r\n", .{@as(i32, if (is_up) 0 else -1)});
        try w.writeAll("master_sync_in_progress:0\r\n");
        try w.print("slave_repl_offset:{d}\r\n", .{state.applied_index});
    }
    try w.print("master_repl_offset:{d}\r\n", .{state.last_index});
    try w.print("raft_id:{d}\r\n", .{group.options.id});
    const nodes = group.servers.nodes.all();
    try w.print("raft_nodes:{d}\r\n", .{nodes.len});
    for (nodes, 0..) |*node, number| {
        try w.print("raft_node{d}:id={d},ip={s},port={d},state={t}\r\n", .{
            number, node.id, node.host, node.port, group.servers.membership_of(node),
        });
    }
    try w.print("raft_term:{d}\r\n", .{state.term});
    try w.print("raft_commit_index:{d}\r\n", .{state.commit_index});
    try w.print("raft_applied_index:{d}\r\n", .{state.applied_index});
    try w.print("raft_snapshot_index:{d}\r\n", .{state.snapshot_index});
}
