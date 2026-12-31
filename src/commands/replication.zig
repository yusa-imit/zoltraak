//! REPLICAOF, ROLE, WAIT, WAITAOF and what a replica says to its primary: REPLCONF and PSYNC.
//!
//! `storage/replication.zig` has the state that they are about, and `replica_link.zig` the link of
//! a replica. On a server of a group, `group_replies.zig` knows about the others.

const std = @import("std");
const call_mod = @import("call.zig");
const command_turn = @import("../storage/command_turn.zig");
const group_replies = @import("group_replies.zig");
const repl_mod = @import("../storage/replication.zig");

const Call = call_mod.Call;
const Reply = @import("../protocol/reply.zig").Reply;
const ReplicationState = repl_mod.ReplicationState;

pub const commands = [_]struct { []const u8, call_mod.Command }{
    .{ "FAILOVER", failover },
    .{ "PSYNC", psync },
    .{ "REPLCONF", replconf },
    .{ "REPLICAOF", replicaof },
    .{ "ROLE", role },
    .{ "SLAVEOF", replicaof },
    .{ "WAIT", wait },
    .{ "WAITAOF", waitaof },
};

/// How often WAIT looks at the offsets of the replicas.
const poll_interval_ms = 10;

fn stateOf(call: *Call) Call.Error!*ReplicationState {
    return call.client.session.repl orelse call.fail("ERR replication not initialized", .{});
}

/// REPLICAOF host port, or REPLICAOF NO ONE for a server that has no primary any more.
///
/// The server links to the primary after this command and goes on trying (see `replica_link.zig`),
/// so the reply does not say whether there is one.
fn replicaof(call: *Call) !void {
    const repl = try stateOf(call);
    if (call.is(1, "NO") and call.is(2, "ONE")) {
        leavePrimary(repl);
        return call.reply.ok();
    }
    const host = call.words[1];
    const port = std.fmt.parseInt(u16, call.words[2], 10) catch
        return call.fail("ERR Invalid master port", .{});
    if (repl.role == .replica and repl.primary_port == port) {
        const is_known = std.ascii.eqlIgnoreCase(repl.primary_host orelse "", host);
        if (is_known) return call.reply.word("OK Already connected to specified master");
    }
    const host_kept = try repl.allocator.dupe(u8, host);
    if (repl.role == .primary) if (repl.turn) |turn| turn.becomeReplica();
    // What the replicas of this server get from it would end here without a word
    repl.dropReplicas();
    repl.dropBacklog();
    repl.stopFollowing();
    if (repl.primary_host) |old| repl.allocator.free(old);
    repl.primary_host = host_kept;
    repl.primary_port = port;
    repl.role = .replica;
    try call.reply.ok();
}

fn leavePrimary(repl: *ReplicationState) void {
    repl.stopFollowing();
    if (repl.primary_host) |host| repl.allocator.free(host);
    repl.primary_host = null;
    repl.primary_port = 0;
    if (repl.role == .primary) return;
    repl.role = .primary;
    // What clients write from now on is not what the old primary has under its ID
    repl.regenerateReplid();
    repl.repl_offset = @max(0, repl.repl_offset);
}

/// REPLCONF option value [option value ...]
///
/// A replica says this before PSYNC. The server has noted its port already, and needs nothing else.
/// What it says after that never gets here.
fn replconf(call: *Call) !void {
    const Option = enum {
        @"listening-port",
        @"ip-address",
        capa,
        ack,
        getack,
        @"rdb-only",
        @"rdb-filter-only",
    };
    if (call.words.len % 2 == 0) return call.failSyntax();
    var index: usize = 1;
    while (index < call.words.len) : (index += 2) {
        const option = for (std.enums.values(Option)) |option| {
            if (call.is(index, @tagName(option))) break option;
        } else return call.fail("ERR Unrecognized REPLCONF option: {s}", .{call.words[index]});
        switch (option) {
            .@"listening-port" => _ = try call.integer(index + 1),
            .@"rdb-only" => {
                const value = try call.integer(index + 1);
                if (value != 0 and value != 1) return call.fail("ERR value is out of range, " ++
                    "value must between 0 and 1", .{});
            },
            .@"ip-address", .capa, .@"rdb-filter-only" => {},
            // Only a replica or a primary would say more to that
            .ack, .getack => return call.beSilent(),
        }
    }
    try call.reply.ok();
}

/// PSYNC replid offset
///
/// A replica that has all but the last bytes of the stream gets those, and any other one all data.
/// `offset` is the first byte that it has not got, or -1. The server reads all data once the
/// command is done, so that others can go on: see `FirstData`.
fn psync(call: *Call) !void {
    const next_offset = try call.integer(2);
    const repl = try stateOf(call);
    const index = call.client.session.replica_index orelse
        return call.fail("ERR PSYNC not supported in this context", .{});
    // What its primary writes would never get there
    if (repl.role != .primary) {
        return call.fail("NOMASTERLINK Can't SYNC, a replica passes nothing on", .{});
    }
    if (!call.is(1, "?") and next_offset > 0) {
        const position: ReplicationState.Position = .{
            .replid = call.words[1],
            .next_offset = next_offset,
        };
        if (try repl.goOn(call.arena, index, position)) |missed| return call.reply.raw(missed);
    }
    const backlog_size = call.storage.config.count("repl-backlog-size");
    repl.beginSync(index, call.databases, backlog_size) catch |err| {
        std.log.warn("Replication: no snapshot for a replica: {t}", .{err});
        return error.ReplicationError;
    };
    // It gets no reply but the data
    call.beSilent();
}

/// ROLE
fn role(call: *Call) !void {
    const repl = try stateOf(call);
    const reply = &call.reply;
    if (repl.group) |group| return group_replies.role(reply, repl, group);
    if (repl.role == .replica) {
        const link = switch (repl.link) {
            .down => "connect",
            .connecting => "connecting",
            .syncing => "sync",
            .up => "connected",
        };
        const offset = if (repl.link == .up) repl.repl_offset else -1;
        return writeReplica(reply, repl, link, offset);
    }
    try reply.array(3);
    try reply.text("master");
    try reply.integer(repl.repl_offset);
    try reply.array(repl.replicas.items.len);
    for (repl.replicas.items) |*replica| {
        var buffer: [64]u8 = undefined;
        try writeServer(reply, replica.ip(&buffer), replica.port, replica.repl_offset);
    }
}

pub fn writeReplica(
    reply: *Reply,
    repl: *const ReplicationState,
    link: []const u8,
    offset: anytype,
) !void {
    try reply.array(5);
    try reply.texts(&.{ "slave", repl.primary_host orelse "" });
    try reply.integer(repl.primary_port);
    try reply.text(link);
    try reply.integer(offset);
}

/// A replica, as ROLE lists it: all three are texts.
pub fn writeServer(reply: *Reply, host: []const u8, port: u16, offset: anytype) !void {
    try reply.array(3);
    try reply.text(host);
    var buffer: [24]u8 = undefined;
    try reply.text(std.fmt.bufPrint(&buffer, "{d}", .{port}) catch
        unreachable); // proof: 5 characters
    try reply.text(std.fmt.bufPrint(&buffer, "{d}", .{offset}) catch
        unreachable); // proof: a number of 64 bits has 20 characters at most
}

/// WAIT numreplicas timeout
///
/// Waits until so many replicas have all that this client has written, for so many milliseconds or
/// without an end if that is 0. Other clients run their commands meanwhile.
fn wait(call: *Call) !void {
    const count_needed = try call.integer(1);
    const timeout_ms = try timeoutOf(call, 2);
    const repl = try stateOf(call);
    if (repl.role != .primary) return failOnReplica(call);
    if (repl.group != null) {
        const count = try group_replies.wait(call, repl, count_needed, timeout_ms);
        return call.reply.integer(count);
    }
    const session = call.client.session;
    try call.reply.integer(try waitForReplicas(call, repl, .{
        .offset = session.client_registry.getClientReplOffset(session.client_id),
        .kept = .in_memory,
        .count = count_needed,
    }, timeout_ms));
}

/// So many replicas shall have the stream up to `offset`.
const Wanted = struct { offset: i64, kept: ReplicationState.Kept, count: i64 };

/// Ask the replicas and look now and then until as many as wanted have it, or the time is over.
/// Returns how many have it.
fn waitForReplicas(call: *Call, repl: *ReplicationState, wanted: Wanted, timeout_ms: u64) !u32 {
    var waiting: command_turn.Wait = .initPolling(repl.turn, repl.io, timeout_ms, poll_interval_ms);
    defer waiting.deinit();
    var has_asked = false;
    while (true) {
        const count = repl.countKeeping(wanted.offset, wanted.kept);
        if (count >= wanted.count) return count;
        if (!has_asked) repl.askReplicas(wanted.kept);
        has_asked = true;
        if (!try call.waitAgain(&waiting)) return repl.countKeeping(wanted.offset, wanted.kept);
    }
}

fn timeoutOf(call: *Call, index: usize) Call.Error!u64 {
    const timeout_ms = std.fmt.parseInt(i64, call.words[index], 10) catch
        return call.fail("ERR timeout is not an integer or out of range", .{});
    return std.math.cast(u64, timeout_ms) orelse call.fail("ERR timeout is negative", .{});
}

fn failOnReplica(call: *Call) Call.Error {
    const name = try std.ascii.allocUpperString(call.arena, call.words[0]);
    return call.fail("ERR {s} cannot be used with replica instances. " ++
        "Writes to a replica are not possible.", .{name});
}

/// WAITAOF numlocal numreplicas timeout
///
/// Waits until all that this client has written is on the disk of this server, if `numlocal` is 1,
/// and of `numreplicas` replicas. Replies with how many servers have it there: this one, and
/// replicas.
fn waitaof(call: *Call) !void {
    const range = "value is out of range, ";
    const local_count = try call.count(1, range ++ "value must between 0 and 1");
    if (local_count > 1) return call.fail("ERR " ++ range ++ "value must between 0 and 1", .{});
    const count_needed = try call.count(2, range ++ "must be positive");
    const timeout_ms = try timeoutOf(call, 3);
    const repl = try stateOf(call);
    if (repl.role != .primary) return failOnReplica(call);
    if (repl.group != null) {
        // What the client has written before is on the disks of most servers, or it would not have
        // got its replies. Each server has it on its disk before it says that it has it
        const count = try group_replies.wait(call, repl, @intCast(count_needed), timeout_ms);
        return writeCounts(&call.reply, true, count);
    }
    const session = call.client.session;
    if (local_count == 1) {
        const log = session.aof orelse return call.fail("ERR WAITAOF cannot be used when " ++
            "numlocal is set but appendonly is disabled.", .{});
        // If this fails, the reply only goes out once a new snapshot is on the disk
        log.syncTo(log.end()) catch log.invalidate();
    }
    // What others write while this waits is not what it waits for
    const end = if (session.aof) |log| log.end() else null;
    const count = try waitForReplicas(call, repl, .{
        .offset = session.client_registry.getClientReplOffset(session.client_id),
        .kept = .on_disk,
        .count = @intCast(count_needed),
    }, timeout_ms);
    const is_local = local_count == 1 or (end != null and session.aof.?.isSynced(end.?));
    try writeCounts(&call.reply, is_local, count);
}

fn writeCounts(reply: *Reply, is_local: bool, replicas_count: u32) !void {
    try reply.array(2);
    try reply.yes(is_local);
    try reply.integer(replicas_count);
}

/// FAILOVER. There is only a group for that, which finds its next primary by itself.
fn failover(call: *Call) !void {
    return call.fail("ERR FAILOVER is not possible. Wait for the replica with WAIT, and use " ++
        "REPLICAOF.", .{});
}
