//! Keeps a server below `maxmemory`. Before a command runs, keys go that are of least use. If none
//! may go, or if there is still too much, commands that may need memory are refused.
//!
//! Allocation: a little, for what replicas and the append-only file have to know, and only until
//! the function ends.

const std = @import("std");
const clock = @import("../utils/clock.zig");
const command_table = @import("command_table.zig");
const eviction = @import("../storage/eviction.zig");
const write_commands = @import("write_commands.zig");
const Aof = @import("../storage/aof.zig").Aof;
const ReplicationState = @import("../storage/replication.zig").ReplicationState;
const Storage = @import("../storage/memory.zig").Storage;
const TxState = @import("transactions.zig").TxState;

pub const message = "OOM command not allowed when used memory > 'maxmemory'.";

pub const State = enum {
    /// There is room.
    below,
    /// There is too much, and keys go, but it takes longer than a command should wait. The next
    /// one goes on with it.
    shrinking,
    /// There is too much, and no key may go.
    full,
};

/// After so many keys, look how long it takes.
const keys_between_looks = 16;

/// Let keys go until there is room. Whoever calls this may change the data.
pub fn makeRoom(databases: []Storage, aof: ?*Aof, repl: ?*ReplicationState) State {
    const server = databases[0].server;
    const limits = &server.config.limits;
    const is_replica = if (repl) |r| r.role == .replica else false;
    // All servers of a group have the same keys, so only the one that leads decides
    const is_in_group = if (aof) |log| log.isInGroup() else false;
    if (is_replica and (limits.is_for_primary_only or is_in_group)) return .below;
    if (!hasTooMuch(databases, repl)) return .below;
    if (limits.policy == .noeviction) return .full;

    const io = databases[0].io;
    const start_us = clock.awake_us(io);
    defer server.latency_monitor.note(
        .@"eviction-cycle",
        clock.unix_s(io),
        @intCast(@max(0, clock.awake_us(io) - start_us)),
        server.config.time_limits.latency_ms,
    );
    // The command may give the turn away before it has changed anything itself
    defer if (is_in_group and aof.?.dirty) aof.?.commit(databases) catch
        std.log.warn("The group has not learned of keys that have gone", .{});
    var keys_count: u32 = 0;
    while (true) {
        // Another thread frees what has gone already. No more has to go until it is done
        if (server.lazyfree_task.getPendingCount() > 0) return .shrinking;
        const now_ms = databases[0].nowMs();
        const next = eviction.choose(databases, limits, now_ms, server.random()) orelse
            return .full;
        // Without memory for this the others keep a key that has gone here, for which there is no
        // help, as it is the memory that is missing
        write_commands.passOn(next.storage, aof, repl, &.{ "DEL", next.key }) catch
            std.log.warn("No memory to tell replicas and the log of a key that has gone", .{});
        next.storage.evictKey(next.key);
        if (!hasTooMuch(databases, repl)) return .below;
        keys_count += 1;
        if (keys_count % keys_between_looks != 0) continue;
        if (clock.awake_us(io) - start_us >= limits.timeMaxUs()) return .shrinking;
    }
}

fn hasTooMuch(databases: []Storage, repl: ?*ReplicationState) bool {
    const server = databases[0].server;
    const bytes_max = server.config.limits.bytes_max;
    if (bytes_max == 0 or server.memory.used() <= bytes_max) return false;
    // To tell replicas of keys that go takes memory too. If that counted, more would have to go
    const waiting = if (repl) |r| r.waitingBytes() else 0;
    return server.memory.used() -| waiting > bytes_max;
}

/// Whether a command must not run, or not be queued, while there is no room.
pub fn mustRefuse(words: []const []const u8, tx: *const TxState) bool {
    const info = command_table.findCalled(words) orelse return false;
    if (std.mem.eql(u8, info.name, "exec")) return tx.may_need_memory;
    if (tx.active) {
        // To queue a command takes memory
        for ([_][]const u8{ "discard", "quit", "reset" }) |name| {
            if (std.mem.eql(u8, info.name, name)) return false;
        }
        return true;
    }
    return info.hasFlag("denyoom");
}
