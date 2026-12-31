//! FAILOVER: this server and one of its replicas change places, and no write is lost.
//!
//! From the command on, all that writes waits. Once a replica has everything, `replica_link.zig`
//! asks it to lead. If it agrees, this server is its replica from then on, and tells those that
//! have waited to write that it is one. If not, they go on, and nothing else has changed.

const std = @import("std");
const clock = @import("utils/clock.zig");
const replica_link = @import("replica_link.zig");
const Server = @import("server.zig").Server;

/// Take the next step, if there is one. Whoever calls this has the turn.
pub fn tend(server: *Server) void {
    const repl = &server.repl;
    const failover = if (repl.failover) |*failover| failover else return;
    switch (failover.stage) {
        .waiting => {},
        .handing_over => return,
        .failed => return giveUp(server),
    }
    const is_late = if (failover.end_ms) |end_ms| clock.awake_ms(server.io) >= end_ms else false;
    if (repl.findCaughtUp(failover.target)) |replica| {
        if (failover.target == null) {
            var buffer: [64]u8 = undefined;
            const host = server.allocator.dupe(u8, replica.host(&buffer)) catch return;
            failover.target = .{ .host = host, .port = replica.introduction.port };
        }
    } else if (!is_late) {
        return;
    } else if (!failover.is_forced) {
        std.log.warn("Failover: no replica has everything in time", .{});
        return giveUp(server);
    }
    // One with FORCE has a target
    const target = failover.target.?;
    replica_link.handOver(server, target.host, target.port) catch |err| {
        std.log.warn("Failover: no task for it: {t}", .{err});
        return giveUp(server);
    };
    failover.stage = .handing_over;
}

fn giveUp(server: *Server) void {
    // It has ended by itself
    server.repl.stopFollowing();
    end(server);
}

/// Let clients write again. Whoever calls this has the turn.
pub fn end(server: *Server) void {
    server.repl.endFailover();
    server.client_registry.noteFailover(false);
}
