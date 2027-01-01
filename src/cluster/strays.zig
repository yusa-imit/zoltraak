//! Keys that a group still has of slots that another group has by now. No client gets to them with
//! a command that names them, and the server that leads removes them bit by bit.
//!
//! A slot can come back, so a group takes no slots before it has removed all of these: an old value
//! would be there again otherwise.
//!
//! Allocation: the names of the keys that are removed at once.

const std = @import("std");
const clock = @import("../utils/clock.zig");
const Group = @import("../group.zig").Group;
const keySlot = @import("slot.zig").keySlot;
const Pair = @import("../storage/key_map.zig").Pair;
const SlotSet = @import("table.zig").SlotSet;

const Io = std.Io;

/// How long others wait at most while keys are looked for, in microseconds.
const slice_us = 500;

/// How many keys go at once.
const removed_max = 200;

/// How often to look whether there is something to do, if nobody says so.
const interval: Io.Timeout = .{ .duration = .{ .raw = .fromMilliseconds(200), .clock = .awake } };

/// Whether there are none. Whoever calls this has the turn.
pub fn areGone(group: *Group) bool {
    const term = group.strays_term orelse return false;
    return term == group.termNow();
}

/// The task of a group that removes them, as long as this server leads.
pub fn run(group: *Group) Io.Cancelable!void {
    while (true) {
        group.strays_wanted.waitTimeout(group.io, interval) catch |err| switch (err) {
            error.Timeout => {},
            error.Canceled => return error.Canceled,
        };
        group.strays_wanted.reset();
        var cursor: u64 = 0;
        while (try step(group, &cursor)) {}
    }
}

/// Returns whether to go on.
fn step(group: *Group, cursor: *u64) Io.Cancelable!bool {
    const server = group.server;
    try server.turn.take();
    defer server.turn.pass();
    if (!group.admits() or !group.host.leads() or areGone(group)) return false;
    const cluster = &group.cluster.?;
    // A group that is in no cluster yet has its keys for itself
    if (cluster.table.cluster == null) return false;
    // Something has been lost since the start, so that some keys may be where this has been
    if (cursor.* == 0) group.strays_seen = group.strays_count;
    const own = cluster.ownSlots();
    server.turn.startCommand(null);
    var arena_state: std.heap.ArenaAllocator = .init(group.gpa);
    defer arena_state.deinit();
    var finder: Finder = .{ .arena = arena_state.allocator(), .own = &own };
    const storage = &server.databases[0];
    const start_us = clock.awake_us(group.io);
    while (true) {
        cursor.* = storage.data.map.places.scan(cursor.*, &finder) catch {
            std.log.warn("no memory to remove the keys of other groups yet", .{});
            return false;
        };
        const is_enough = finder.found.items.len >= removed_max;
        if (cursor.* == 0 or is_enough or clock.awake_us(group.io) - start_us >= slice_us) break;
    }
    if (finder.found.items.len > 1) {
        for (finder.found.items[1..]) |key| storage.removeKey(key);
        server.aof.?.append(0, storage.nowMs(), finder.found.items);
        // It has logged the reason, and will undo this
        group.recordTurn() catch return false;
        server.deliver(null);
    }
    if (cursor.* != 0) return true;
    if (group.strays_seen == group.strays_count) group.strays_term = group.termNow();
    return group.strays_term == null;
}

const Finder = struct {
    arena: std.mem.Allocator,
    own: *const SlotSet,
    /// The command that removes them.
    found: std.ArrayList([]const u8) = .empty,

    pub fn visit(self: *Finder, pair: *const Pair, _: *const i64) !void {
        const key = pair.key();
        if (self.own.isSet(keySlot(key))) return;
        if (self.found.items.len == 0) try self.found.append(self.arena, "UNLINK");
        try self.found.append(self.arena, try self.arena.dupe(u8, key));
    }
};
