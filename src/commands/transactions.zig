//! MULTI, EXEC, DISCARD, WATCH and UNWATCH.
//!
//! Allocation: a `TxState` keeps the commands that wait for EXEC, and the names of the keys that a
//! client watches.

const std = @import("std");
const call_mod = @import("call.zig");
const clock = @import("../utils/clock.zig");
const timing = @import("timing.zig");
const write_commands = @import("write_commands.zig");
const Aof = @import("../storage/aof.zig").Aof;
const Call = call_mod.Call;
const CommandTurn = @import("../storage/command_turn.zig").CommandTurn;
const Info = @import("command_table.zig").Command;
const Session = @import("dispatch.zig").Session;
const Slots = @import("../cluster/cluster.zig").Slots;
const Storage = @import("../storage/memory.zig").Storage;

const Allocator = std.mem.Allocator;

pub const commands = [_]struct { []const u8, call_mod.Command }{
    .{ "DISCARD", discard },
    .{ "EXEC", exec },
    .{ "MULTI", multi },
    .{ "UNWATCH", unwatch },
    .{ "WATCH", watch },
};

/// A key that has to stay as it is until EXEC.
const WatchedKey = struct {
    storage: *Storage,
    key: []const u8,
    /// Whether there was such a key when the client asked to watch it
    existed: bool,
};

/// Memory that a connection keeps for the commands of the next transaction.
const kept_max = 16 * 1024;

/// What a connection knows of its transaction. It must not move while it watches keys. In a server,
/// whoever calls these functions has the turn.
pub const TxState = struct {
    gpa: Allocator,
    /// Whether the client has sent MULTI, so that its commands wait for EXEC.
    active: bool = false,
    /// These commands. They are in `kept`, and so is the list.
    queue: std.ArrayList([]const []const u8) = .empty,
    kept: std.heap.ArenaAllocator,
    /// How much room they need in a log.
    queued_len: u64 = 0,
    watched_keys: std.ArrayList(WatchedKey) = .empty,
    /// Where other clients find this to say that they have changed keys, if it watches any
    turn: ?*CommandTurn = null,
    node: std.DoublyLinkedList.Node = .{},
    /// Whether a watched key has changed, so that EXEC does nothing.
    dirty: bool = false,
    /// Whether a command of the block could not be queued, so that EXEC must run none of them.
    has_refused: bool = false,
    /// Whether the last command ran, and was neither refused nor queued.
    has_run: bool = false,
    /// Whether it was a script, and has answered with the error of one of its commands.
    has_counted_error: bool = false,
    /// Whether this is for the commands that EXEC runs, and not for those of a client.
    is_in_exec: bool = false,
    /// Whether CLIENT PAUSE WRITE holds back one of the commands in `queue`.
    may_write: bool = false,
    /// Whether one of them is a command that writes.
    has_write: bool = false,
    /// Whether one of them may take memory.
    may_need_memory: bool = false,
    /// Whether this is for the commands that a script runs. Then `is_in_exec` is set too.
    is_in_script: bool = false,
    /// In a cluster: where the keys are of the commands in `queue`, or that the script has used.
    slots: Slots = .none,

    pub fn init(gpa: Allocator) TxState {
        return .{ .gpa = gpa, .kept = .init(gpa) };
    }

    pub fn deinit(self: *TxState) void {
        self.unwatchAll();
        self.watched_keys.deinit(self.gpa);
        self.kept.deinit();
    }

    /// The transaction is over, or was given up.
    pub fn reset(self: *TxState) void {
        self.queue = .empty;
        _ = self.kept.reset(.{ .retain_with_limit = kept_max });
        self.queued_len = 0;
        self.unwatchAll();
        self.active = false;
        self.has_refused = false;
        self.may_write = false;
        self.has_write = false;
        self.may_need_memory = false;
        self.slots = .none;
    }

    /// Keep a command until EXEC.
    pub fn enqueue(self: *TxState, words: []const []const u8, info: *const Info) !void {
        const arena = self.kept.allocator();
        const kept = try arena.alloc([]const u8, words.len);
        for (kept, words) |*copy, word| copy.* = try arena.dupe(u8, word);
        try self.queue.append(arena, kept);
        self.queued_len += Aof.roomFor(words);
        self.may_write = self.may_write or write_commands.mayReplicate(words);
        self.may_need_memory = self.may_need_memory or info.hasFlag("denyoom");
        self.has_write = self.has_write or info.hasFlag("write");
    }

    /// Watch a key of the database `storage`
    pub fn watch(self: *TxState, storage: *Storage, key: []const u8) !void {
        if (self.isWatched(storage, key)) return;
        const owned = try self.gpa.dupe(u8, key);
        errdefer self.gpa.free(owned);
        try self.watched_keys.append(self.gpa, .{
            .storage = storage,
            .key = owned,
            .existed = storage.data.contains(key),
        });
        if (self.turn == null) if (storage.turn) |turn| {
            turn.watching.append(&self.node);
            self.turn = turn;
        };
    }

    pub fn unwatchAll(self: *TxState) void {
        for (self.watched_keys.items) |watched| self.gpa.free(watched.key);
        self.watched_keys.clearRetainingCapacity();
        self.dirty = false;
        if (self.turn) |turn| turn.watching.remove(&self.node);
        self.turn = null;
    }

    /// Check if a key is being watched
    pub fn isWatched(self: *const TxState, storage: *const Storage, key: []const u8) bool {
        for (self.watched_keys.items) |watched| {
            if (watched.storage == storage and std.mem.eql(u8, watched.key, key)) return true;
        }
        return false;
    }

    /// A command has changed the keys among `words`, in `storage` or, if that is null, in any
    /// database.
    pub fn keysChanged(self: *TxState, storage: ?*const Storage, words: []const []const u8) void {
        if (self.dirty) return;
        for (self.watched_keys.items) |watched| {
            if (storage) |changed| if (watched.storage != changed) continue;
            for (words) |word| {
                if (std.mem.eql(u8, watched.key, word)) self.dirty = true;
            }
        }
    }

    /// The databases have been emptied or exchanged.
    pub fn everythingChanged(self: *TxState) void {
        for (self.watched_keys.items) |watched| {
            if (watched.existed or watched.storage.data.contains(watched.key)) self.dirty = true;
        }
    }

    /// Whether the watched keys are not as they were, so that EXEC must do nothing. No command
    /// says so when a key expires.
    pub fn mustAbort(self: *const TxState) bool {
        if (self.dirty) return true;
        for (self.watched_keys.items) |watched| {
            if (watched.existed and !watched.storage.data.contains(watched.key)) return true;
        }
        return false;
    }
};

/// MULTI: the next commands wait until EXEC runs them together.
fn multi(call: *Call) !void {
    const tx = call.client.session.tx;
    if (tx.active) return call.fail("ERR MULTI calls can not be nested", .{});
    tx.active = true;
    noteCounts(call);
    try call.reply.ok();
}

/// DISCARD: none of them runs.
fn discard(call: *Call) !void {
    const tx = call.client.session.tx;
    if (!tx.active) return call.fail("ERR DISCARD without MULTI", .{});
    tx.reset();
    noteCounts(call);
    try call.reply.ok();
}

/// WATCH key [key ...]: the next EXEC does nothing if one of them has changed.
fn watch(call: *Call) !void {
    const tx = call.client.session.tx;
    if (tx.active) return call.fail("ERR WATCH inside MULTI is not allowed", .{});
    for (call.words[1..]) |key| try tx.watch(call.storage, key);
    noteCounts(call);
    try call.reply.ok();
}

/// UNWATCH. In a transaction it waits like any command, and EXEC still minds the keys.
fn unwatch(call: *Call) !void {
    call.client.session.tx.unwatchAll();
    noteCounts(call);
    try call.reply.ok();
}

/// For CLIENT LIST.
fn noteCounts(call: *const Call) void {
    const session = call.client.session;
    const tx = session.tx;
    session.client_registry.updateTxCounts(
        session.client_id,
        if (tx.active) @intCast(tx.queue.items.len) else -1,
        @intCast(tx.watched_keys.items.len),
    );
}

/// EXEC: the replies of all commands since MULTI, which no other command comes between.
fn exec(call: *Call) !void {
    const session = call.client.session;
    const tx = session.tx;
    if (!tx.active) return call.fail("ERR EXEC without MULTI", .{});
    defer {
        tx.reset();
        noteCounts(call);
    }
    if (tx.has_refused) {
        return call.fail("EXECABORT Transaction discarded because of previous errors.", .{});
    }
    if (tx.mustAbort()) return call.reply.noArray();

    if (call.storage.turn) |turn| turn.may_wait = false;
    var inner_tx: TxState = .init(call.arena);
    defer inner_tx.deinit();
    inner_tx.is_in_exec = true;
    const inner = session.within(&inner_tx);
    try call.reply.array(tx.queue.items.len);
    for (tx.queue.items) |words| try call.reply.raw(try runQueued(call, &inner, words));
}

fn runQueued(call: *Call, inner: *const Session, words: []const []const u8) ![]const u8 {
    // A SELECT among the commands counts for those after it
    const number = inner.client_registry.getSelectedDb(inner.client_id);
    const storage = &call.databases[number];
    const start_us = clock.awake_us(storage.io);
    const reply = inner.run(call.arena, storage, words) catch |err| failed: {
        std.log.warn("A command of a transaction failed: {t}", .{err});
        break :failed "-ERR Internal server error\r\n";
    };
    const elapsed_us = clock.awake_us(storage.io) - start_us;
    const source: timing.Source = .{
        .registry = inner.client_registry,
        .client_id = inner.client_id,
    };
    timing.note(storage, source, words, .init(inner.tx, reply, elapsed_us));
    return reply;
}

test "a transaction keeps its own copy of the commands until it is over" {
    var tx: TxState = .init(std.testing.allocator);
    defer tx.deinit();
    var key = "k1".*;
    const info = @import("command_table.zig").find("set").?;
    for (0..2) |_| {
        for (0..100) |number| {
            key[1] = '0' + @as(u8, @intCast(number % 10));
            try tx.enqueue(&.{ "SET", &key, "value" }, info);
        }
        try std.testing.expectEqual(100, tx.queue.items.len);
        try std.testing.expectEqualStrings("k7", tx.queue.items[17][1]);
        try std.testing.expect(tx.has_write and tx.may_need_memory and tx.queued_len > 1000);
        tx.reset();
        try std.testing.expectEqual(0, tx.queue.items.len);
        try std.testing.expect(!tx.has_write and tx.queued_len == 0);
    }
}
