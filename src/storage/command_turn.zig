//! Whose turn it is to run a command.
//!
//! Every client has a task of its own, but commands run one at a time: whoever runs one has the
//! turn, and may use the databases and everything else that the clients share.
//!
//! A command that waits for data, such as BLPOP, gives the turn away meanwhile. The command that
//! brings the data passes the turn directly to the one that has waited longest for it, so no other
//! client can take the data in between, and clients are served in the order in which they came.
//!
//! Whoever wants the turn while another has it stands in line, but not at once: most turns take
//! less time than to sleep and be woken. A turn that ends may go to anyone who is awake, which is
//! faster than to wake the first in line each time. But now and then it has to go to that one, so a
//! client with many commands on the way cannot keep the turn to itself.
//!
//! A client that has sent many commands at once may keep the turn from one to the next for a short
//! time. To give it away and get it back takes longer than most commands.
//!
//! A script that runs for too long lends its turn now and then. Whoever has borrowed it may answer
//! its client, and can ask the script to end, but may not touch the data. The others keep waiting.
//!
//! WATCH needs the same news about keys, so the watching transactions are listed here too.
//!
//! Allocation: none. A wait and a transaction live with the task that they belong to.

const std = @import("std");
const numbers = @import("../utils/numbers.zig");
const assert = std.debug.assert;
const clock = @import("../utils/clock.zig");
const stream_io = @import("../network/stream_io.zig");
const transactions = @import("../commands/transactions.zig");

const Io = std.Io;
const DoublyLinkedList = std.DoublyLinkedList;
const keySlot = @import("../cluster/slot.zig").keySlot;
const SlotSet = @import("../cluster/table.zig").SlotSet;
const Storage = @import("memory.zig").Storage;
const TxState = transactions.TxState;
const Use = @import("eviction.zig").Use;

/// How often a command that waits looks whether its client is still connected.
const client_check_ms: u32 = 1000;

/// Time between two tries of a command that waits outside of a server, where nobody tells it.
const poll_interval_ms: u32 = 10;

/// For how long at most the turn may go past those who stand in line.
const line_wait_max_us: i64 = 500;

/// For how long to look whether the turn ends before standing in line.
const spin_max_us: i64 = 5;

/// For how long at most a client may keep the turn for its next command.
const keep_max_us: i64 = 500;

/// Longest timeout of a blocking command: about 30 years. Redis takes more, no client waits for it.
const timeout_max_ms: f64 = 1e12;

pub const CommandTurn = struct {
    io: Io,
    /// Held for `is_taken` and all that has to do with the line, never while waiting.
    mutex: Io.Mutex = .init,
    /// Whether anyone has the turn. It changes with `mutex` held, and only `spin` reads it without.
    is_taken: bool = false,
    /// Who else wants it, the longest first.
    line: DoublyLinkedList = .{},
    /// Since when the turn has gone past the first in line.
    passed_since_us: ?i64 = null,
    /// Whether a script lends the turn. It is held for that until the script ends.
    is_lent: bool = false,
    /// Who waits for the end of such a script, the longest first.
    line_after_script: DoublyLinkedList = .{},
    /// What time it is for the command that runs.
    clock: clock.CommandClock = .{},
    /// Whether the command that runs may give the turn away to wait. Not if it is part of a
    /// transaction or a script, nor if it has run before, on the primary or before a restart.
    may_wait: bool = false,
    /// When the command that runs would have begun if it had never given the turn away.
    started_us: i64 = 0,
    /// Since when a client has kept the turn. Null if this is its first command in it.
    kept_since_us: ?i64 = null,
    /// Whether a key that has expired stays where it is, for the primary to deal with it. That is
    /// so while a client of a replica runs a command.
    keeps_expired: bool = false,
    /// Whether what the command does with a key is no use of it: when the key was used last, and
    /// how often, stays as it was.
    leaves_no_touch: bool = false,
    /// Tells the command that runs from others, also from others of the same script. Never zero.
    command_number: Use.CommandNumber = 1,
    /// Whether there was too much memory when the command started, and no key could go.
    has_no_room: bool = false,
    /// Whether the log of a group has got something from the command that runs.
    has_recorded: bool = false,
    /// Whether commands that have waited have to do so for a little longer, even if their data has
    /// come, because the log of a group can take nothing more now.
    holds_waits: bool = false,
    /// The client of the command that runs. Null if there is none.
    client: ?Client = null,
    /// The commands that wait, the longest first.
    waits: DoublyLinkedList = .{},
    /// How many of `waits` have to run again.
    ready_count: u32 = 0,
    /// The transactions that watch a key.
    watching: DoublyLinkedList = .{},

    pub const Client = struct { id: u64, stream: Io.net.Stream };

    /// Somebody who stands in line.
    const Place = struct {
        node: DoublyLinkedList.Node = .{},
        /// Set when the turn has been given to this place, or may be free.
        event: Io.Event = .unset,
        has_turn: bool = false,
        /// Whether a borrowed turn is enough.
        may_borrow: bool = false,
    };

    pub fn take(self: *CommandTurn) Io.Cancelable!void {
        var place: Place = .{};
        return self.takeFor(&place);
    }

    /// Take the turn, even if a script only lends it. `isLent` says whether that is so.
    pub fn takeOrBorrow(self: *CommandTurn) Io.Cancelable!void {
        var place: Place = .{ .may_borrow = true };
        return self.takeFor(&place);
    }

    fn takeFor(self: *CommandTurn, place: *Place) Io.Cancelable!void {
        self.spin();
        if (self.takeOrStandInLine(place)) return;
        while (true) {
            place.event.wait(self.io) catch |err| {
                self.leaveLine(place);
                return err;
            };
            if (self.takeInLine(place)) return;
        }
    }

    /// Wait for the end of a short turn.
    fn spin(self: *const CommandTurn) void {
        if (!@atomicLoad(bool, &self.is_taken, .monotonic)) return;
        const end_us = clock.awake_us(self.io) + spin_max_us;
        while (clock.awake_us(self.io) < end_us) {
            for (0..10) |_| std.atomic.spinLoopHint();
            if (!@atomicLoad(bool, &self.is_taken, .monotonic)) return;
        }
    }

    fn setTaken(self: *CommandTurn, is_taken: bool) void {
        @atomicStore(bool, &self.is_taken, is_taken, .monotonic);
    }

    /// For what has to be done also when the task is canceled.
    pub fn takeUncancelable(self: *CommandTurn) void {
        var place: Place = .{};
        if (!self.takeOrStandInLine(&place)) self.awaitTurn(&place);
    }

    fn awaitTurn(self: *CommandTurn, place: *Place) void {
        while (true) {
            place.event.waitUncancelable(self.io);
            if (self.takeInLine(place)) return;
        }
    }

    fn takeOrStandInLine(self: *CommandTurn, place: *Place) bool {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const has_to_wait = self.is_lent and !place.may_borrow;
        if (self.is_taken or has_to_wait) {
            const line = if (has_to_wait) &self.line_after_script else &self.line;
            line.append(&place.node);
            return false;
        }
        self.setTaken(true);
        return true;
    }

    /// Take the turn if it has been given to `place` or if it is free. If not, `place` keeps its
    /// place.
    fn takeInLine(self: *CommandTurn, place: *Place) bool {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (place.has_turn) return true;
        place.event.reset();
        if (self.is_taken or (self.is_lent and !place.may_borrow)) return false;
        self.line.remove(&place.node);
        self.passed_since_us = null;
        self.setTaken(true);
        return true;
    }

    fn leaveLine(self: *CommandTurn, place: *Place) void {
        {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            if (!place.has_turn) {
                const has_to_wait = self.is_lent and !place.may_borrow;
                const line = if (has_to_wait) &self.line_after_script else &self.line;
                line.remove(&place.node);
                // It may have been woken to take a turn that is free
                if (!self.is_taken) self.wakeFirst();
                return;
            }
        }
        self.pass();
    }

    fn wakeFirst(self: *CommandTurn) void {
        const node = self.line.first orelse return;
        const place: *Place = @fieldParentPtr("node", node);
        place.event.set(self.io);
    }

    /// End a command but not the turn, so that the next one of the same client can run at once.
    /// Returns false if others have to get the turn first: then the command goes on until `pass`.
    pub fn keep(self: *CommandTurn, now_us: i64) bool {
        assert(self.is_taken);
        if (self.is_lent or self.hasReadyWait()) return false;
        const since_us = self.kept_since_us orelse self.started_us;
        if (now_us - since_us >= keep_max_us) return false;
        self.endCommand();
        self.kept_since_us = since_us;
        return true;
    }

    fn endCommand(self: *CommandTurn) void {
        assert(!self.is_lent);
        self.clock.go();
        self.may_wait = false;
        self.keeps_expired = false;
        self.leaves_no_touch = false;
        self.has_no_room = false;
        self.client = null;
        self.kept_since_us = null;
    }

    /// End the turn. It goes to the longest wait whose data has come, or else to the line.
    pub fn pass(self: *CommandTurn) void {
        assert(self.is_taken);
        if (!self.is_lent) {
            self.endCommand();
            if (self.passToWait()) return;
        }

        self.mutex.lockUncancelable(self.io);
        const sleeping = self.passToLine();
        self.mutex.unlock(self.io);
        self.wake(sleeping);
    }

    /// Whoever calls this holds `mutex`, and then has to `wake` the one that this returns.
    fn passToLine(self: *CommandTurn) ?*const Io.Event {
        const node = self.line.first orelse {
            self.setTaken(false);
            return null;
        };
        const now_us = clock.awake_us(self.io);
        const since_us = self.passed_since_us orelse now_us;
        self.passed_since_us = since_us;
        // Whoever stands in line cannot go on before it has `mutex`, so `place` stays valid
        const place: *Place = @fieldParentPtr("node", node);
        if (now_us - since_us >= line_wait_max_us) {
            self.line.remove(node);
            self.passed_since_us = null;
            place.has_turn = true;
        } else {
            self.setTaken(false);
        }
        const was = @atomicRmw(Io.Event, &place.event, .Xchg, .is_set, .release);
        return if (was == .waiting) &place.event else null;
    }

    /// The second half of `Io.Event.set`, without `mutex`: this takes longer than most commands,
    /// and others need `mutex` meanwhile. The place may be gone by now, as another turn can have
    /// ended since. That does no harm: only the address counts, and whoever waits at the same one
    /// now has to expect to be woken for nothing.
    fn wake(self: *CommandTurn, sleeping: ?*const Io.Event) void {
        if (sleeping) |event| self.io.futexWake(Io.Event, event, 1);
    }

    pub fn isLent(self: *const CommandTurn) bool {
        return self.is_lent;
    }

    /// The script that has the turn lends it from now on. Whoever needs the data waits for its end.
    pub fn startLending(self: *CommandTurn) void {
        assert(self.is_taken and !self.is_lent);
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.is_lent = true;
        var node = self.line.first;
        while (node) |current| {
            node = current.next;
            const place: *Place = @fieldParentPtr("node", current);
            if (place.may_borrow) continue;
            self.line.remove(current);
            self.line_after_script.append(current);
        }
    }

    /// Let those who stand in line have the turn, and take it back.
    pub fn lend(self: *CommandTurn) void {
        assert(self.is_taken and self.is_lent);
        const started_us = self.started_us;
        defer self.started_us = started_us;
        var place: Place = .{ .may_borrow = true };
        const sleeping = sleeping: {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            if (self.line.first == null) return;
            self.line.append(&place.node);
            break :sleeping self.passToLine();
        };
        self.wake(sleeping);
        self.awaitTurn(&place);
    }

    /// The script that has the turn ends, and it goes on as if it had never lent it.
    pub fn stopLending(self: *CommandTurn) void {
        if (!self.is_lent) return;
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.is_lent = false;
        self.line_after_script.concatByMoving(&self.line);
        self.line = self.line_after_script;
        self.line_after_script = .{};
    }

    /// Whether there may be a wait whose data has come.
    fn hasReadyWait(self: *const CommandTurn) bool {
        return self.ready_count > 0 and !self.holds_waits;
    }

    /// Give the turn to the longest wait whose data has come. Returns whether there is one.
    fn passToWait(self: *CommandTurn) bool {
        var node = if (self.hasReadyWait()) self.waits.first else null;
        while (node) |current| : (node = current.next) {
            const wait: *Wait = @fieldParentPtr("node", current);
            if (!wait.ready) continue;
            // It may just have given up waiting. Then it takes the turn like anyone else.
            const found = wait.state.cmpxchgStrong(.waiting, .has_turn, .acq_rel, .acquire);
            if (found != null) continue;
            wait.event.set(self.io);
            return true;
        }
        return false;
    }

    /// A key of `database` has another value, or is gone. A wait that does not find what it needs
    /// goes on waiting.
    pub fn keyChanged(self: *CommandTurn, database: *const Storage, key: []const u8) void {
        self.wakeWaits(database, key);
        var node = self.watching.first;
        while (node) |current| : (node = current.next) {
            const transaction: *TxState = @fieldParentPtr("node", current);
            transaction.keyChanged(database, key);
        }
    }

    /// Let the commands that wait for a key look at it again.
    pub fn wakeWaits(self: *CommandTurn, database: *const Storage, key: []const u8) void {
        var node = self.waits.first;
        while (node) |current| : (node = current.next) {
            const wait: *Wait = @fieldParentPtr("node", current);
            if (wait.database == database and wait.waitsFor(key)) wait.makeReady();
        }
    }

    /// Any key of `database` may be another one now, or gone.
    pub fn everythingChanged(self: *CommandTurn, database: *const Storage) void {
        var node = self.waits.first;
        while (node) |current| : (node = current.next) {
            const wait: *Wait = @fieldParentPtr("node", current);
            if (wait.database == database) wait.makeReady();
        }
        node = self.watching.first;
        while (node) |current| : (node = current.next) {
            const transaction: *TxState = @fieldParentPtr("node", current);
            transaction.everythingChanged(database);
        }
    }

    /// Whether anyone wants to know about changed keys.
    pub fn hasObservers(self: *const CommandTurn) bool {
        return self.waits.first != null or self.watching.first != null;
    }

    /// Number of keys that transactions watch.
    pub fn countWatchedKeys(self: *const CommandTurn, gpa: std.mem.Allocator) !usize {
        var databases: std.AutoHashMapUnmanaged(*const Storage, std.StringHashMapUnmanaged(void)) =
            .empty;
        defer databases.deinit(gpa);
        defer {
            var sets = databases.valueIterator();
            while (sets.next()) |keys| keys.deinit(gpa);
        }
        var count: usize = 0;
        var node = self.watching.first;
        while (node) |current| : (node = current.next) {
            const transaction: *const TxState = @fieldParentPtr("node", current);
            for (transaction.watched_keys.items) |watched| {
                const keys = try databases.getOrPutValue(gpa, watched.storage, .empty);
                const entry = try keys.value_ptr.getOrPut(gpa, watched.key);
                if (!entry.found_existing) count += 1;
            }
        }
        return count;
    }

    /// End the wait of a client (CLIENT UNBLOCK), with an error or as if its time was over. Returns
    /// whether it was waiting.
    pub fn unblock(self: *CommandTurn, client_id: u64, has_error: bool) bool {
        const wait = self.findWait(client_id) orelse return false;
        wait.end(if (has_error) .unblocked else .timed_out);
        return true;
    }

    /// End all waits. They could take data that belongs to the primary now, which this server would
    /// have to get back from it.
    pub fn becomeReplica(self: *CommandTurn) void {
        var node = self.waits.first;
        while (node) |current| : (node = current.next) {
            const wait: *Wait = @fieldParentPtr("node", current);
            wait.end(.became_replica);
        }
    }

    /// Have commands that wait for keys in these slots begin again, as another group of the cluster
    /// has them now.
    pub fn endWaitsIn(self: *CommandTurn, slots: *const SlotSet) void {
        var node = self.waits.first;
        while (node) |current| : (node = current.next) {
            const wait: *Wait = @fieldParentPtr("node", current);
            for (wait.keys) |key| {
                if (!slots.isSet(keySlot(key))) continue;
                wait.has_moved = true;
                wait.makeReady();
                break;
            }
        }
    }

    /// Have the wait of a client look now whether that is still connected.
    pub fn checkClient(self: *CommandTurn, client_id: u64) void {
        if (self.findWait(client_id)) |wait| wait.makeReady();
    }

    pub fn isWaiting(self: *const CommandTurn, client_id: u64) bool {
        return self.findWait(client_id) != null;
    }

    fn findWait(self: *const CommandTurn, client_id: u64) ?*Wait {
        var node = self.waits.first;
        while (node) |current| : (node = current.next) {
            const wait: *Wait = @fieldParentPtr("node", current);
            if (wait.client) |client| if (client.id == client_id) return wait;
        }
        return null;
    }

    /// A command of `client` starts, or has waited and goes on. Without a client it is one that has
    /// run before, on the primary or before a restart: then it has waited already.
    pub fn startCommand(self: *CommandTurn, client: ?Client) void {
        self.clock.stop(self.io);
        self.may_wait = client != null;
        self.has_recorded = false;
        self.client = client;
    }
};

pub const Wake = enum {
    /// One of the keys has changed: try again.
    changed,
    /// Answer that there was nothing.
    timed_out,
    /// CLIENT UNBLOCK with ERROR has ended the wait. Answer with `message`.
    unblocked,
    /// REPLICAOF has ended the wait. Answer with `message`.
    became_replica,

    pub fn message(self: Wake) []const u8 {
        return switch (self) {
            .changed, .timed_out => unreachable,
            .unblocked => "UNBLOCKED client unblocked via CLIENT UNBLOCK",
            .became_replica => "UNBLOCKED force unblock from blocking operation, " ++
                "instance state changed (master -> replica?)",
        };
    }
};

/// The wait of one command for its keys. It must not move once `next` has been called.
pub const Wait = struct {
    turn: ?*CommandTurn,
    io: Io,
    /// Null if no key ends the wait.
    database: ?*const Storage,
    keys: []const []const u8,
    /// Milliseconds of the awake clock. Null to wait for as long as it takes.
    deadline_ms: ?i64,
    /// For what no command announces: how long to wait before the next try.
    poll_ms: ?u32 = null,
    client: ?CommandTurn.Client = null,
    node: DoublyLinkedList.Node = .{},
    /// Whether this is among the `waits` of the turn: from the first call of `next` on.
    listed: bool = false,
    /// Whether the command has to run again. Changed only by whoever has the turn.
    ready: bool = false,
    ended: ?Wake = null,
    /// See `endWaitsIn`.
    has_moved: bool = false,
    state: std.atomic.Value(State) = .init(.running),
    event: Io.Event = .unset,

    const State = enum(u8) { running, waiting, has_turn };

    /// Wait for one of `keys` to change. `timeout_ms` counts from now. Zero stands for no timeout.
    pub fn init(storage: *const Storage, keys: []const []const u8, timeout_ms: u64) Wait {
        return .{
            .turn = storage.turn,
            .io = storage.io,
            .database = storage,
            .keys = keys,
            .deadline_ms = deadlineMs(storage.io, timeout_ms),
        };
    }

    /// Wait for something other than a key, and look for it every `poll_ms`.
    pub fn initPolling(turn: ?*CommandTurn, io: Io, timeout_ms: u64, poll_ms: u32) Wait {
        return .{
            .turn = turn,
            .io = io,
            .database = null,
            .keys = &.{},
            .deadline_ms = deadlineMs(io, timeout_ms),
            .poll_ms = poll_ms,
        };
    }

    fn deadlineMs(io: Io, timeout_ms: u64) ?i64 {
        if (timeout_ms == 0) return null;
        const timeout = std.math.cast(i64, timeout_ms) orelse std.math.maxInt(i64);
        return clock.awake_ms(io) +| timeout;
    }

    pub fn deinit(self: *Wait) void {
        if (!self.listed) return;
        const turn = self.turn.?;
        turn.waits.remove(&self.node);
        if (self.ready) turn.ready_count -= 1;
    }

    /// The command has found nothing: wait until it should try again. Others have the turn
    /// meanwhile. The place in the order of waits stays the same from one call to the next.
    pub fn next(self: *Wait) error{ Canceled, ClientGone, SlotMoved }!Wake {
        const turn = self.turn orelse return self.poll();
        if (!turn.may_wait) return .timed_out;
        if (!self.listed) {
            self.client = turn.client;
            turn.waits.append(&self.node);
            self.listed = true;
        }
        while (true) {
            if (self.ready) {
                self.ready = false;
                turn.ready_count -= 1;
                if (self.has_moved) return error.SlotMoved;
                return self.ended orelse .changed;
            }
            const rest_ms = self.restMs();
            if (rest_ms <= 0) return .timed_out;
            try self.giveTurn(turn, @min(rest_ms, self.poll_ms orelse client_check_ms));
            // Whoever is gone must not take data that another client could get
            if (self.client) |client| {
                if (stream_io.is_closed(client.stream)) return error.ClientGone;
            }
            if (self.poll_ms != null and self.restMs() > 0) self.makeReady();
        }
    }

    /// Whether the command has waited, so that a key of another type is no error any more.
    pub fn hasWaited(self: *const Wait) bool {
        return self.listed;
    }

    fn end(self: *Wait, wake: Wake) void {
        if (self.ended == null) self.ended = wake;
        self.makeReady();
    }

    fn makeReady(self: *Wait) void {
        assert(self.listed);
        if (self.ready) return;
        self.ready = true;
        self.turn.?.ready_count += 1;
    }

    fn restMs(self: *const Wait) i64 {
        const deadline_ms = self.deadline_ms orelse return std.math.maxInt(i64);
        return deadline_ms -| clock.awake_ms(self.io);
    }

    fn waitsFor(self: *const Wait, changed: []const u8) bool {
        for (self.keys) |key| if (std.mem.eql(u8, key, changed)) return true;
        return false;
    }

    /// Without the turn until someone passes it on to this wait or `duration_ms` is over.
    fn giveTurn(self: *Wait, turn: *CommandTurn, duration_ms: i64) Io.Cancelable!void {
        const keeps_expired = turn.keeps_expired;
        const ran_us = clock.awake_us(self.io) - turn.started_us;
        self.event = .unset;
        self.state.store(.waiting, .release);
        turn.pass();

        const timeout: Io.Timeout = .{
            .duration = .{ .raw = .fromMilliseconds(duration_ms), .clock = .awake },
        };
        // Nothing else of a command may be interrupted: a file write that is cut short loses data
        const protection = self.io.swapCancelProtection(.unblocked);
        const result = self.event.waitTimeout(self.io, timeout);
        _ = self.io.swapCancelProtection(protection);

        if (self.state.swap(.running, .acq_rel) == .has_turn) {
            // Whoever passed the turn on still uses the event until it is set
            self.event.waitUncancelable(self.io);
        } else {
            turn.takeUncancelable();
        }
        turn.startCommand(self.client);
        turn.may_wait = true;
        turn.keeps_expired = keeps_expired;
        turn.started_us = clock.awake_us(self.io) - ran_us;
        result catch |err| switch (err) {
            error.Timeout => {},
            error.Canceled => return error.Canceled,
        };
    }

    fn poll(self: *Wait) Io.Cancelable!Wake {
        const rest_ms = self.restMs();
        if (rest_ms <= 0) return .timed_out;
        const duration_ms = @min(rest_ms, self.poll_ms orelse poll_interval_ms);
        try self.io.sleep(.fromMilliseconds(duration_ms), .awake);
        return .changed;
    }
};

/// The timeout of a blocking command, seconds with a fraction, in milliseconds. Zero stands for no
/// timeout.
pub fn parseTimeout(text: []const u8) error{ InvalidTimeout, NegativeTimeout }!u64 {
    const seconds = numbers.parseFloat(f64, text) catch return error.InvalidTimeout;
    const milliseconds = @ceil(seconds * 1000);
    if (milliseconds < 0) return error.NegativeTimeout;
    // Also false if it is not a number
    if (!(milliseconds <= timeout_max_ms)) return error.InvalidTimeout;
    return @intFromFloat(milliseconds);
}

pub fn describeTimeoutError(err: error{ InvalidTimeout, NegativeTimeout }) []const u8 {
    return switch (err) {
        error.InvalidTimeout => "ERR timeout is not a float or out of range",
        error.NegativeTimeout => "ERR timeout is negative",
    };
}
