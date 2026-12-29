//! What turns have changed that are over, on its way into the log.
//!
//! To write to a file takes as long as most commands, and one write can take what many clients have
//! changed. So a turn can end before that: it leaves its commands here, and then whoever needs them
//! in the log writes all that have come together. No client gets a reply before what it tells of is
//! there, see `Server.endTurn`.
//!
//! If a write fails, nobody else tries without the turn: it may take a new snapshot to repair the
//! log, and only the databases can tell what belongs into that. See `Aof.commit`.
//!
//! Allocation: the commands. Little of it is kept while there are none.

const std = @import("std");

const Allocator = std.mem.Allocator;
const Io = std.Io;
const assert = std.debug.assert;

/// Memory that each list keeps while it is empty.
const kept_len_max = 1 << 20;

pub const LogQueue = struct {
    /// Held by whoever uses the log, also with the turn. Whoever has it does not wait for the turn.
    log: Io.Mutex = .init,
    /// Held for `waiting` and `queued_count`, for a moment. Only whoever has the turn puts
    /// something there, and only whoever has `log` takes it out, so with both it is not needed.
    mutex: Io.Mutex = .init,
    /// The commands of turns that are over.
    waiting: std.ArrayList(u8) = .empty,
    /// What goes to the log now. For whoever has `log`. It is empty again after that, unless it
    /// could not be written. Then it comes before all others.
    taken: std.ArrayList(u8) = .empty,
    /// How many turns have left something here so far.
    queued_count: u64 = 0,
    /// Up to which of them everything is in the log.
    written_count: std.atomic.Value(u64) = .init(0),
    /// The last write has failed. For whoever has `log`.
    needs_turn: bool = false,

    pub fn deinit(self: *LogQueue, gpa: Allocator) void {
        self.waiting.deinit(gpa);
        self.taken.deinit(gpa);
    }

    /// Take the commands of a turn that ends out of `commands`. Without memory they stay there.
    /// Whoever calls this has the turn.
    pub fn put(
        self: *LogQueue,
        gpa: Allocator,
        io: Io,
        commands: *std.ArrayList(u8),
    ) Allocator.Error!void {
        assert(commands.items.len > 0);
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        if (self.waiting.items.len == 0) {
            std.mem.swap(std.ArrayList(u8), &self.waiting, commands);
        } else {
            try self.waiting.appendSlice(gpa, commands.items);
        }
        clear(gpa, commands);
        self.queued_count += 1;
    }

    /// Whether what the first `count` turns have left here is in the log.
    pub fn isWritten(self: *const LogQueue, count: u64) bool {
        return self.written_count.load(.acquire) >= count;
    }

    /// Whether there is anything that is not in the log. For whoever has the turn.
    pub fn isEmpty(self: *const LogQueue) bool {
        return self.isWritten(self.queued_count);
    }

    /// Get `log`, unless somebody else writes what the first `count` turns have left here before.
    /// Then this returns false. To look for that without sleeping makes everything slower: there is
    /// other work for the processor.
    pub fn lockFor(self: *LogQueue, io: Io, count: u64) bool {
        if (self.isWritten(count)) return false;
        self.log.lockUncancelable(io);
        if (!self.isWritten(count)) return true;
        self.log.unlock(io);
        return false;
    }

    /// Everything that is waiting goes to `taken`. Returns how many turns that is. Whoever calls
    /// this has `log`.
    pub fn take(self: *LogQueue, io: Io) u64 {
        assert(self.taken.items.len == 0);
        assert(!self.needs_turn);
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        std.mem.swap(std.ArrayList(u8), &self.waiting, &self.taken);
        return self.queued_count;
    }

    /// What `take` has returned is in the log.
    pub fn tookPlace(self: *LogQueue, gpa: Allocator, count: u64) void {
        clear(gpa, &self.taken);
        assert(count >= self.written_count.raw);
        self.written_count.store(count, .release);
    }

    /// Everything is in the log. Whoever calls this has `log` and the turn.
    pub fn finish(self: *LogQueue, gpa: Allocator) void {
        clear(gpa, &self.waiting);
        self.needs_turn = false;
        self.tookPlace(gpa, self.queued_count);
    }
};

/// Empty `list`, and keep its memory if that is not much.
pub fn clear(gpa: Allocator, list: *std.ArrayList(u8)) void {
    if (list.capacity > kept_len_max) list.clearAndFree(gpa) else list.clearRetainingCapacity();
}
