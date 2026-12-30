//! Clock readings as the plain integers this server stores, sends and compares.
//!
//! `unix_*` is wall-clock time since the epoch. Use it for every value that is persisted, shown
//! to a client or compared with an expiry: key TTLs, RDB/AOF, stream ids, LASTSAVE, SLOWLOG,
//! cluster and sentinel bookkeeping. It can jump when the system clock is set.
//!
//! `awake_*` is monotonic time from an arbitrary origin. Use it only for the difference of two
//! readings in this process: BLOCK and WAIT deadlines, command timing, the Lua time limit.
//!
//! Allocation: none. Cost: one clock read per call.

const std = @import("std");
const Io = std.Io;

pub fn unix_s(io: Io) i64 {
    return Io.Clock.real.now(io).toSeconds();
}

pub fn unix_ms(io: Io) i64 {
    return Io.Clock.real.now(io).toMilliseconds();
}

pub fn unix_us(io: Io) i64 {
    return Io.Clock.real.now(io).toMicroseconds();
}

pub fn unix_ns(io: Io) i128 {
    return Io.Clock.real.now(io).toNanoseconds();
}

pub fn awake_ms(io: Io) i64 {
    return Io.Clock.awake.now(io).toMilliseconds();
}

pub fn awake_us(io: Io) i64 {
    return Io.Clock.awake.now(io).toMicroseconds();
}

pub fn awake_ns(io: Io) i64 {
    return @intCast(Io.Clock.awake.now(io).toNanoseconds());
}

/// The wall clock as the commands of one server read it. It stands still while a command runs, so
/// that the append-only file can say when the command ran: after a restart the same commands run
/// at the same times, and keys expire and stream entries get their IDs as they did before.
pub const CommandClock = struct {
    /// Unix milliseconds. Null between commands, when time goes on.
    stopped_ms: ?i64 = null,
    /// It is never earlier than that: the time of the last record in the log of a group. Another
    /// server may have written that, whose clock was fast.
    least_ms: i64 = std.math.minInt(i64),
    /// When it was `least_ms` here, while the wall clock said something earlier.
    anchor: ?struct { ms: i64, unix_ms: i64 } = null,
    /// The command comes from a primary that does not say what time it was there, as a Redis. What
    /// has expired here is still there for it, until it says that this is gone.
    keeps_expired: bool = false,

    pub fn nowMs(self: *CommandClock, io: Io) i64 {
        return self.stopped_ms orelse self.runningMs(unix_ms(io));
    }

    /// The time by which something has expired, for the command that runs.
    pub fn expiryMs(self: *CommandClock, io: Io) i64 {
        return if (self.keeps_expired) 0 else self.nowMs(io);
    }

    /// What time it is while no command runs. If the wall clock is behind, time goes on from the
    /// last record, a little more slowly until the wall clock has caught up. If it stood still
    /// instead, no key would expire until then.
    fn runningMs(self: *CommandClock, wall_ms: i64) i64 {
        var now_ms = wall_ms;
        if (self.anchor) |anchor| {
            const elapsed_ms = @max(0, wall_ms - anchor.unix_ms);
            now_ms = @max(now_ms, anchor.ms + @divFloor(elapsed_ms * 7, 8));
        }
        if (now_ms >= self.least_ms) return now_ms;
        self.anchor = .{ .ms = self.least_ms, .unix_ms = wall_ms };
        return self.least_ms;
    }

    /// Stop at the present time: a command starts, or has waited and goes on.
    pub fn stop(self: *CommandClock, io: Io) void {
        self.keeps_expired = false;
        self.stopped_ms = self.runningMs(unix_ms(io));
    }

    /// The command has ended.
    pub fn go(self: *CommandClock) void {
        self.keeps_expired = false;
        self.stopped_ms = null;
    }
};

test "CommandClock stands still during a command" {
    const io = std.testing.io;
    var clock: CommandClock = .{};
    clock.stop(io);
    const stopped_ms = clock.nowMs(io);
    try io.sleep(.fromMilliseconds(5), .awake);
    try std.testing.expectEqual(stopped_ms, clock.nowMs(io));
    clock.go();
    try std.testing.expect(clock.nowMs(io) > stopped_ms);
}

test "CommandClock goes on from the last record of a clock that was fast" {
    var clock: CommandClock = .{};
    try std.testing.expectEqual(1000, clock.runningMs(1000));
    clock.least_ms = 9000;
    try std.testing.expectEqual(9000, clock.runningMs(1008));
    // A key that is set now to expire in 700 ms does so 800 ms later
    try std.testing.expectEqual(9700, clock.runningMs(1808));
    clock.least_ms = 9700;
    try std.testing.expectEqual(9700, clock.runningMs(1808));
    // The wall clock has been set back
    try std.testing.expectEqual(9700, clock.runningMs(500));
    try std.testing.expectEqual(9707, clock.runningMs(508));
    // It catches up after all
    try std.testing.expectEqual(80_000, clock.runningMs(80_000));
    try std.testing.expectEqual(80_001, clock.runningMs(80_001));
}

test "unix readings agree with each other across units" {
    const io = std.testing.io;
    const seconds = unix_s(io);
    const milliseconds = unix_ms(io);
    const microseconds = unix_us(io);
    const nanoseconds = unix_ns(io);
    // 2020-01-01 in seconds: a wall clock, not time since boot.
    try std.testing.expect(seconds > 1_577_836_800);
    try std.testing.expect(@divFloor(milliseconds, 1_000) - seconds <= 1);
    try std.testing.expect(@divFloor(microseconds, 1_000) - milliseconds <= 1_000);
    try std.testing.expect(@divFloor(nanoseconds, 1_000) - microseconds <= 1_000_000);
}

test "awake readings never go backwards and advance over a sleep" {
    const io = std.testing.io;
    const before_ns = awake_ns(io);
    const before_ms = awake_ms(io);
    try io.sleep(.fromMilliseconds(5), .awake);
    try std.testing.expect(awake_ns(io) - before_ns >= 5_000_000);
    try std.testing.expect(awake_ms(io) - before_ms >= 4);
    try std.testing.expect(awake_us(io) >= before_ms * 1_000);
}
