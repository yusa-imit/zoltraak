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
    try std.testing.expect(awake_ns(io) - before_ns >= 5 * std.time.ns_per_ms);
    try std.testing.expect(awake_ms(io) - before_ms >= 4);
    try std.testing.expect(awake_us(io) >= before_ms * 1_000);
}
