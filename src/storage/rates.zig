//! How fast a server's counters have grown in the last seconds, for INFO.
//!
//! Allocation: none.

const std = @import("std");
const testing = std.testing;

/// The counters at one time.
pub const Counters = struct {
    time_us: i64,
    commands: u64 = 0,
    from_clients: u64 = 0,
    to_clients: u64 = 0,
    from_primary: u64 = 0,
    to_replicas: u64 = 0,
};

/// Redis looks as often, and ten times in a second as well.
const looks_max = 16;

pub const Rates = struct {
    /// The place of the look with the number n is n % looks_max.
    looks: [looks_max]Counters = undefined,
    looks_count: u64 = 0,

    pub const Counter = std.meta.FieldEnum(Counters);

    pub fn note(self: *Rates, counters: Counters) void {
        self.looks[self.looks_count % looks_max] = counters;
        self.looks_count += 1;
    }

    /// Begin anew, as the counters do.
    pub fn reset(self: *Rates) void {
        self.looks_count = 0;
    }

    /// How much the counter grows in a second.
    pub fn of(self: *const Rates, comptime counter: Counter) f64 {
        if (self.looks_count < 2) return 0;
        const last = &self.looks[(self.looks_count - 1) % looks_max];
        const first = &self.looks[(self.looks_count -| looks_max) % looks_max];
        const time_us = last.time_us - first.time_us;
        if (time_us <= 0) return 0;
        const growth = @field(last, @tagName(counter)) - @field(first, @tagName(counter));
        return @as(f64, @floatFromInt(growth)) * 1_000_000 / @as(f64, @floatFromInt(time_us));
    }
};

test "a rate is that of the last 16 looks" {
    var rates: Rates = .{};
    try testing.expectEqual(0, rates.of(.commands));
    rates.note(.{ .time_us = 1_000_000, .commands = 100 });
    try testing.expectEqual(0, rates.of(.commands));
    rates.note(.{ .time_us = 1_500_000, .commands = 200, .to_clients = 1 });
    try testing.expectEqual(200, rates.of(.commands));
    try testing.expectEqual(2, rates.of(.to_clients));
    // The first two are gone after 16 more, in which nothing happens but once
    for (0..looks_max) |index| {
        const time_us = 1_600_000 + @as(i64, @intCast(index)) * 100_000;
        rates.note(.{ .time_us = time_us, .commands = if (index < 15) 200 else 350 });
    }
    try testing.expectEqual(100, rates.of(.commands));
    try testing.expectEqual(0, rates.of(.to_clients));
    rates.reset();
    try testing.expectEqual(0, rates.of(.commands));
}
