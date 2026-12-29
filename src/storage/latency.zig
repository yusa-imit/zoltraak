//! What LATENCY tells: when something took longer than `latency-monitor-threshold`, and how the
//! times of each command are spread.
//!
//! Allocation: none.

const std = @import("std");
const testing = std.testing;

/// What can take long.
pub const Event = enum {
    /// A command that need not be fast.
    command,
    /// One that has the flag `fast`.
    @"fast-command",
    /// To remove keys that have expired.
    @"expire-cycle",
    /// To remove keys because of `maxmemory`.
    @"eviction-cycle",
};

pub const Sample = struct { time_s: i64, elapsed_ms: u32 };

/// The last samples of one event, at most one for each second.
pub const Series = struct {
    samples: [samples_max]Sample = undefined,
    /// How many there have been. The last ones are in `samples`, each at its number modulo the size.
    count: u64 = 0,
    /// The longest time of all, also of those that are not there any more.
    longest_ms: u32 = 0,

    pub const samples_max = 160;

    fn add(self: *Series, time_s: i64, elapsed_ms: u32) void {
        self.longest_ms = @max(self.longest_ms, elapsed_ms);
        if (self.count > 0) {
            const last = &self.samples[(self.count - 1) % samples_max];
            if (last.time_s == time_s) {
                last.elapsed_ms = @max(last.elapsed_ms, elapsed_ms);
                return;
            }
        }
        self.samples[self.count % samples_max] = .{ .time_s = time_s, .elapsed_ms = elapsed_ms };
        self.count += 1;
    }

    pub fn len(self: *const Series) usize {
        return @min(self.count, samples_max);
    }

    /// The oldest sample is the one at 0.
    pub fn at(self: *const Series, index: usize) Sample {
        std.debug.assert(index < self.len());
        return self.samples[(self.count - self.len() + index) % samples_max];
    }
};

pub const Monitor = struct {
    series: std.enums.EnumArray(Event, Series) = .initFill(.{}),

    /// Something has taken that long. It only counts from `least_ms` on, unless that is 0.
    pub fn note(
        self: *Monitor,
        event: Event,
        time_s: i64,
        elapsed_us: u64,
        least_ms: u32,
    ) void {
        const elapsed_ms = std.math.lossyCast(u32, elapsed_us / 1000);
        if (least_ms == 0 or elapsed_ms < least_ms) return;
        self.series.getPtr(event).add(time_s, elapsed_ms);
    }
};

/// How many times something took at most so many microseconds.
pub const Histogram = struct {
    /// For each of `bounds_us`, how many took at most that long and longer than the one before.
    counts: [bounds_us.len]u64 = @splat(0),

    /// The numbers that Redis shows, which has rounded powers of two in nanoseconds. What takes
    /// longer than the last one counts there.
    pub const bounds_us = [_]u32{
        1,    2,    4,    8,     16,    33,    66,     132,    264,    528,     1056,
        2113, 4227, 8454, 16908, 33816, 67633, 135266, 270532, 541065, 1082130,
    };

    pub fn add(self: *Histogram, elapsed_us: u64) void {
        for (bounds_us, &self.counts) |bound_us, *count| {
            if (elapsed_us <= bound_us) {
                count.* += 1;
                return;
            }
        }
        self.counts[bounds_us.len - 1] += 1;
    }

    /// The bound that so many calls of a thousand did not exceed. 0 if there was none.
    pub fn percentile(self: *const Histogram, per_mille: u32) u32 {
        var calls_count: u64 = 0;
        for (self.counts) |count| calls_count += count;
        var sum: u64 = 0;
        for (bounds_us, self.counts) |bound_us, count| {
            sum += count;
            if (count > 0 and sum * 1000 >= calls_count * per_mille) return bound_us;
        }
        return 0;
    }
};

test "a series keeps the last samples, and the longest one of each second" {
    var monitor: Monitor = .{};
    monitor.note(.command, 1, 9_999, 10);
    monitor.note(.command, 1, 50_000, 0);
    const series = monitor.series.getPtr(.command);
    try testing.expectEqual(0, series.len());
    monitor.note(.command, 1, 90_000, 10);
    for (2..200) |time_s| {
        monitor.note(.command, @intCast(time_s), 10_000, 10);
        monitor.note(.command, @intCast(time_s), 30_999, 10);
        monitor.note(.command, @intCast(time_s), 20_000, 10);
    }
    try testing.expectEqual(160, series.len());
    try testing.expectEqual(Sample{ .time_s = 40, .elapsed_ms = 30 }, series.at(0));
    try testing.expectEqual(Sample{ .time_s = 199, .elapsed_ms = 30 }, series.at(159));
    try testing.expectEqual(90, series.longest_ms);
    try testing.expectEqual(0, monitor.series.getPtr(.@"fast-command").len());
}

test "a histogram counts each time once" {
    var histogram: Histogram = .{};
    for ([_]u64{ 0, 1, 2, 3, 4, 5, 1_082_130, 1_082_131, std.math.maxInt(u64) }) |elapsed_us| {
        histogram.add(elapsed_us);
    }
    try testing.expectEqualSlices(u64, &.{ 2, 1, 2, 1 }, histogram.counts[0..4]);
    try testing.expectEqual(3, histogram.counts[20]);
}

test "a percentile is the time that so many of the calls did not exceed" {
    var histogram: Histogram = .{};
    try testing.expectEqual(0, histogram.percentile(500));
    histogram.add(3);
    for ([_]u32{ 500, 990, 999 }) |share| {
        try testing.expectEqual(4, histogram.percentile(share));
    }
    // 990 calls of 1 us, 9 of about 100 us and one of a second
    histogram = .{};
    for (0..990) |_| histogram.add(1);
    for (0..9) |_| histogram.add(100);
    histogram.add(1_000_000);
    try testing.expectEqual(1, histogram.percentile(500));
    try testing.expectEqual(1, histogram.percentile(990));
    try testing.expectEqual(132, histogram.percentile(999));
    try testing.expectEqual(1_082_130, histogram.percentile(1000));
}
