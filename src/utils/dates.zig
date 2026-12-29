//! Writes a time so that a person can read it.

const std = @import("std");
const testing = std.testing;

/// Prints Unix milliseconds as `2026-12-29 04:05:06 UTC`, for example with `{f}`.
pub const Utc = struct {
    unix_ms: i64,

    pub fn format(self: Utc, writer: *std.Io.Writer) std.Io.Writer.Error!void {
        const seconds = @divFloor(self.unix_ms, 1000);
        const days = @divFloor(seconds, 24 * 60 * 60);
        const second: u32 = @intCast(@mod(seconds, 24 * 60 * 60));
        const date = dateOf(days);
        try writer.print("{d:0>4}-{d:0>2}-{d:0>2} {d:0>2}:{d:0>2}:{d:0>2} UTC", .{
            date.year,     date.month,       date.day,
            second / 3600, second / 60 % 60, second % 60,
        });
    }
};

const Date = struct { year: u64, month: u64, day: u64 };

/// The day that is so many days after 1970-01-01. A year begins in March here, so that a leap day
/// is its last one, and 400 years always have the same number of days.
fn dateOf(days: i64) Date {
    const days_per_era = 146_097;
    // From 0000-03-01 on. What comes before is no time that a server has had
    const since: u64 = @intCast(@max(0, days +| 719_468));
    const era = since / days_per_era;
    const day_of_era = since % days_per_era;
    const year_of_era = (day_of_era - day_of_era / 1460 + day_of_era / 36_524 -
        day_of_era / 146_096) / 365;
    const day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    const month_from_march = (5 * day_of_year + 2) / 153;
    const month = if (month_from_march < 10) month_from_march + 3 else month_from_march - 9;
    return .{
        .year = era * 400 + year_of_era + @intFromBool(month <= 2),
        .month = month,
        .day = day_of_year - (153 * month_from_march + 2) / 5 + 1,
    };
}

fn expectDate(expected: []const u8, unix_ms: i64) !void {
    var buffer: [64]u8 = undefined;
    const text = try std.fmt.bufPrint(&buffer, "{f}", .{Utc{ .unix_ms = unix_ms }});
    try testing.expectEqualStrings(expected, text);
}

test "a time is written as a date" {
    try expectDate("1970-01-01 00:00:00 UTC", 0);
    try expectDate("1969-12-31 23:59:59 UTC", -1);
    try expectDate("2000-02-29 12:00:00 UTC", 951_825_600_000);
    try expectDate("2024-12-31 23:59:59 UTC", 1_735_689_599_999);
    try expectDate("2026-12-29 04:05:06 UTC", 1_798_517_106_000);
    try expectDate("2100-03-01 00:00:00 UTC", 4_107_542_400_000);
}
