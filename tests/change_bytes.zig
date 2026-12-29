//! Changes bytes as somebody might who wants to do harm to a server that reads them.

const std = @import("std");

/// Change a few bytes, or a number of eight.
pub fn change(random: std.Random, bytes: []u8) void {
    for (0..random.intRangeAtMost(usize, 1, 3)) |_| {
        const place = random.uintLessThan(usize, bytes.len);
        switch (random.uintLessThan(u8, 5)) {
            0 => bytes[place] = random.int(u8),
            1 => bytes[place] = 0,
            2 => bytes[place] = 0xFF,
            3 => bytes[place] +%= 1,
            else => {
                const numbers = [_]u64{
                    0,
                    1 << 31,
                    1 << 61,
                    std.math.maxInt(i64),
                    std.math.maxInt(u64),
                    @bitCast(std.math.nan(f64)),
                    @bitCast(-std.math.inf(f64)),
                };
                const number = numbers[random.uintLessThan(usize, numbers.len)];
                const size = @min(8, bytes.len - place);
                @memcpy(bytes[place..][0..size], std.mem.asBytes(&number)[0..size]);
            },
        }
    }
}
