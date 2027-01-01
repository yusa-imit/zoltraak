//! Numbers that clients send. They can be anything that fits, so nobody may add or multiply them
//! before they have gone through here.

const std = @import("std");

/// Far more than there can be of anything, but the sum of two still fits.
pub const count_max: usize = std.math.maxInt(usize) / 4 + 1;

/// Read a number as Redis does, which takes none of "+1", "01", "-0" and "1_000".
pub fn parseInt(comptime T: type, text: []const u8) std.fmt.ParseIntError!T {
    const value = try std.fmt.parseInt(T, text, 10);
    const digits = if (text[0] == '-') text[1..] else text;
    const is_plain = std.ascii.isDigit(digits[0]) and (digits[0] != '0' or text.len == 1);
    if (!is_plain or std.mem.findScalar(u8, text, '_') != null) return error.InvalidCharacter;
    return value;
}

/// Read a number with a fraction, which may be infinite but not "nan".
pub fn parseFloat(comptime T: type, text: []const u8) std.fmt.ParseFloatError!T {
    // The library reads a f80 up to one digit wrong, but not what has more digits
    const Wide = if (T == f80) f128 else T;
    const value: T = @floatCast(try std.fmt.parseFloat(Wide, text));
    if (std.math.isNan(value)) return error.InvalidCharacter;
    if (std.mem.findScalar(u8, text, '_') != null) return error.InvalidCharacter;
    return value;
}

/// Read a count or an offset. As in Redis it may be up to the largest i64, which clients use for
/// "all". What is above `count_max` means the same as that.
pub fn parseCount(text: []const u8) std.fmt.ParseIntError!usize {
    const value = try parseInt(u63, text);
    return @intCast(@min(value, count_max));
}

/// Read a number of bytes with or without a unit. As in Redis `1k` is 1000 and `1kb` is 1024.
pub fn parseSize(text: []const u8) error{InvalidSize}!u63 {
    const digits = text[0 .. std.mem.findNone(u8, text, "0123456789") orelse text.len];
    const number = std.fmt.parseInt(u63, digits, 10) catch return error.InvalidSize;
    const units = [_][]const u8{ "", "k", "m", "g", "t" };
    var decimal: u63 = 1;
    var binary: u63 = 1;
    for (units) |unit| {
        const rest = text[digits.len..];
        if (std.ascii.startsWithIgnoreCase(rest, unit)) {
            const scale = if (rest.len == unit.len) decimal else binary;
            const is_end = rest.len == unit.len or std.ascii.eqlIgnoreCase(rest[unit.len..], "b");
            if (is_end) return std.math.mul(u63, number, scale) catch error.InvalidSize;
        }
        decimal *= 1000;
        binary *= 1024;
    }
    return error.InvalidSize;
}

/// Room for any integer of up to 64 bits.
pub const int_text_max = "-9223372036854775808".len;

/// Write an integer of up to 64 bits.
pub fn formatInt(buffer: *[int_text_max]u8, value: anytype) []const u8 {
    // From its end to its start
    var start: usize = buffer.len;
    var rest: u64 = @abs(value);
    while (true) {
        start -= 1;
        buffer[start] = '0' + @as(u8, @intCast(rest % 10));
        rest /= 10;
        if (rest == 0) break;
    }
    if (value < 0) {
        start -= 1;
        buffer[start] = '-';
    }
    return buffer[start..];
}

/// Room for the sign, 17 digits, the point, up to 6 zeros or an exponent.
pub const double_text_max = 32;

/// Write a score or another number with a fraction as Redis does since version 7.2: with as few
/// digits as tell it apart from all others, and with an exponent if there would be many zeros.
pub fn formatDouble(buffer: *[double_text_max]u8, value: f64) []const u8 {
    if (std.math.isNan(value)) return "nan";
    if (std.math.isInf(value)) return if (value > 0) "inf" else "-inf";
    var writer: std.Io.Writer = .fixed(buffer);
    writeDouble(&writer, value) catch unreachable; // each form fits into the buffer
    return writer.buffered();
}

pub fn allocDouble(gpa: std.mem.Allocator, value: f64) ![]u8 {
    var buffer: [double_text_max]u8 = undefined;
    return gpa.dupe(u8, formatDouble(&buffer, value));
}

fn writeDouble(writer: *std.Io.Writer, value: f64) !void {
    // Up to here a f64 holds every integer
    if (@trunc(value) == value and @abs(value) < 1 << 52) {
        return writer.print("{d}", .{@as(i64, @intFromFloat(value))});
    }
    var buffer: [double_text_max]u8 = undefined;
    const scientific = try std.fmt.bufPrint(&buffer, "{e}", .{@abs(value)});
    const digits = scientific[0..std.mem.findScalar(u8, scientific, 'e').?];
    const exponent = std.fmt.parseInt(i32, scientific[digits.len + 1 ..], 10) catch
        return error.WriteFailed;
    // One of several digits is the point
    const digit_count: i32 = @intCast(if (digits.len == 1) 1 else digits.len - 1);
    const last_digit = exponent - (digit_count - 1);
    const is_short = if (last_digit >= 0)
        exponent < digit_count + 7
    else
        last_digit > -7 or @abs(exponent) < 4;
    if (is_short) return writer.print("{d}", .{value});

    const sign = if (value < 0) "-" else "";
    const exponent_sign = if (exponent < 0) "-" else "+";
    try writer.print("{s}{s}e{s}{d}", .{ sign, digits, exponent_sign, @abs(exponent) });
}

/// INCRBYFLOAT and HINCRBYFLOAT calculate with this type, as Redis does on x86, so that 0.1 and 0.2
/// make 0.3.
pub const LongFloat = f80;

pub const long_text_max = std.fmt.float.bufferSize(.decimal, LongFloat) + 32;

/// Write it with up to 17 digits after the point, and without zeros at the end.
pub fn formatLong(buffer: *[long_text_max]u8, value: LongFloat) []const u8 {
    std.debug.assert(std.math.isFinite(value));
    if (@abs(value) >= 1 << 128) {
        // Zeros take the place of the digits after the first 21
        const options: std.fmt.float.Options = .{ .mode = .decimal };
        return std.fmt.float.render(buffer, value, options) catch unreachable; // has room for any
    }
    var writer: std.Io.Writer = .fixed(buffer);
    writeLong(&writer, value) catch unreachable; // it is much shorter
    const text = writer.buffered();
    if (std.mem.findScalar(u8, text, '.') == null) return text;
    return std.mem.trimEnd(u8, std.mem.trimEnd(u8, text, "0"), ".");
}

fn writeLong(writer: *std.Io.Writer, value: LongFloat) !void {
    // The value is `mantissa * 2^exponent`
    const parts = std.math.frexp(@abs(value));
    const mantissa: u128 = @intFromFloat(parts.significand * (1 << 64));
    const exponent = parts.exponent - 64;
    const sign = if (value < 0) "-" else "";
    if (exponent >= 0) return writer.print("{s}{d}", .{ sign, mantissa << @intCast(exponent) });
    const scale = 100_000_000_000_000_000;
    const scaled = shiftAndRound(mantissa * scale, @intCast(-exponent));
    if (scaled == 0) return writer.writeByte('0');
    try writer.print("{s}{d}.{d:0>17}", .{ sign, scaled / scale, scaled % scale });
}

/// Divide by `2^bits`. A half goes to the even neighbour, as in C.
fn shiftAndRound(number: u128, bits: u15) u128 {
    if (bits >= 128) return 0;
    const quotient = number >> @intCast(bits);
    const rest = number - (quotient << @intCast(bits));
    const half = @as(u128, 1) << @intCast(bits - 1);
    const is_up = rest > half or (rest == half and quotient % 2 == 1);
    return quotient + @intFromBool(is_up);
}

/// The elements from `first` to `last`, both included, of a list with `len` elements. A negative
/// index counts from the end. If there are none, `start` and `end` are the same.
pub fn indexRange(first: i64, last: i64, len: usize) struct { start: usize, end: usize } {
    const length: i64 = @intCast(len);
    const from = if (first < 0) @max(first + length, 0) else first;
    const to = if (last < 0) last + length else @min(last, length - 1);
    if (from > to) return .{ .start = 0, .end = 0 };
    return .{ .start = @intCast(from), .end = @intCast(to + 1) };
}

/// The same for the bytes or bits of a string, where a last one before the start is the first one:
/// from 0 to -100 there is one.
pub fn stringRange(first: i64, last: i64, len: usize) @TypeOf(indexRange(0, 0, 0)) {
    const length: i64 = @intCast(len);
    return indexRange(first, if (last < 0) @max(last + length, 0) else last, len);
}

/// The time that is `value` units after `base_ms`: the present, or 0 for a Unix time.
pub fn expiryMs(base_ms: i64, value: i64, unit_ms: i64) error{InvalidExpire}!i64 {
    const duration_ms = std.math.mul(i64, value, unit_ms) catch return error.InvalidExpire;
    return std.math.add(i64, base_ms, duration_ms) catch error.InvalidExpire;
}

test "counts stay small enough to add" {
    const testing = std.testing;
    try testing.expectEqual(@as(usize, 0), try parseCount("0"));
    try testing.expectEqual(count_max, try parseCount("9223372036854775807"));
    try testing.expectEqual(count_max * 2, count_max + try parseCount("9223372036854775807"));
    try testing.expectError(error.Overflow, parseCount("9223372036854775808"));
    try testing.expectError(error.Overflow, parseCount("-1"));
    try testing.expectError(error.InvalidCharacter, parseCount("x"));
}

test "numbers that Redis takes" {
    const testing = std.testing;
    try testing.expectEqual(@as(i64, -10), try parseInt(i64, "-10"));
    try testing.expectEqual(@as(i64, 0), try parseInt(i64, "0"));
    for ([_][]const u8{ "", "+1", "-", "01", "-0", "-01", "1_000", " 1", "1 " }) |text| {
        try testing.expectError(error.InvalidCharacter, parseInt(i64, text));
    }
    try testing.expectEqual(@as(f64, 1.5), try parseFloat(f64, "1.5"));
    try testing.expectEqual(std.math.inf(f64), try parseFloat(f64, "inf"));
    for ([_][]const u8{ "", "nan", "1_0.5", " 1", "x" }) |text| {
        try std.testing.expectError(error.InvalidCharacter, parseFloat(f64, text));
    }
}

test "integers up to the largest" {
    var buffer: [int_text_max]u8 = undefined;
    try std.testing.expectEqualStrings("0", formatInt(&buffer, @as(u64, 0)));
    try std.testing.expectEqualStrings("-10", formatInt(&buffer, @as(i64, -10)));
    const limits = [_]i64{ std.math.minInt(i64), std.math.maxInt(i64) };
    try std.testing.expectEqualStrings("-9223372036854775808", formatInt(&buffer, limits[0]));
    try std.testing.expectEqualStrings("9223372036854775807", formatInt(&buffer, limits[1]));
    const most: u64 = std.math.maxInt(u64);
    try std.testing.expectEqualStrings("18446744073709551615", formatInt(&buffer, most));
}

test "doubles are written as Redis writes them" {
    const cases = [_]struct { f64, []const u8 }{
        .{ 0, "0" },
        .{ -0.0, "0" },
        .{ -4503599627370495, "-4503599627370495" },
        .{ 1.5, "1.5" },
        .{ 0.30000000000000004, "0.30000000000000004" },
        .{ -0.25, "-0.25" },
        .{ 1e17, "1e+17" },
        .{ 123456789012345680, "123456789012345680" },
        .{ -1.5e300, "-1.5e+300" },
        .{ 1e-7, "1e-7" },
        .{ 0.00001, "0.00001" },
        .{ 0.00012345678, "1.2345678e-4" },
        .{ 0.123456789, "0.123456789" },
        .{ -std.math.inf(f64), "-inf" },
        .{ std.math.nan(f64), "nan" },
    };
    for (cases) |case| {
        var buffer: [double_text_max]u8 = undefined;
        try std.testing.expectEqualStrings(case[1], formatDouble(&buffer, case[0]));
    }

    var prng: std.Random.DefaultPrng = .init(1);
    for (0..100_000) |_| {
        const value: f64 = @bitCast(prng.random().int(u64));
        if (!std.math.isFinite(value)) continue;
        var buffer: [double_text_max]u8 = undefined;
        const text = formatDouble(&buffer, value);
        try std.testing.expectEqual(value, try std.fmt.parseFloat(f64, text));
    }
}

test "long floats have no digits of their own" {
    const testing = std.testing;
    const sum = try parseFloat(LongFloat, "0.1") + try parseFloat(LongFloat, "0.2");
    const read = try parseFloat(LongFloat, "-194.13296698151540909");
    try testing.expectEqual(-0x1.8444143f8a1cfp7, read);
    var buffer: [long_text_max]u8 = undefined;
    try testing.expectEqualStrings("0.3", formatLong(&buffer, sum));
    try testing.expectEqualStrings("5200", formatLong(&buffer, 5200));
    try testing.expectEqualStrings("0", formatLong(&buffer, -1e-30));
    try testing.expectEqual(4933, formatLong(&buffer, std.math.floatMax(LongFloat)).len);
    try testing.expectEqual(4934, formatLong(&buffer, -std.math.floatMax(LongFloat)).len);

    // What redis-server has written
    const cases = [_]struct { LongFloat, []const u8 }{
        .{ -85.0511249779182492147810989990830421447753906250, "-85.05112497791824921" },
        .{ 1e30, "1000000000000000000024696061952" },
        .{ 9223372036854775808, "9223372036854775808" },
        .{ -0.5, "-0.5" },
        .{ 1e-17, "0.00000000000000001" },
        .{ 1e-18, "0" },
        .{ 3.0e10 + 0.25, "30000000000.25" },
        .{ -0.0, "0" },
    };
    for (cases) |case| try testing.expectEqualStrings(case[1], formatLong(&buffer, case[0]));
}

test "ranges of indexes" {
    const min = std.math.minInt(i64);
    const max = std.math.maxInt(i64);
    const cases = [_][5]i64{
        .{ 0, -1, 3, 0, 3 },    .{ 1, 1, 3, 1, 2 },     .{ -2, -1, 3, 1, 3 },
        .{ min, max, 3, 0, 3 }, .{ 2, 1, 3, 0, 0 },     .{ 3, max, 3, 0, 0 },
        .{ max, max, 3, 0, 0 }, .{ min, min, 3, 0, 0 }, .{ 0, -4, 3, 0, 0 },
        .{ 0, -1, 0, 0, 0 },    .{ min, max, 0, 0, 0 }, .{ 0, max, 1, 0, 1 },
    };
    for (cases) |case| {
        const range = indexRange(case[0], case[1], @intCast(case[2]));
        try std.testing.expectEqual(case[3], @as(i64, @intCast(range.start)));
        try std.testing.expectEqual(case[4], @as(i64, @intCast(range.end)));
    }
}

test "a time out of range is an error" {
    const testing = std.testing;
    const max = std.math.maxInt(i64);
    try testing.expectEqual(@as(i64, 7000), try expiryMs(5000, 2, 1000));
    try testing.expectEqual(@as(i64, 3000), try expiryMs(5000, -2, 1000));
    try testing.expectError(error.InvalidExpire, expiryMs(0, max, 1000));
    try testing.expectError(error.InvalidExpire, expiryMs(1, max, 1));
    try testing.expectError(error.InvalidExpire, expiryMs(0, std.math.minInt(i64), 1000));
}

test "sizes with units" {
    const sizes = [_]struct { []const u8, ?u63 }{
        .{ "0", 0 },
        .{ "1024", 1024 },
        .{ "5b", 5 },
        .{ "100k", 100_000 },
        .{ "100KB", 102_400 },
        .{ "1m", 1_000_000 },
        .{ "1mB", 1 << 20 },
        .{ "1g", 1_000_000_000 },
        .{ "2gb", 2 << 30 },
        .{ "1tb", 1 << 40 },
        .{ "", null },
        .{ "kb", null },
        .{ "-1", null },
        .{ "+5", null },
        .{ "1.5gb", null },
        .{ "1xb", null },
        .{ "1kbb", null },
        .{ "1 kb", null },
        .{ "9223372036854775807", std.math.maxInt(u63) },
        .{ "9223372036854775808", null },
        .{ "9000000tb", null },
    };
    for (sizes) |size| {
        const expected = size[1] orelse {
            try std.testing.expectError(error.InvalidSize, parseSize(size[0]));
            continue;
        };
        try std.testing.expectEqual(expected, try parseSize(size[0]));
    }
}
