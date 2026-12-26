//! About how many different elements there were, wrong by about 1%, in 16 KB.
//!
//! 14 bits of the hash of an element choose a register. It keeps the highest rank of its elements,
//! which is one more than the number of zeros that the other 50 bits of the hash end in. Half of
//! all elements have the rank 1, a quarter has 2, and so on, so a high one speaks of many.
//!
//! Allocation: the registers are on their own, because the values of all types would take 16 KB
//! if a `Value` had them in it.

const std = @import("std");
const assert = std.debug.assert;
const Allocator = std.mem.Allocator;

pub const HyperLogLog = struct {
    registers: *Registers,

    pub const Registers = [registers_count]u8;
    const registers_count = 1 << 14;
    const hash_bits_rest = 64 - 14;
    pub const rank_max = hash_bits_rest + 1;

    pub fn init(gpa: Allocator) !HyperLogLog {
        const registers = try gpa.create(Registers);
        registers.* = @splat(0);
        return .{ .registers = registers };
    }

    pub fn deinit(self: *HyperLogLog, gpa: Allocator) void {
        gpa.destroy(self.registers);
        self.* = undefined;
    }

    pub fn clone(self: HyperLogLog, gpa: Allocator) !HyperLogLog {
        const registers = try gpa.create(Registers);
        registers.* = self.registers.*;
        return .{ .registers = registers };
    }

    /// Take over registers from a file.
    pub fn copyFrom(self: HyperLogLog, bytes: []const u8) error{InvalidRegisters}!void {
        if (bytes.len != registers_count) return error.InvalidRegisters;
        for (bytes) |rank| if (rank > rank_max) return error.InvalidRegisters;
        @memcpy(self.registers, bytes);
    }

    /// Versions up to 0.2.14 counted the zeros at the wrong end, where nearly every element has a
    /// rank of about 37. All that such registers say is whether they had an element.
    pub fn repair(self: HyperLogLog) void {
        for (self.registers) |*rank| rank.* = @min(rank.*, 1);
    }

    /// Returns whether that changed a register.
    pub fn add(self: HyperLogLog, element: []const u8) bool {
        const hash = std.hash.Murmur2_64.hash(element);
        const register = &self.registers[@as(u14, @truncate(hash))];
        const rank = @ctz(hash >> 14 | 1 << hash_bits_rest) + 1;
        assert(rank <= rank_max);
        if (rank <= register.*) return false;
        register.* = rank;
        return true;
    }

    /// Add the elements of another one.
    pub fn merge(self: HyperLogLog, other: HyperLogLog) void {
        for (self.registers, other.registers) |*rank, other_rank| rank.* = @max(rank.*, other_rank);
    }

    pub fn count(self: HyperLogLog) u64 {
        var ranks_count: [rank_max + 1]f64 = @splat(0);
        for (self.registers) |rank| ranks_count[rank] += 1;
        const all: f64 = registers_count;
        const empty = ranks_count[0];
        // The number of empty registers tells just as well how many elements there are, as long as
        // there are few of them
        const from_empty = if (empty > 0) all * @log(all / empty) else std.math.inf(f64);
        if (from_empty <= 2 * all) return @intFromFloat(@round(from_empty));
        const from_ranks = countFromRanks(&ranks_count);
        // This far apart they are only after `repair`, when the ranks say nothing
        const is_repaired = empty >= 16 and from_empty > 1.25 * from_ranks;
        // A file may hold registers that mean infinitely many
        return std.math.lossyCast(u63, @round(if (is_repaired) from_empty else from_ranks));
    }
};

/// The improved raw estimator of O. Ertl, "New cardinality estimation algorithms for HyperLogLog
/// sketches" (2017), algorithm 6, which Redis uses too.
fn countFromRanks(ranks_count: *const [HyperLogLog.rank_max + 1]f64) f64 {
    const all: f64 = HyperLogLog.registers_count;
    var sum = all * tau(1 - ranks_count[HyperLogLog.rank_max] / all);
    var rank: u8 = HyperLogLog.rank_max - 1;
    while (rank > 0) : (rank -= 1) sum = (sum + ranks_count[rank]) / 2;
    sum += all * sigma(ranks_count[0] / all);
    return all * all / (2 * @log(2.0) * sum);
}

/// x + the sum of x^(2^k) * 2^(k - 1) for all k from 1 on.
fn sigma(x: f64) f64 {
    assert(x >= 0 and x < 1);
    var sum = x;
    var power = x;
    var factor: f64 = 1;
    while (true) {
        power *= power;
        const sum_next = sum + power * factor;
        if (sum_next == sum) return sum;
        sum = sum_next;
        factor *= 2;
    }
}

/// (1 - x - the sum of (1 - x^(2^-k))^2 * 2^-k for all k from 1 on) / 3.
fn tau(x: f64) f64 {
    assert(x >= 0 and x <= 1);
    if (x == 0 or x == 1) return 0;
    var sum = 1 - x;
    var root = x;
    var factor: f64 = 1;
    while (true) {
        root = @sqrt(root);
        factor /= 2;
        const sum_next = sum - (1 - root) * (1 - root) * factor;
        if (sum_next == sum) return sum / 3;
        sum = sum_next;
    }
}

const testing = std.testing;

fn addNumbers(set: HyperLogLog, start: usize, end: usize) void {
    var buf: [32]u8 = undefined;
    for (start..end) |number| {
        _ = set.add(std.fmt.bufPrint(&buf, "element {d}", .{number}) catch unreachable); // 28 bytes
    }
}

fn expectAbout(expected: f64, actual: u64) !void {
    try testing.expectApproxEqRel(expected, @as(f64, @floatFromInt(actual)), 0.03);
}

test "few and many elements are counted" {
    var set = try HyperLogLog.init(testing.allocator);
    defer set.deinit(testing.allocator);
    try testing.expectEqual(0, set.count());
    try testing.expect(set.add("element 0"));
    try testing.expect(!set.add("element 0"));
    try testing.expectEqual(1, set.count());
    var end: usize = 1;
    for ([_]usize{ 100, 10_000, 30_000, 35_000, 50_000, 100_000, 300_000, 1_000_000 }) |end_next| {
        addNumbers(set, end, end_next);
        end = end_next;
        try expectAbout(@floatFromInt(end), set.count());
    }
}

test "the elements of two are counted once" {
    var one = try HyperLogLog.init(testing.allocator);
    defer one.deinit(testing.allocator);
    var other = try HyperLogLog.init(testing.allocator);
    defer other.deinit(testing.allocator);
    addNumbers(one, 0, 60_000);
    addNumbers(other, 40_000, 100_000);
    one.merge(other);
    try expectAbout(100_000, one.count());
    one.merge(one);
    try expectAbout(100_000, one.count());
}

test "after a repair the count is right, and stays right when the elements come again" {
    var set = try HyperLogLog.init(testing.allocator);
    defer set.deinit(testing.allocator);
    for ([_]usize{ 10_000, 50_000 }) |count| {
        addNumbers(set, 0, count);
        for (set.registers) |*rank| if (rank.* > 0) {
            rank.* = 37;
        };
        set.repair();
        try expectAbout(@floatFromInt(count), set.count());
        addNumbers(set, 0, count);
        try expectAbout(@floatFromInt(count), set.count());
    }
    addNumbers(set, 50_000, 200_000);
    try expectAbout(200_000, set.count());
}

test "registers of a file with a rank that no element has are refused" {
    var set = try HyperLogLog.init(testing.allocator);
    defer set.deinit(testing.allocator);
    var bytes: HyperLogLog.Registers = @splat(HyperLogLog.rank_max);
    try set.copyFrom(&bytes);
    try testing.expectEqual(std.math.maxInt(u63), set.count());
    bytes[7] += 1;
    try testing.expectError(error.InvalidRegisters, set.copyFrom(&bytes));
    try testing.expectError(error.InvalidRegisters, set.copyFrom(bytes[1..]));
}
