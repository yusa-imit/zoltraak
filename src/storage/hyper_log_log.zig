//! About how many different elements there were, wrong by about 1%, in 16 KB.
//!
//! 14 bits of the hash of an element choose a register. It keeps the highest rank of its elements,
//! which is one more than the number of zeros that the other 50 bits of the hash end in. Half of
//! all elements have the rank 1, a quarter has 2, and so on, so a high one speaks of many.
//!
//! In Redis it is a string (`redis_registers.zig`), and the same elements make the same registers.
//!
//! Allocation: the registers are on their own, because the values of all types would take 16 KB
//! if a `Value` had them in it.

const std = @import("std");
const assert = std.debug.assert;
const Allocator = std.mem.Allocator;
const byte_lanes = @import("../utils/byte_lanes.zig");

pub const HyperLogLog = struct {
    /// Those of a `Block`.
    registers: *Registers,
    hash: Hash = .redis,

    pub const Registers = [registers_count]u8;
    pub const registers_count = 1 << 14;

    pub const Block = struct {
        registers: Registers = @splat(0),
        /// What `count` has said last, until something changes.
        counted: ?u64 = null,
    };

    /// What has chosen the registers. An element that came before is known again only by the same.
    pub const Hash = enum(u8) {
        /// MurmurHash64A with the seed of Redis.
        redis = 0,
        /// The same with another seed: that of versions up to 0.3.0. A value of theirs keeps it.
        old = 1,

        fn of(self: Hash, element: []const u8) u64 {
            const Murmur = std.hash.Murmur2_64;
            return switch (self) {
                .redis => Murmur.hashWithSeed(element, 0xadc83b19),
                .old => Murmur.hash(element),
            };
        }
    };

    const hash_bits_rest = 64 - 14;
    pub const rank_max = hash_bits_rest + 1;

    pub fn init(gpa: Allocator) !HyperLogLog {
        const new = try gpa.create(Block);
        new.* = .{};
        return .{ .registers = &new.registers };
    }

    pub fn deinit(self: *HyperLogLog, gpa: Allocator) void {
        gpa.destroy(self.block());
        self.* = undefined;
    }

    fn block(self: HyperLogLog) *Block {
        return @alignCast(@fieldParentPtr("registers", self.registers));
    }

    pub fn clone(self: HyperLogLog, gpa: Allocator) !HyperLogLog {
        const new = try gpa.create(Block);
        new.* = self.block().*;
        return .{ .registers = &new.registers, .hash = self.hash };
    }

    /// Take over registers from a file.
    pub fn copyFrom(self: HyperLogLog, bytes: []const u8) error{InvalidRegisters}!void {
        if (bytes.len != registers_count) return error.InvalidRegisters;
        for (bytes) |rank| if (rank > rank_max) return error.InvalidRegisters;
        @memcpy(self.registers, bytes);
        self.block().counted = null;
    }

    /// Versions up to 0.2.14 counted the zeros at the wrong end, where nearly every element has a
    /// rank of about 37. All that such registers say is whether they had an element.
    pub fn repair(self: HyperLogLog) void {
        for (self.registers) |*rank| rank.* = @min(rank.*, 1);
        self.block().counted = null;
    }

    /// Returns whether that changed a register.
    pub fn add(self: HyperLogLog, element: []const u8) bool {
        const hash = self.hash.of(element);
        const register = &self.registers[@as(u14, @truncate(hash))];
        const rank = @ctz(hash >> 14 | 1 << hash_bits_rest) + 1;
        assert(rank <= rank_max);
        if (rank <= register.*) return false;
        register.* = rank;
        self.block().counted = null;
        return true;
    }

    /// Add the elements of another one. If that has another hash, those that are in both count
    /// twice.
    pub fn merge(self: *HyperLogLog, other: HyperLogLog) void {
        const is_empty = byte_lanes.findOther(self.registers, 0) == null;
        if (is_empty) self.hash = other.hash;
        byte_lanes.combine(.max, self.registers, other.registers);
        self.block().counted = null;
    }

    pub fn count(self: HyperLogLog) u64 {
        const counted = self.block().counted orelse self.countRegisters();
        self.block().counted = counted;
        return counted;
    }

    fn countRegisters(self: HyperLogLog) u64 {
        var ranks_count: [rank_max + 1]f64 = @splat(0);
        for (self.registers) |rank| ranks_count[rank] += 1;
        const from_ranks = countFromRanks(&ranks_count);
        // A file may hold registers that mean infinitely many
        return std.math.lossyCast(u63, @round(switch (self.hash) {
            .redis => from_ranks,
            .old => countFromEmpty(ranks_count[0], from_ranks) orelse from_ranks,
        }));
    }

    /// After `repair` the ranks say nothing. The number of empty registers tells just as well how
    /// many elements there are, as long as there are few of them.
    fn countFromEmpty(empty: f64, from_ranks: f64) ?f64 {
        const all: f64 = registers_count;
        if (empty == 0) return null;
        const from_empty = all * @log(all / empty);
        // Later both are far apart only if there was a repair
        const is_repaired = empty >= 16 and from_empty > 1.25 * from_ranks;
        return if (from_empty <= 2 * all or is_repaired) from_empty else null;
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
    assert(x >= 0 and x <= 1);
    if (x == 1) return std.math.inf(f64);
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

test "a count that was kept is right after each change" {
    const gpa = testing.allocator;
    var random_state: std.Random.DefaultPrng = .init(testing.random_seed);
    const random = random_state.random();
    var set = try HyperLogLog.init(gpa);
    defer set.deinit(gpa);
    var other = try HyperLogLog.init(gpa);
    defer other.deinit(gpa);
    for (0..300) |_| {
        const start = random.uintLessThan(usize, 100_000);
        switch (random.uintLessThan(u8, 4)) {
            0 => addNumbers(set, start, start + random.uintLessThan(usize, 500)),
            1 => addNumbers(other, start, start + random.uintLessThan(usize, 500)),
            2 => set.merge(other),
            else => try set.copyFrom(other.registers),
        }
        try testing.expectEqual(set.countRegisters(), set.count());
        try testing.expectEqual(set.countRegisters(), set.count());
        var copy = try set.clone(gpa);
        defer copy.deinit(gpa);
        _ = copy.add("something else");
        try testing.expectEqual(copy.countRegisters(), copy.count());
    }
}

test "after a repair the count is right, and stays right when the elements come again" {
    var set = try HyperLogLog.init(testing.allocator);
    defer set.deinit(testing.allocator);
    set.hash = .old;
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

test "the hash of Redis, and the one from before" {
    const gpa = testing.allocator;
    var set = try HyperLogLog.init(gpa);
    defer set.deinit(gpa);
    // PFADD k a in Redis 7.0 puts a 1 into this register
    try testing.expect(set.add("a"));
    try testing.expectEqual(12_711, std.mem.findNone(u8, set.registers, "\x00"));
    var old = try HyperLogLog.init(gpa);
    defer old.deinit(gpa);
    old.hash = .old;
    addNumbers(old, 0, 10_000);
    var copy = try HyperLogLog.init(gpa);
    defer copy.deinit(gpa);
    copy.merge(old);
    addNumbers(copy, 0, 10_000);
    try testing.expectEqual(old.count(), copy.count());
    // It counts those twice that were there with both, and does not lose any
    set.merge(old);
    addNumbers(set, 0, 10_000);
    try expectAbout(20_000, set.count());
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
