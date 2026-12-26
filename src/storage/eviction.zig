const std = @import("std");
const Config = @import("config.zig").Config;
const time_source = @import("../utils/clock.zig");

/// Eviction policy types
pub const EvictionPolicy = enum {
    noeviction,
    allkeys_lru,
    volatile_lru,
    allkeys_lfu,
    volatile_lfu,
    allkeys_random,
    volatile_random,
    volatile_ttl,

    /// Parse policy string from config (case-insensitive)
    pub fn parse(policy_str: []const u8) ?EvictionPolicy {
        if (std.ascii.eqlIgnoreCase(policy_str, "noeviction")) return .noeviction;
        if (std.ascii.eqlIgnoreCase(policy_str, "allkeys-lru")) return .allkeys_lru;
        if (std.ascii.eqlIgnoreCase(policy_str, "volatile-lru")) return .volatile_lru;
        if (std.ascii.eqlIgnoreCase(policy_str, "allkeys-lfu")) return .allkeys_lfu;
        if (std.ascii.eqlIgnoreCase(policy_str, "volatile-lfu")) return .volatile_lfu;
        if (std.ascii.eqlIgnoreCase(policy_str, "allkeys-random")) return .allkeys_random;
        if (std.ascii.eqlIgnoreCase(policy_str, "volatile-random")) return .volatile_random;
        if (std.ascii.eqlIgnoreCase(policy_str, "volatile-ttl")) return .volatile_ttl;
        return null;
    }
};

/// LRU Clock for tracking key access times
/// Uses 24-bit global counter updated on every access
/// This approximates Redis's LRU implementation
pub const LRUClock = struct {
    /// Global LRU clock (24-bit counter, wraps at 16777216)
    clock: std.atomic.Value(u32),

    /// Last access times for each key (24-bit snapshot of clock)
    last_access: std.StringHashMap(u32),

    allocator: std.mem.Allocator,

    const MAX_CLOCK: u32 = 1 << 24; // 16777216

    pub fn init(allocator: std.mem.Allocator) LRUClock {
        return LRUClock{
            .clock = std.atomic.Value(u32).init(0),
            .last_access = std.StringHashMap(u32).init(allocator),
            .allocator = allocator,
        };
    }

    pub fn deinit(self: *LRUClock) void {
        var it = self.last_access.keyIterator();
        while (it.next()) |key_ptr| {
            self.allocator.free(key_ptr.*);
        }
        self.last_access.deinit();
    }

    /// Get current LRU clock value
    pub fn getClock(self: *const LRUClock) u32 {
        return self.clock.load(.monotonic) & (MAX_CLOCK - 1); // Mask to 24 bits
    }

    /// Tick the LRU clock (called periodically or on every command)
    pub fn tick(self: *LRUClock) void {
        const current = self.clock.load(.monotonic);
        _ = self.clock.cmpxchgWeak(current, (current + 1) & (MAX_CLOCK - 1), .monotonic, .monotonic);
    }

    /// Record access time for a key.
    /// Stores an owned copy of `key` so callers may pass request-scoped
    /// slices without risking a dangling pointer in `last_access`.
    pub fn touch(self: *LRUClock, key: []const u8) !void {
        const current_clock = self.getClock();
        const entry = try self.last_access.getOrPut(key);
        if (!entry.found_existing) {
            entry.key_ptr.* = try self.allocator.dupe(u8, key);
        }
        entry.value_ptr.* = current_clock;
    }

    /// Get idle time for a key (time since last access)
    /// Returns null if key not tracked
    pub fn getIdleTime(self: *const LRUClock, key: []const u8) ?u32 {
        const last_access_time = self.last_access.get(key) orelse return null;
        const current_clock = self.getClock();

        // Handle wrap-around
        if (current_clock >= last_access_time) {
            return current_clock - last_access_time;
        } else {
            return (MAX_CLOCK + current_clock) - last_access_time;
        }
    }

    /// Forget all keys.
    pub fn clear(self: *LRUClock) void {
        var it = self.last_access.keyIterator();
        while (it.next()) |key_ptr| self.allocator.free(key_ptr.*);
        self.last_access.clearRetainingCapacity();
    }

    /// Remove key from access tracking, freeing the owned key copy made by `touch`.
    pub fn remove(self: *LRUClock, key: []const u8) void {
        if (self.last_access.fetchRemove(key)) |kv| {
            self.allocator.free(kv.key);
        }
    }
};

/// LFU Counter for tracking key access frequency
/// Uses logarithmic counter with probabilistic increment (Morris counter)
/// This approximates Redis's LFU implementation
pub const LFUCounter = struct {
    /// Access counters for each key (8-bit logarithmic counter)
    counters: std.StringHashMap(u8),

    allocator: std.mem.Allocator,
    prng: std.Random.DefaultPrng,

    /// Seeds the PRNG from the wall clock; tests use `initWithSeed` for reproducibility.
    pub fn init(allocator: std.mem.Allocator, io: std.Io) LFUCounter {
        return initWithSeed(allocator, @bitCast(time_source.unix_s(io)));
    }

    /// Deterministic variant: the same seed and increment stream give the same counters.
    pub fn initWithSeed(allocator: std.mem.Allocator, seed: u64) LFUCounter {
        return LFUCounter{
            .counters = std.StringHashMap(u8).init(allocator),
            .allocator = allocator,
            .prng = std.Random.DefaultPrng.init(seed),
        };
    }

    pub fn deinit(self: *LFUCounter) void {
        self.counters.deinit();
    }

    /// Increment counter for a key (logarithmic/probabilistic)
    /// Uses Morris counter: higher values increment with lower probability
    /// Default uses log-factor 10 (backward compatibility)
    pub fn increment(self: *LFUCounter, key: []const u8) !void {
        return try self.incrementWithLogFactor(key, 10);
    }

    /// Increment counter using configurable LFU log-factor
    /// Formula: p = 1.0 / (2^log_factor * counter + 1)
    /// log_factor: typically 0-255; higher values make increments rarer
    pub fn incrementWithLogFactor(self: *LFUCounter, key: []const u8, log_factor: u8) !void {
        const current = self.counters.get(key) orelse 0;
        if (current < 255) {
            const rand = self.prng.random();

            // Redis formula: p = 1.0 / (2^lfu_log_factor * counter + 1)
            // For safety, cap base_val calculation to avoid overflow
            const base_val: f64 = if (log_factor < 30)
                @as(f64, @floatFromInt(@as(u32, 1) << @as(u5, @intCast(log_factor))))
            else
                std.math.floatMax(f64); // Cap at very large value for log_factor >= 30

            const threshold = 1.0 / (base_val * @as(f64, @floatFromInt(current)) + 1.0);

            if (rand.float(f64) < threshold) {
                try self.counters.put(key, current + 1);
            }
        }
    }

    /// Get frequency counter for a key
    /// Returns 0 if key not tracked
    pub fn getCounter(self: *const LFUCounter, key: []const u8) u8 {
        return self.counters.get(key) orelse 0;
    }

    /// Forget all keys.
    pub fn clear(self: *LFUCounter) void {
        self.counters.clearRetainingCapacity();
    }

    /// Remove key from frequency tracking
    pub fn remove(self: *LFUCounter, key: []const u8) void {
        _ = self.counters.remove(key);
    }
};

/// Commands that grow memory and should trigger eviction
const WRITE_COMMANDS = std.StaticStringMap(void).initComptime(.{
    .{"SET"},            .{"SETNX"},          .{"SETEX"},          .{"PSETEX"},
    .{"MSET"},           .{"MSETNX"},         .{"MSETEX"},         .{"APPEND"},
    .{"INCR"},           .{"DECR"},           .{"INCRBY"},         .{"DECRBY"},
    .{"INCRBYFLOAT"},    .{"LPUSH"},          .{"RPUSH"},          .{"LPUSHX"},
    .{"RPUSHX"},         .{"LINSERT"},        .{"LSET"},           .{"LMPOP"},
    .{"SADD"},           .{"SINTERSTORE"},    .{"SUNIONSTORE"},    .{"SDIFFSTORE"},
    .{"ZADD"},           .{"ZINCRBY"},        .{"ZINTERSTORE"},    .{"ZUNIONSTORE"},
    .{"ZDIFFSTORE"},     .{"ZRANGESTORE"},    .{"ZMPOP"},          .{"HSET"},
    .{"HSETNX"},         .{"HMSET"},          .{"HINCRBY"},        .{"HINCRBYFLOAT"},
    .{"HSETEX"},         .{"XADD"},           .{"XSETID"},         .{"PFADD"},
    .{"PFMERGE"},        .{"GEOADD"},         .{"JSON.SET"},       .{"JSON.MSET"},
    .{"JSON.NUMINCRBY"}, .{"JSON.NUMMULTBY"}, .{"JSON.STRAPPEND"}, .{"JSON.ARRAPPEND"},
    .{"JSON.ARRINSERT"}, .{"TS.ADD"},         .{"TS.MADD"},        .{"TS.INCRBY"},
    .{"TS.DECRBY"},      .{"TS.CREATE"},      .{"BF.RESERVE"},     .{"BF.ADD"},
    .{"BF.MADD"},        .{"BF.INSERT"},      .{"BF.LOADCHUNK"},   .{"CF.RESERVE"},
    .{"CF.ADD"},         .{"CF.ADDNX"},       .{"CF.INSERT"},      .{"CF.INSERTNX"},
    .{"CF.LOADCHUNK"},   .{"CMS.INITBYDIM"},  .{"CMS.INITBYPROB"}, .{"CMS.INCRBY"},
    .{"CMS.MERGE"},      .{"TOPK.RESERVE"},   .{"TOPK.ADD"},       .{"TOPK.INCRBY"},
    .{"TDIGEST.CREATE"}, .{"TDIGEST.ADD"},    .{"TDIGEST.MERGE"},  .{"VADD"},
});

/// Check if a command grows memory and should trigger eviction check
pub fn isMemoryGrowingCommand(command: []const u8) bool {
    // Normalize to uppercase for comparison
    var upper_buf: [64]u8 = undefined;
    if (command.len > upper_buf.len) return false;

    const upper = std.ascii.upperString(&upper_buf, command);
    return WRITE_COMMANDS.has(upper);
}

test "eviction - policy parsing" {
    try std.testing.expectEqual(EvictionPolicy.noeviction, EvictionPolicy.parse("noeviction"));
    try std.testing.expectEqual(EvictionPolicy.allkeys_lru, EvictionPolicy.parse("allkeys-lru"));
    try std.testing.expectEqual(EvictionPolicy.allkeys_lru, EvictionPolicy.parse("ALLKEYS-LRU")); // case insensitive
    try std.testing.expectEqual(EvictionPolicy.volatile_ttl, EvictionPolicy.parse("volatile-ttl"));
    try std.testing.expectEqual(null, EvictionPolicy.parse("invalid-policy"));
}

test "eviction - LRU clock basic operations" {
    var clock = LRUClock.init(std.testing.allocator);
    defer clock.deinit();

    // Initial clock should be 0
    try std.testing.expectEqual(@as(u32, 0), clock.getClock());

    // Tick should increment
    clock.tick();
    try std.testing.expectEqual(@as(u32, 1), clock.getClock());

    // Touch should record access time
    try clock.touch("key1");
    try std.testing.expect(clock.last_access.contains("key1"));
    try std.testing.expectEqual(@as(u32, 1), clock.last_access.get("key1").?);

    // Idle time should be 0 immediately after touch
    try std.testing.expectEqual(@as(u32, 0), clock.getIdleTime("key1").?);

    // After ticking, idle time should increase
    clock.tick();
    clock.tick();
    try std.testing.expectEqual(@as(u32, 2), clock.getIdleTime("key1").?);
}

test "eviction - LRU clock wrapping" {
    var clock = LRUClock.init(std.testing.allocator);
    defer clock.deinit();

    // Set clock near max
    const near_max = LRUClock.MAX_CLOCK - 5;
    _ = clock.clock.store(near_max, .monotonic);

    try clock.touch("key1");
    try std.testing.expectEqual(near_max, clock.last_access.get("key1").?);

    // Tick past wrap point
    for (0..10) |_| {
        clock.tick();
    }

    // Clock should have wrapped
    const current = clock.getClock();
    try std.testing.expect(current < near_max);

    // Idle time should still calculate correctly across wrap
    const idle = clock.getIdleTime("key1").?;
    try std.testing.expectEqual(@as(u32, 10), idle);
}

test "eviction - memory growing commands" {
    try std.testing.expect(isMemoryGrowingCommand("SET"));
    try std.testing.expect(isMemoryGrowingCommand("set")); // case insensitive
    try std.testing.expect(isMemoryGrowingCommand("LPUSH"));
    try std.testing.expect(isMemoryGrowingCommand("SADD"));
    try std.testing.expect(isMemoryGrowingCommand("ZADD"));
    try std.testing.expect(isMemoryGrowingCommand("HSET"));

    // Commands that DON'T grow memory
    try std.testing.expect(!isMemoryGrowingCommand("GET"));
    try std.testing.expect(!isMemoryGrowingCommand("DEL"));
    try std.testing.expect(!isMemoryGrowingCommand("EXPIRE"));
    try std.testing.expect(!isMemoryGrowingCommand("TTL"));
    try std.testing.expect(!isMemoryGrowingCommand("PING"));
}

test "eviction - remove key from tracking" {
    var clock = LRUClock.init(std.testing.allocator);
    defer clock.deinit();

    try clock.touch("key1");
    try std.testing.expect(clock.last_access.contains("key1"));

    clock.remove("key1");
    try std.testing.expect(!clock.last_access.contains("key1"));
    try std.testing.expectEqual(null, clock.getIdleTime("key1"));
}

test "eviction - touch stores an owned key copy independent of caller's buffer" {
    var clock = LRUClock.init(std.testing.allocator);
    defer clock.deinit();

    // Simulate a request-scoped buffer that gets freed/reused after touch() returns.
    var key_buf = try std.testing.allocator.dupe(u8, "request-scoped-key");
    try clock.touch(key_buf);
    std.testing.allocator.free(key_buf);
    key_buf = &.{};

    // The clock must still resolve the key correctly from its own owned copy.
    try std.testing.expect(clock.last_access.contains("request-scoped-key"));
    try std.testing.expectEqual(@as(u32, 0), clock.getIdleTime("request-scoped-key").?);
}

test "eviction - touching the same key twice does not leak the first owned copy" {
    var clock = LRUClock.init(std.testing.allocator);
    defer clock.deinit();

    // Repeated touches on the same key must reuse (not leak) the owned copy.
    // std.testing.allocator fails the test on any leak.
    try clock.touch("key1");
    clock.tick();
    try clock.touch("key1");
    clock.tick();
    try clock.touch("key1");

    try std.testing.expectEqual(@as(usize, 1), clock.last_access.count());
    try std.testing.expectEqual(@as(u32, 0), clock.getIdleTime("key1").?);
}

test "eviction - LFU counter basic operations" {
    var counter = LFUCounter.initWithSeed(std.testing.allocator, 1);
    defer counter.deinit();

    // Initial counter should be 0
    try std.testing.expectEqual(@as(u8, 0), counter.getCounter("key1"));

    // At counter 0 the increment probability is 1.0, so the first increment always lands.
    try counter.incrementWithLogFactor("key1", 0);
    const count1 = counter.getCounter("key1");
    try std.testing.expectEqual(@as(u8, 1), count1);

    // With log-factor 0, p = 1 / (counter + 1): 100 increments reach several steps.
    for (0..100) |_| {
        try counter.incrementWithLogFactor("key1", 0);
    }
    const count2 = counter.getCounter("key1");
    try std.testing.expect(count2 > count1);
    try std.testing.expect(count2 < 100);
}

test "eviction - LFU default log-factor makes the second increment rare" {
    var counter = LFUCounter.initWithSeed(std.testing.allocator, 1);
    defer counter.deinit();

    // Default log-factor 10: p(0 -> 1) = 1.0, p(1 -> 2) = 1 / 1025.
    try counter.increment("key1");
    try std.testing.expectEqual(@as(u8, 1), counter.getCounter("key1"));
    for (0..20) |_| try counter.increment("key1");
    try std.testing.expectEqual(@as(u8, 1), counter.getCounter("key1"));
}

test "eviction - LFU counter removal" {
    var counter = LFUCounter.initWithSeed(std.testing.allocator, 1);
    defer counter.deinit();

    try counter.increment("key1");
    try std.testing.expect(counter.counters.contains("key1"));

    counter.remove("key1");
    try std.testing.expect(!counter.counters.contains("key1"));
    try std.testing.expectEqual(@as(u8, 0), counter.getCounter("key1"));
}

test "eviction - LFU probabilistic increment" {
    var counter = LFUCounter.initWithSeed(std.testing.allocator, 1);
    defer counter.deinit();

    // Low counter should increment frequently
    for (0..10) |_| {
        try counter.increment("low_freq");
    }
    const low_count = counter.getCounter("low_freq");
    try std.testing.expect(low_count > 0);

    // Manually set high counter
    try counter.counters.put("high_freq", 200);

    // High counter should increment rarely
    const before = counter.getCounter("high_freq");
    for (0..10) |_| {
        try counter.increment("high_freq");
    }
    const after = counter.getCounter("high_freq");

    // High counter should increment less than low counter did
    try std.testing.expect((after - before) < low_count);
}

test "eviction - LFU with configurable log-factor (low factor = more frequent increments)" {
    var counter = LFUCounter.initWithSeed(std.testing.allocator, 1);
    defer counter.deinit();

    // Log factor 0: p = 1.0 / (2^0 * counter + 1) = 1.0 / (counter + 1)
    // With counter=0, p=1.0 (always increments)
    for (0..50) |_| {
        try counter.incrementWithLogFactor("low_factor", 0);
    }
    const low_factor_count = counter.getCounter("low_factor");
    try std.testing.expect(low_factor_count > 5); // Should increment frequently
}

test "eviction - LFU with configurable log-factor (high factor = rare increments)" {
    var counter = LFUCounter.initWithSeed(std.testing.allocator, 1);
    defer counter.deinit();

    // Set counter to 50
    try counter.counters.put("high_factor", 50);

    // Log factor 16: p = 1.0 / (2^16 * 50 + 1) = 1.0 / (3276800 + 1) ≈ 0.0000003
    // Increments should be extremely rare
    const before = counter.getCounter("high_factor");
    for (0..50) |_| {
        try counter.incrementWithLogFactor("high_factor", 16);
    }
    const after = counter.getCounter("high_factor");

    // With such a high factor, increment should be very unlikely
    try std.testing.expectEqual(before, after);
}
