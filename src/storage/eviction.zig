//! Which keys go when a server has more memory than `maxmemory` allows.
//!
//! As in Redis, that is only nearly the key that is of least use: to find the very one would take
//! a look at all of them. A search looks at a few keys of each database, and takes the best of
//! those. A key has its place by chance, and each search goes on where the last one stopped, so in
//! the end it comes to every key. Redis remembers good keys from earlier searches. This looks at
//! more keys each time instead.
//!
//! Allocation: none.

const std = @import("std");
const assert = std.debug.assert;
const Map = @import("key_map.zig").Map;
const Storage = @import("memory.zig").Storage;

const minute_ms = 60_000;

/// The names are those of the setting `maxmemory-policy`.
pub const Policy = enum {
    noeviction,
    @"allkeys-lru",
    @"allkeys-lfu",
    @"allkeys-random",
    @"volatile-lru",
    @"volatile-lfu",
    @"volatile-random",
    @"volatile-ttl",

    /// In any case, as Redis takes it.
    pub fn parse(name: []const u8) ?Policy {
        for (std.enums.values(Policy)) |policy| {
            if (std.ascii.eqlIgnoreCase(name, @tagName(policy))) return policy;
        }
        return null;
    }

    /// What makes a key the one to go.
    const Measure = enum { idle_time, frequency, chance, expiry };

    fn measure(policy: Policy) Measure {
        return switch (policy) {
            .@"allkeys-lru", .@"volatile-lru" => .idle_time,
            .@"allkeys-lfu", .@"volatile-lfu" => .frequency,
            .noeviction, .@"allkeys-random", .@"volatile-random" => .chance,
            .@"volatile-ttl" => .expiry,
        };
    }

    /// Whether only keys that expire some day may go.
    fn isVolatile(policy: Policy) bool {
        return switch (policy) {
            .noeviction, .@"allkeys-lru", .@"allkeys-lfu", .@"allkeys-random" => false,
            .@"volatile-lru", .@"volatile-lfu", .@"volatile-random", .@"volatile-ttl" => true,
        };
    }

    /// Whether the server counts how often keys are used, and does not go by when.
    pub fn countsUses(policy: Policy) bool {
        return policy.measure() == .frequency;
    }
};

/// The settings about it.
pub const Limits = struct {
    /// `maxmemory`. Zero for any number.
    bytes_max: u64 = 0,
    policy: Policy = .noeviction,
    /// `maxmemory-samples`
    samples_count: u32 = 5,
    /// `maxmemory-eviction-tenacity`
    tenacity: u8 = 10,
    /// `lfu-log-factor`: how much more seldom a use counts the more there have been.
    log_factor: u32 = 10,
    /// `lfu-decay-time`: after so many minutes without use the count goes down. Zero for never.
    decay_minutes: u32 = 1,
    /// `replica-ignore-maxmemory`: only what the primary removes goes on a replica.
    is_for_primary_only: bool = true,

    /// For how long at most a command waits for keys to go.
    pub fn timeMaxUs(self: *const Limits) i64 {
        assert(self.tenacity <= 100);
        if (self.tenacity == 100) return std.math.maxInt(i64);
        if (self.tenacity <= 10) return @as(i64, self.tenacity) * 50;
        // Each step above that is 15% longer, up to two minutes
        const factor = std.math.pow(f64, 1.15, @floatFromInt(self.tenacity - 10));
        return @trunc(500 * factor);
    }
};

/// How much a key is used.
pub const Use = struct {
    /// When a command has used it last: tenths of a second since 1970, without the upper bits.
    used_at: u32 = 0,
    /// How often, on a scale that grows ever slower and goes down with time. A new key is not at
    /// zero, so that it does not go at once. It counts only while the policy goes by it.
    frequency: u8 = frequency_new,
    /// The number of the command that has used it last.
    command: u32 = 0,

    const frequency_new = 5;

    pub fn init(now_ms: i64) Use {
        return .{ .used_at = tenths(now_ms) };
    }

    pub fn note(self: *Use, limits: *const Limits, now_ms: i64, random: std.Random) void {
        if (limits.policy.countsUses()) {
            self.frequency = raise(self.frequencyAt(limits, now_ms), limits.log_factor, random);
        }
        self.used_at = tenths(now_ms);
    }

    fn tenths(time_ms: i64) u32 {
        return @truncate(@as(u64, @bitCast(@divFloor(time_ms, 100))));
    }

    /// As if it had been used last so long ago.
    pub fn setIdleTime(self: *Use, idle_ms: i64, now_ms: i64) void {
        assert(idle_ms >= 0);
        self.used_at = tenths(now_ms -| @min(idle_ms, idle_max_ms));
    }

    /// Half of what `used_at` can tell, which is about seven years. More means that somebody has
    /// put the clock back.
    const idle_max_ms = std.math.maxInt(i32) * 100;

    pub fn idleMs(self: *const Use, now_ms: i64) i64 {
        const idle_ms = @as(i64, tenths(now_ms) -% self.used_at) * 100;
        return if (idle_ms <= idle_max_ms) idle_ms else 0;
    }

    pub fn frequencyAt(self: *const Use, limits: *const Limits, now_ms: i64) u8 {
        if (limits.decay_minutes == 0) return self.frequency;
        const minutes = @divFloor(self.idleMs(now_ms), minute_ms);
        return self.frequency -| std.math.lossyCast(u8, @divFloor(minutes, limits.decay_minutes));
    }

    fn raise(frequency: u8, log_factor: u32, random: std.Random) u8 {
        const uses: f64 = @floatFromInt(frequency -| frequency_new);
        const chance = 1 / (uses * @as(f64, @floatFromInt(log_factor)) + 1);
        return frequency +| @intFromBool(random.float(f64) < chance);
    }
};

pub const Candidate = struct { storage: *Storage, key: []const u8 };

/// For each key that Redis looks at, which chooses among those of earlier searches too.
const samples_factor = 3;

/// The key that has to go next. Null if no key may go.
pub fn choose(
    databases: []Storage,
    limits: *const Limits,
    now_ms: i64,
    random: std.Random,
) ?Candidate {
    assert(limits.policy != .noeviction);
    if (limits.policy.measure() == .chance) return chooseAny(databases, limits.policy, random);
    var best: ?Candidate = null;
    var best_score: u64 = 0;
    for (databases) |*storage| {
        var search: Search = .init(&storage.data.map, limits.policy);
        for (0..limits.samples_count *| samples_factor) |_| {
            const place = search.next() orelse break;
            const score = scoreOf(place.value_ptr, limits, now_ms);
            if (best != null and score <= best_score) continue;
            best = .{ .storage = storage, .key = place.key_ptr.* };
            best_score = score;
        }
    }
    return best;
}

/// The highest score goes.
fn scoreOf(place: *const Map.Place, limits: *const Limits, now_ms: i64) u64 {
    const use = &place.slot.use;
    return switch (limits.policy.measure()) {
        .idle_time => @intCast(use.idleMs(now_ms)),
        .frequency => std.math.maxInt(u8) - use.frequencyAt(limits, now_ms),
        .chance => 0,
        .expiry => @intCast(std.math.maxInt(i64) - @max(0, place.slot.value.getExpiration().?)),
    };
}

fn chooseAny(databases: []Storage, policy: Policy, random: std.Random) ?Candidate {
    const first = random.uintLessThan(usize, databases.len);
    for (0..databases.len) |index| {
        const storage = &databases[(first + index) % databases.len];
        const map = &storage.data.map;
        if (map.count() == 0) continue;
        map.search_place = random.uintLessThan(u32, map.places.capacity());
        var search: Search = .init(map, policy);
        const place = search.next() orelse continue;
        return .{ .storage = storage, .key = place.key_ptr.* };
    }
    return null;
}

/// Goes through the keys of a map that may go, once at most.
const Search = struct {
    map: *Map,
    is_volatile: bool,
    /// How many places it still has to look at.
    places_left: u32,

    fn init(map: *Map, policy: Policy) Search {
        const is_volatile = policy.isVolatile();
        const has_any = if (is_volatile) map.expiring_count > 0 else map.count() > 0;
        return .{
            .map = map,
            .is_volatile = is_volatile,
            .places_left = if (has_any) map.places.capacity() else 0,
        };
    }

    fn next(self: *Search) ?Map.Places.Entry {
        var it = self.map.places.iterator();
        it.index = self.map.search_place;
        while (self.places_left > 0) {
            const start = it.index;
            const found = it.next();
            const end = if (found == null) self.map.places.capacity() else it.index;
            self.places_left -|= @max(1, end -| start);
            self.map.search_place = if (found == null) 0 else end;
            it.index = self.map.search_place;
            const place = found orelse continue;
            if (!self.is_volatile) return place;
            if (place.value_ptr.expires_at_ms == Map.never) continue;
            // A hash may have fields that expire, and stay itself
            if (place.value_ptr.slot.value.getExpiration() != null) return place;
        }
        return null;
    }
};

test "uses count ever less, and less with time" {
    var source: std.Random.DefaultPrng = .init(7);
    const random = source.random();
    const limits: Limits = .{ .policy = .@"allkeys-lfu" };
    var now_ms: i64 = 1_800_000_000_000;
    var use: Use = .init(now_ms);
    use.note(&limits, now_ms, random);
    try std.testing.expectEqual(6, use.frequency);
    // About what the table in redis.conf says for the factor 10
    for ([_]struct { u32, u8, u8 }{
        .{ 100, 6, 14 }, .{ 900, 12, 28 }, .{ 99_000, 120, 175 }, .{ 900_000, 255, 255 },
    }) |step| {
        for (0..step[0]) |_| use.note(&limits, now_ms, random);
        try std.testing.expect(use.frequency >= step[1] and use.frequency <= step[2]);
    }
    now_ms += 10 * minute_ms;
    try std.testing.expectEqual(245, use.frequencyAt(&limits, now_ms));
    use.note(&limits, now_ms, random);
    try std.testing.expect(use.frequency == 245 or use.frequency == 246);
    now_ms += 1000 * minute_ms;
    try std.testing.expectEqual(0, use.frequencyAt(&limits, now_ms));
    const steady: Limits = .{ .policy = .@"allkeys-lfu", .decay_minutes = 0 };
    try std.testing.expectEqual(use.frequency, use.frequencyAt(&steady, now_ms));
}

test "the time since the last use, also when the clock goes back" {
    const limits: Limits = .{};
    const now_ms: i64 = 1_800_000_000_000;
    var use: Use = .{};
    use.note(&limits, now_ms, undefined); // By chance only if it counts
    try std.testing.expectEqual(5000, use.idleMs(now_ms + 5000));
    try std.testing.expectEqual(0, use.idleMs(now_ms - 5000));
    use.setIdleTime(60_000, now_ms);
    try std.testing.expectEqual(60_000, use.idleMs(now_ms));
    use.setIdleTime(std.math.maxInt(i64), now_ms);
    try std.testing.expectEqual(Use.idle_max_ms, use.idleMs(now_ms));
}
