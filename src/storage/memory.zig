const std = @import("std");
const numbers = @import("../utils/numbers.zig");
const assert = std.debug.assert;
const config_mod = @import("config.zig");
const blocking_mod = @import("blocking.zig");
const slowlog_mod = @import("slowlog.zig");
const latency_mod = @import("latency.zig");
const heavykeeper_mod = @import("heavykeeper.zig");
const cluster_mod = @import("cluster.zig");
const sentinel_mod = @import("sentinel.zig");
const json_value_mod = @import("json_value.zig");
const search_mod = @import("search.zig");
const timeseries_mod = @import("timeseries.zig");
const bloom_mod = @import("bloom.zig");
const cuckoo_mod = @import("cuckoo.zig");
const cms_mod = @import("cms.zig");
const topk_mod = @import("topk.zig");
const tdigest_mod = @import("tdigest.zig");
const vector_mod = @import("vector.zig");
const notifications_mod = @import("notifications.zig");
const pubsub_mod = @import("pubsub.zig");
const lazyfree_mod = @import("lazyfree.zig");
const defrag_mod = @import("defrag.zig");
const tls_config_mod = @import("tls_config.zig");
const modules_mod = @import("modules.zig");
const ListElements = @import("list_elements.zig").ListElements;
const ListEnd = @import("list_elements.zig").End;
const SetMembers = @import("set_members.zig").SetMembers;
const SortedMembers = @import("sorted_members.zig").SortedMembers;
const Stream = @import("stream.zig").Stream;
const tracking = @import("tracking.zig");
const clock = @import("../utils/clock.zig");
const ListWriter = @import("../utils/list_writer.zig").ListWriter;

pub const Config = config_mod.Config;
pub const TlsConfig = tls_config_mod.TlsConfig;
pub const BlockingQueue = blocking_mod.BlockingQueue;
const CommandTurn = @import("command_turn.zig").CommandTurn;
const HashFields = @import("hash_fields.zig").HashFields;
pub const HyperLogLog = @import("hyper_log_log.zig").HyperLogLog;
const value_codec = @import("value_codec.zig");
const KeyMap = @import("key_map.zig").KeyMap;
const Map = @import("key_map.zig").Map;
const ServerState = @import("server_state.zig").ServerState;
pub const BlockedClient = blocking_mod.BlockedClient;
pub const BlockedXreadgroupClient = blocking_mod.BlockedXreadgroupClient;
pub const SlowLog = slowlog_mod.SlowLog;
pub const LatencyMonitor = latency_mod.LatencyMonitor;
pub const ClusterState = cluster_mod.ClusterState;
pub const SentinelState = sentinel_mod.SentinelState;
pub const SearchStore = search_mod.SearchStore;
pub const TimeSeriesValue = timeseries_mod.TimeSeriesValue;
pub const BloomFilterValue = bloom_mod.BloomFilterValue;
pub const CuckooFilterValue = cuckoo_mod.CuckooFilterValue;
pub const CountMinSketchValue = cms_mod.CountMinSketchValue;
pub const TopKValue = topk_mod.TopKValue;
pub const TDigestValue = tdigest_mod.TDigestValue;
pub const VectorSetValue = vector_mod.VectorSetValue;
pub const LazyFreeTask = lazyfree_mod.LazyFreeTask;
pub const DefragTask = defrag_mod.DefragTask;
pub const ModuleStore = modules_mod.ModuleStore;

/// Per-command call statistics tracked for INFO commandstats
pub const CommandStatEntry = struct {
    calls: u64 = 0,
    usec: u64 = 0,
    rejected_calls: u64 = 0,
    failed_calls: u64 = 0,
};

pub const CommandStatSnapshot = struct { name: []const u8, entry: CommandStatEntry };
pub const ErrorStatSnapshot = struct { error_type: []const u8, count: u64 };

/// Range unit for BITPOS command (Redis 7.0.0+)
pub const RangeUnit = enum {
    byte, // Default: start/end are byte indices
    bit, // Redis 7.0+: start/end are bit indices
};

/// Type of value stored in the key-value store
pub const ValueType = enum {
    string,
    list,
    set,
    hash,
    sorted_set,
    stream,
    hyperloglog,
    json,
    timeseries,
    bloom,
    cuckoo,
    count_min_sketch,
    top_k,
    t_digest,
    vector_set,
};

/// Value stored in the key-value store with optional expiration
/// Tagged union supporting multiple Redis data types
///
/// The database keeps one for each key, so what is large in it has to be allocated on its own.
pub const Value = union(ValueType) {
    string: StringValue,
    list: ListValue,
    set: SetValue,
    hash: HashValue,
    sorted_set: SortedSetValue,
    stream: StreamValue,
    hyperloglog: HyperLogLogValue,
    json: JsonValue,
    timeseries: TimeSeriesValue,
    bloom: BloomFilterValue,
    cuckoo: CuckooFilterValue,
    count_min_sketch: CountMinSketchValue,
    top_k: TopKValue,
    t_digest: TDigestValue,
    vector_set: VectorSetValue,

    pub const StringValue = struct {
        data: []u8,
        expires_at: ?i64,

        pub fn deinit(self: *StringValue, allocator: std.mem.Allocator) void {
            allocator.free(self.data);
        }

        /// Make it longer, with zeros at the end, or shorter.
        pub fn resize(self: *StringValue, allocator: std.mem.Allocator, len: usize) !void {
            const len_before = self.data.len;
            self.data = try allocator.realloc(self.data, len);
            if (len > len_before) @memset(self.data[len_before..], 0);
        }
    };

    /// A list that is a value of a database has an element.
    pub const ListValue = struct {
        data: ListElements,
        expires_at: ?i64,

        pub fn deinit(self: *ListValue, allocator: std.mem.Allocator) void {
            self.data.deinit(allocator);
        }
    };

    /// A set that is a value of a database has a member.
    pub const SetValue = struct {
        data: SetMembers,
        expires_at: ?i64,

        pub fn deinit(self: *SetValue, allocator: std.mem.Allocator) void {
            self.data.deinit(allocator);
        }
    };

    /// A hash that is a value of a database has a field.
    pub const HashValue = struct {
        data: HashFields,
        expires_at: ?i64, // Key-level expiration

        /// The fields know their allocator.
        pub fn deinit(self: *HashValue, _: std.mem.Allocator) void {
            self.data.deinit();
        }
    };

    /// A sorted set that is a value of a database has a member.
    pub const SortedSetValue = struct {
        data: SortedMembers,
        expires_at: ?i64,

        pub fn deinit(self: *SortedSetValue, allocator: std.mem.Allocator) void {
            self.data.deinit(allocator);
        }
    };

    pub const StreamValue = struct {
        data: Stream,
        expires_at: ?i64,

        pub fn deinit(self: *StreamValue, allocator: std.mem.Allocator) void {
            self.data.deinit(allocator);
        }
    };

    pub const HyperLogLogValue = struct {
        data: HyperLogLog,
        expires_at: ?i64,

        pub fn deinit(self: *HyperLogLogValue, allocator: std.mem.Allocator) void {
            self.data.deinit(allocator);
        }
    };

    /// JSON value with optional expiration
    pub const JsonValue = struct {
        root: *json_value_mod.JsonNode,
        expires_at: ?i64,
        allocator: std.mem.Allocator,

        pub fn deinit(self: *JsonValue, _: std.mem.Allocator) void {
            self.root.deinit(self.allocator);
            self.allocator.destroy(self.root);
        }
    };

    /// Deinitialize value and free all associated memory
    pub fn deinit(self: *Value, allocator: std.mem.Allocator) void {
        switch (self.*) {
            .string => |*s| s.deinit(allocator),
            .list => |*l| l.deinit(allocator),
            .set => |*s| s.deinit(allocator),
            .hash => |*h| h.deinit(allocator),
            .sorted_set => |*z| z.deinit(allocator),
            .stream => |*st| st.deinit(allocator),
            .hyperloglog => |*hll| hll.deinit(allocator),
            .json => |*j| j.deinit(allocator),
            .timeseries => |*ts| ts.deinit(),
            .bloom => |*b| b.deinit(),
            .cuckoo => |*c| c.deinit(),
            .count_min_sketch => |*cms| cms.deinit(),
            .top_k => |*tk| tk.deinit(),
            .t_digest => |*td| td.deinit(),
            .vector_set => |*vs| vs.deinit(),
        }
    }

    /// When the key expires, in Unix milliseconds, or null if it does not.
    pub fn getExpiration(self: Value) ?i64 {
        return switch (self) {
            inline else => |value| value.expires_at,
        };
    }

    pub fn setExpiration(self: *Value, expires_at: ?i64) void {
        switch (self.*) {
            inline else => |*value| value.expires_at = expires_at,
        }
    }

    /// When the value or the first of its fields expires, or a time before that. Null if nothing
    /// of it does.
    pub fn firstExpiration(self: *const Value) ?i64 {
        const fields_ms = if (self.* == .hash) self.hash.data.expires_from_ms else null;
        const value_ms = self.getExpiration() orelse return fields_ms;
        return @min(value_ms, fields_ms orelse return value_ms);
    }

    /// Whether the value has expired as a whole, or as a hash that has no field left.
    pub fn isExpired(self: *const Value, now: i64) bool {
        if (self.getExpiration()) |expires_at| if (expires_at <= now) return true;
        return self.* == .hash and self.hash.data.count(now) == 0;
    }
};

comptime {
    assert(@sizeOf(Value) <= 208);
}

/// HotkeyTracker tracks frequently accessed keys for monitoring
/// Phase 1: State management infrastructure (complete)
/// Phase 2: HeavyKeeper probabilistic top-K tracking (current)
pub const HotkeyTracker = struct {
    allocator: std.mem.Allocator,
    io: std.Io,
    is_active: bool,
    metrics_count: u32, // Number of distinct metrics (usually 2: CPU + NET)
    track_cpu: bool,
    track_net: bool,
    top_k: u32, // Number of top keys to track (default 10)
    sample_ratio: u32, // Sampling ratio (1 to 100, default 100 = always sample)
    duration_ms: ?u64, // Duration in milliseconds (null = indefinite)
    start_time_ms: i64, // Timestamp when tracking started

    // Phase 2: HeavyKeeper for probabilistic top-K tracking
    heavy_keeper: heavykeeper_mod.HeavyKeeper, // Top-K frequency tracker

    // Aggregated metrics counters
    keys_sampled: u64, // Total number of key accesses sampled
    total_cpu_us: u64, // Total CPU microseconds tracked
    total_net_bytes: u64, // Total network bytes tracked

    /// Configuration for HotkeyTracker
    pub const TrackerConfig = struct {
        metrics_count: u32,
        track_cpu: bool,
        track_net: bool,
        top_k: u32,
        sample_ratio: u32,
        duration_ms: ?u64,
    };

    /// Initialize a new HotkeyTracker
    /// Takes ownership of allocator - caller must call deinit()
    pub fn init(allocator: std.mem.Allocator, io: std.Io, config: TrackerConfig) !*HotkeyTracker {
        const tracker = try allocator.create(HotkeyTracker);
        errdefer allocator.destroy(tracker);

        // Initialize HeavyKeeper for top-K tracking
        // Use width=1024, depth=4, decay=0.9 (standard parameters)
        var heavy_keeper = try heavykeeper_mod.HeavyKeeper.init(
            allocator,
            config.top_k,
            1024, // width
            4, // depth
            0.9, // decay
        );
        errdefer heavy_keeper.deinit();

        tracker.* = HotkeyTracker{
            .allocator = allocator,
            .io = io,
            .is_active = false,
            .metrics_count = config.metrics_count,
            .track_cpu = config.track_cpu,
            .track_net = config.track_net,
            .top_k = config.top_k,
            .sample_ratio = config.sample_ratio,
            .duration_ms = config.duration_ms,
            .start_time_ms = 0, // Will be set in start()
            .heavy_keeper = heavy_keeper,
            .keys_sampled = 0,
            .total_cpu_us = 0,
            .total_net_bytes = 0,
        };

        return tracker;
    }

    /// Free HotkeyTracker resources
    pub fn deinit(self: *HotkeyTracker) void {
        self.heavy_keeper.deinit();
        self.allocator.destroy(self);
    }

    /// Start tracking (mark as active and record start time)
    pub fn start(self: *HotkeyTracker) void {
        self.is_active = true;
        self.start_time_ms = clock.unix_ms(self.io);
    }

    /// Stop tracking (mark as inactive but preserve data)
    pub fn stop(self: *HotkeyTracker) void {
        self.is_active = false;
    }

    /// Reset all counters and data
    pub fn reset(self: *HotkeyTracker) void {
        self.keys_sampled = 0;
        self.total_cpu_us = 0;
        self.total_net_bytes = 0;
        self.start_time_ms = 0;
    }

    /// Record a key access with metrics
    /// Updates HeavyKeeper for top-K tracking and accumulates aggregate counters
    /// key: the key being accessed
    /// cpu_us: CPU microseconds for this operation
    /// net_bytes: Network bytes for this operation
    pub fn recordAccess(self: *HotkeyTracker, key: []const u8, cpu_us: u64, net_bytes: u64) void {
        // Add key to HeavyKeeper with weight 1 (one access)
        _ = self.heavy_keeper.add(key, 1) catch |err| {
            // Log error but don't crash (monitoring shouldn't break commands)
            std.log.warn("HeavyKeeper.add error: {}", .{err});
            return;
        };

        if (self.track_cpu) {
            self.total_cpu_us += cpu_us;
        }
        if (self.track_net) {
            self.total_net_bytes += net_bytes;
        }
        self.keys_sampled += 1;
    }

    /// Check if tracking duration has expired
    /// Returns true if duration is set and elapsed time exceeds duration_ms
    pub fn isExpired(self: *HotkeyTracker) bool {
        if (!self.is_active or self.duration_ms == null) {
            return false;
        }

        const now_ms = clock.unix_ms(self.io);
        const elapsed_ms = now_ms - self.start_time_ms;
        return elapsed_ms >= self.duration_ms.?;
    }

    /// Get top-K hotkeys (caller owns returned slice and must free with allocator)
    /// Returns error if HeavyKeeper list() fails
    pub fn getTopKeys(self: *HotkeyTracker, allocator: std.mem.Allocator) ![]heavykeeper_mod.HeavyKeeper.HotkeyItem {
        return try self.heavy_keeper.list(allocator);
    }
};

/// Thread-safe in-memory storage engine with TTL support
pub const Storage = struct {
    allocator: std.mem.Allocator,
    io: std.Io,
    data: KeyMap,
    /// Which of the databases of the server this is.
    index: u16,
    /// What all databases of a server share. The fields up to `sentinel` point into it.
    server: *ServerState,
    config: *Config,
    cluster: *ClusterState,
    sentinel: *SentinelState,
    search: SearchStore, // Search index storage
    cuckoo_load_contexts: std.StringHashMap(*cuckoo_mod.CuckooFilterValue.LoadContext), // Load contexts for CF.LOADCHUNK
    bloom_load_contexts: std.StringHashMap(*bloom_mod.BloomFilterValue.LoadContext), // Load contexts for BF.LOADCHUNK
    mutex: std.Io.Mutex,
    blocking_queue: BlockingQueue, // Clients blocked on XREAD/XREADGROUP BLOCK
    pubsub_state: ?*pubsub_mod.PubSub, // Optional pubsub state for firing notifications (set by server after init)
    /// How the commands of a server take turns. Null outside a server.
    turn: ?*CommandTurn = null,

    /// A database without a server, with a `ServerState` of its own. `port` and `bind` are what
    /// CONFIG GET says about where the server listens.
    pub fn init(allocator: std.mem.Allocator, io: std.Io, port: u16, bind: []const u8) !*Storage {
        const server = try ServerState.create(allocator, io, port, bind);
        errdefer server.destroy();
        const storage = try allocator.create(Storage);
        errdefer allocator.destroy(storage);
        try storage.initInPlace(server, 0);
        return storage;
    }

    /// A database of `server`, in memory that the caller owns. Pair it with `deinitInPlace`. It
    /// must not move, because `KeyMap` finds it by its address.
    pub fn initInPlace(storage: *Storage, server: *ServerState, index: u16) !void {
        const allocator = server.gpa;
        const io = server.io;
        storage.* = .{
            .allocator = allocator,
            .io = io,
            .data = .init(allocator),
            .index = index,
            .server = server,
            .config = server.config,
            .cluster = &server.cluster,
            .sentinel = &server.sentinel,
            .search = try SearchStore.init(allocator, io),
            .cuckoo_load_contexts = .init(allocator),
            .bloom_load_contexts = .init(allocator),
            .mutex = .init,
            .blocking_queue = BlockingQueue.init(allocator),
            .pubsub_state = null,
        };
        assert(storage.data.count() == 0);
    }

    /// What belongs to the keys, and goes with them when two databases trade places.
    const swapped_fields = [_][]const u8{
        "data",
        "search",
        "cuckoo_load_contexts",
        "bloom_load_contexts",
    };

    /// Exchange the keys of two databases (SWAPDB).
    pub fn swapContents(self: *Storage, other: *Storage) void {
        assert(self != other);
        assert(self.server == other.server);
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        other.mutex.lockUncancelable(other.io);
        defer other.mutex.unlock(other.io);
        inline for (swapped_fields) |name| {
            std.mem.swap(@FieldType(Storage, name), &@field(self, name), &@field(other, name));
        }
    }

    /// Tell the subscribers of keyspace events what has happened to a key.
    pub fn notify(
        self: *Storage,
        class: notifications_mod.NotificationFlag,
        event: []const u8,
        key: []const u8,
    ) void {
        const pubsub = self.pubsub_state orelse return;
        const gpa = self.allocator;
        notifications_mod.notify(gpa, self.config, pubsub, self.index, class, key, event);
    }

    /// Get the total count of evicted keys (thread-safe atomic read)
    pub fn getEvictedKeysCount(self: *Storage) u64 {
        return self.server.evicted_keys.load(.monotonic);
    }

    /// Update lazyfree flags from config values.
    /// Called by CONFIG SET handlers for the 3 lazyfree-lazy-* parameters.
    pub fn updateLazyfreeFlags(self: *Storage, param: []const u8, enabled: bool) void {
        if (std.mem.eql(u8, param, "lazyfree-lazy-expire")) {
            self.server.lazy_expire.store(enabled, .release);
        } else if (std.mem.eql(u8, param, "lazyfree-lazy-eviction")) {
            self.server.lazy_eviction.store(enabled, .release);
        } else if (std.mem.eql(u8, param, "lazyfree-lazy-server-del")) {
            self.server.lazy_server_del.store(enabled, .release);
        }
    }

    /// Increment the total commands processed counter atomically
    pub fn incrementCommandsProcessed(self: *Storage) void {
        _ = self.server.total_commands_processed.fetchAdd(1, .monotonic);
    }

    /// Increment the total connections received counter atomically
    pub fn incrementConnectionsReceived(self: *Storage) void {
        _ = self.server.total_connections_received.fetchAdd(1, .monotonic);
    }

    /// Get uptime in seconds since server start
    pub fn getUptimeSeconds(self: *Storage) i64 {
        return clock.unix_s(self.io) - self.server.start_time_s;
    }

    /// Increment keyspace_hits counter (successful key lookup)
    pub fn incrementKeyspaceHits(self: *Storage) void {
        _ = self.server.keyspace_hits.fetchAdd(1, .monotonic);
    }

    /// Increment keyspace_misses counter (failed key lookup)
    pub fn incrementKeyspaceMisses(self: *Storage) void {
        _ = self.server.keyspace_misses.fetchAdd(1, .monotonic);
    }

    /// Get current keyspace_hits count
    pub fn getKeyspaceHits(self: *Storage) u64 {
        return self.server.keyspace_hits.load(.monotonic);
    }

    /// Get current keyspace_misses count
    pub fn getKeyspaceMisses(self: *Storage) u64 {
        return self.server.keyspace_misses.load(.monotonic);
    }

    /// Reset keyspace hit/miss statistics (called by CONFIG RESETSTAT)
    pub fn resetKeyspaceStats(self: *Storage) void {
        self.server.keyspace_hits.store(0, .monotonic);
        self.server.keyspace_misses.store(0, .monotonic);
    }

    /// Increment expired_keys counter (called on lazy and active expiration)
    pub fn incrementExpiredKeys(self: *Storage) void {
        _ = self.server.expired_keys.fetchAdd(1, .monotonic);
    }

    /// Get total expired keys count since server start
    pub fn getExpiredKeysCount(self: *Storage) u64 {
        return self.server.expired_keys.load(.monotonic);
    }

    /// Record a command invocation for INFO commandstats.
    /// Increments calls and usec for the named command.
    pub fn recordCommandStat(self: *Storage, name: []const u8, usec: u64) void {
        self.server.command_stats_mutex.lockUncancelable(self.io);
        defer self.server.command_stats_mutex.unlock(self.io);

        const gop = self.server.command_stats.getOrPut(self.allocator, name) catch return;
        if (!gop.found_existing) {
            const owned = self.allocator.dupe(u8, name) catch {
                _ = self.server.command_stats.remove(name);
                return;
            };
            gop.key_ptr.* = owned;
            gop.value_ptr.* = CommandStatEntry{};
        }
        gop.value_ptr.calls += 1;
        gop.value_ptr.usec += usec;
    }

    /// Record an error response type for INFO errorstats.
    /// error_type is the prefix word from the RESP error string (e.g. "ERR", "WRONGTYPE").
    pub fn recordErrorStat(self: *Storage, error_type: []const u8) void {
        self.server.error_stats_mutex.lockUncancelable(self.io);
        defer self.server.error_stats_mutex.unlock(self.io);

        const gop = self.server.error_stats.getOrPut(self.allocator, error_type) catch return;
        if (!gop.found_existing) {
            const owned = self.allocator.dupe(u8, error_type) catch {
                _ = self.server.error_stats.remove(error_type);
                return;
            };
            gop.key_ptr.* = owned;
            gop.value_ptr.* = 0;
        }
        gop.value_ptr.* += 1;
    }

    /// Reset command and error statistics (called by CONFIG RESETSTAT).
    pub fn resetCommandStats(self: *Storage) void {
        {
            self.server.command_stats_mutex.lockUncancelable(self.io);
            defer self.server.command_stats_mutex.unlock(self.io);
            var it = self.server.command_stats.iterator();
            while (it.next()) |entry| {
                entry.value_ptr.calls = 0;
                entry.value_ptr.usec = 0;
                entry.value_ptr.rejected_calls = 0;
                entry.value_ptr.failed_calls = 0;
            }
        }
        {
            self.server.error_stats_mutex.lockUncancelable(self.io);
            defer self.server.error_stats_mutex.unlock(self.io);
            var it = self.server.error_stats.valueIterator();
            while (it.next()) |v| {
                v.* = 0;
            }
        }
    }

    /// Snapshot command stats for INFO commandstats (caller must free the slice).
    pub fn snapshotCommandStats(self: *Storage, allocator: std.mem.Allocator) ![]CommandStatSnapshot {
        self.server.command_stats_mutex.lockUncancelable(self.io);
        defer self.server.command_stats_mutex.unlock(self.io);

        var result = try std.ArrayList(CommandStatSnapshot).initCapacity(allocator, self.server.command_stats.count());
        var it = self.server.command_stats.iterator();
        while (it.next()) |kv| {
            try result.append(allocator, CommandStatSnapshot{ .name = kv.key_ptr.*, .entry = kv.value_ptr.* });
        }
        return result.toOwnedSlice(allocator);
    }

    /// Snapshot error stats for INFO errorstats (caller must free the slice).
    pub fn snapshotErrorStats(self: *Storage, allocator: std.mem.Allocator) ![]ErrorStatSnapshot {
        self.server.error_stats_mutex.lockUncancelable(self.io);
        defer self.server.error_stats_mutex.unlock(self.io);

        var result = try std.ArrayList(ErrorStatSnapshot).initCapacity(allocator, self.server.error_stats.count());
        var it = self.server.error_stats.iterator();
        while (it.next()) |kv| {
            try result.append(allocator, ErrorStatSnapshot{ .error_type = kv.key_ptr.*, .count = kv.value_ptr.* });
        }
        return result.toOwnedSlice(allocator);
    }

    fn freeLoadContexts(self: *Storage) void {
        var cuckoo_it = self.cuckoo_load_contexts.iterator();
        while (cuckoo_it.next()) |entry| {
            self.allocator.free(entry.key_ptr.*);
            entry.value_ptr.*.deinit();
            self.allocator.destroy(entry.value_ptr.*);
        }
        self.cuckoo_load_contexts.deinit();

        var bloom_it = self.bloom_load_contexts.iterator();
        while (bloom_it.next()) |entry| {
            self.allocator.free(entry.key_ptr.*);
            entry.value_ptr.*.deinit();
            self.allocator.destroy(entry.value_ptr.*);
        }
        self.bloom_load_contexts.deinit();
    }

    /// Counterpart of `init`.
    pub fn deinit(self: *Storage) void {
        const allocator = self.allocator;
        const server = self.server;
        // A value that waits to be freed in the background does not need its database
        self.deinitInPlace();
        allocator.destroy(self);
        server.destroy();
    }

    /// Counterpart of `initInPlace`. Frees neither `self` nor what the databases share.
    pub fn deinitInPlace(self: *Storage) void {
        self.search.deinit();
        self.freeLoadContexts();
        freeKeys(self.allocator, &self.data.map);
        self.blocking_queue.deinit();
        self.* = undefined;
    }

    /// Remove a key and free it with its value.
    pub fn destroyKey(self: *Storage, key: []const u8) void {
        var kv = self.data.map.fetchRemove(key) orelse return;
        self.allocator.free(kv.key);
        kv.value.deinit(self.allocator);
    }

    /// The same for a command that removes it, so that others hear of it.
    pub fn removeKey(self: *Storage, key: []const u8) void {
        self.destroyKey(key);
        self.noteChange(key);
        self.notify(.generic, "del", key);
    }

    /// Remove a key, and let another thread free its value.
    pub fn destroyKeyLater(self: *Storage, key: []const u8) void {
        const kv = self.data.map.fetchRemove(key) orelse return;
        self.allocator.free(kv.key);
        self.server.lazyfree_task.submit(.{ .value = kv.value });
    }

    /// Remove all keys, and free them at once or let another thread do it.
    pub fn destroyAll(self: *Storage, when: enum { now, later }) void {
        var keys = self.data.takeAll();
        if (when == .later) return self.server.lazyfree_task.submit(.{ .keys = keys });
        freeKeys(self.allocator, &keys);
    }

    fn freeKeys(gpa: std.mem.Allocator, keys: *Map) void {
        var it = keys.iterator();
        while (it.next()) |entry| {
            gpa.free(entry.key_ptr.*);
            entry.value_ptr.deinit(gpa);
        }
        keys.deinit();
    }

    /// Give the value of a key to another one, in this database or in another one of its server.
    /// What `target_key` had before is gone.
    pub fn moveKey(self: *Storage, key: []const u8, target: *Storage, target_key: []const u8) !void {
        assert(self != target or !std.mem.eql(u8, key, target_key));
        assert(self.server == target.server);
        const gpa = self.allocator;
        const owned_key = try gpa.dupe(u8, target_key);
        errdefer gpa.free(owned_key);
        target.destroyKey(target_key);
        gpa.free(try self.data.map.moveTo(key, &target.data.map, owned_key));
        target.notify(.new, "new", target_key);
    }

    /// Free the fields of a hash that have expired. The caller holds the lock.
    pub fn expireFields(self: *Storage, entry: KeyMap.Entry) void {
        const fields = &entry.value_ptr.hash.data;
        if (fields.expires_from_ms == null) return;
        if (fields.dropExpired(self.nowMs()) == 0) return;
        assert(fields.storedCount() > 0); // Else the key has expired.
    }

    /// Remove a key that has expired and free its value. The caller holds the lock.
    pub fn expireEntry(self: *Storage, entry: KeyMap.Entry) void {
        const key = entry.key_ptr.*;
        self.notify(.expired, "expired", key);
        self.server.tracking.keyChanged(key, tracking.nobody);
        _ = self.server.expired_keys.fetchAdd(1, .monotonic);
        const is_lazy = self.server.lazy_expire.load(.acquire);
        if (is_lazy) self.destroyKeyLater(key) else self.destroyKey(key);
    }

    /// Remove a key to make room for others, and free its value.
    pub fn evictKey(self: *Storage, key: []const u8) void {
        self.notify(.evicted, "evicted", key);
        self.server.tracking.keyChanged(key, tracking.nobody);
        if (self.turn) |turn| turn.keysChanged(self, &.{key});
        _ = self.server.evicted_keys.fetchAdd(1, .monotonic);
        const is_lazy = self.server.lazy_eviction.load(.acquire);
        if (is_lazy) self.destroyKeyLater(key) else self.destroyKey(key);
    }

    /// A command has come across a key.
    pub fn noteUse(self: *Storage, slot: *Map.Slot) void {
        if (self.turn) |turn| {
            // To look for a key more than once in a command is one use
            if (turn.leaves_no_touch or slot.use.command == turn.command_number) return;
            slot.use.command = turn.command_number;
        }
        slot.use.note(&self.config.limits, self.nowMs(), self.server.random());
    }

    /// Get string value for key
    /// Returns null if key doesn't exist, is expired, or is not a string
    /// Expired keys are lazily deleted.
    /// Tracks keyspace_hits/misses: hit when string found, miss when key absent or expired.
    pub fn get(self: *Storage, key: []const u8) ?[]const u8 {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        const entry = self.data.getEntry(key) orelse {
            _ = self.server.keyspace_misses.fetchAdd(1, .monotonic);
            return null;
        };

        // Check type — only strings count as hits for the GET command path
        return switch (entry.value_ptr.*) {
            .string => |s| blk: {
                _ = self.server.keyspace_hits.fetchAdd(1, .monotonic);
                break :blk s.data;
            },
            else => null, // WRONGTYPE — do not track as hit or miss (will return WRONGTYPE error)
        };
    }

    // Values of any type

    fn Payload(comptime tag: ValueType) type {
        return @FieldType(Value, @tagName(tag));
    }

    /// The value of a key that has to be of one type, or null if there is no such key.
    pub fn find(
        self: *Storage,
        key: []const u8,
        comptime tag: ValueType,
    ) error{WrongType}!?*Payload(tag) {
        const entry = self.data.getEntry(key) orelse return null;
        return switch (entry.value_ptr.*) {
            tag => |*value| value,
            else => error.WrongType,
        };
    }

    /// The same for a command that a client reads with, which counts how often it finds something.
    pub fn read(
        self: *Storage,
        key: []const u8,
        comptime tag: ValueType,
    ) error{WrongType}!?*Payload(tag) {
        return if (self.readAny(key) != null) self.find(key, tag) else null;
    }

    /// The same for a command that takes a value of any type.
    pub fn readAny(self: *Storage, key: []const u8) ?*Value {
        const value = self.data.getPtr(key);
        self.countRead(value != null);
        if (value == null) self.notify(.missed, "keymiss", key);
        return value;
    }

    pub fn countRead(self: *Storage, has_key: bool) void {
        const server = self.server;
        const counter = if (has_key) &server.keyspace_hits else &server.keyspace_misses;
        _ = counter.fetchAdd(1, .monotonic);
    }

    /// Give a key a value, which belongs to the database then, in place of the one that it has.
    pub fn put(self: *Storage, key: []const u8, value: Value) !void {
        if (self.data.getEntry(key)) |entry| {
            var old_value = entry.value_ptr.*;
            entry.value_ptr.* = value;
            self.data.map.noteExpiration(self.data.map.places.getPtr(key).?);
            if (self.server.lazy_server_del.load(.acquire)) {
                self.server.lazyfree_task.submit(.{ .value = old_value });
            } else {
                old_value.deinit(self.allocator);
            }
            return;
        }
        const owned = try self.allocator.dupe(u8, key);
        errdefer self.allocator.free(owned);
        try self.data.put(owned, value);
    }

    /// The value of a key that has to be a list, which is a new one if there is no such key. Then
    /// the caller has to put an element into it, or to remove the key again.
    pub fn findOrMakeList(self: *Storage, key: []const u8) !*Value.ListValue {
        if (try self.find(key, .list)) |list| return list;
        try self.put(key, .{ .list = .{ .data = .empty, .expires_at = null } });
        return (try self.find(key, .list)).?;
    }

    /// The same for a set.
    pub fn findOrMakeSet(self: *Storage, key: []const u8) !*Value.SetValue {
        if (try self.find(key, .set)) |set_value| return set_value;
        try self.put(key, .{ .set = .{ .data = .init(self.allocator), .expires_at = null } });
        return (try self.find(key, .set)).?;
    }

    /// The same for a sorted set.
    pub fn findOrMakeSortedSet(self: *Storage, key: []const u8) !*Value.SortedSetValue {
        if (try self.find(key, .sorted_set)) |sorted_set| return sorted_set;
        try self.put(key, .{ .sorted_set = .{ .data = .empty, .expires_at = null } });
        return (try self.find(key, .sorted_set)).?;
    }

    /// A new stream under a key that is not there. It may stay empty.
    pub fn makeStream(self: *Storage, key: []const u8) !*Value.StreamValue {
        try self.put(key, .{ .stream = .{ .data = .empty, .expires_at = null } });
        return (try self.find(key, .stream)).?;
    }

    /// More members than that are never kept as numbers.
    pub fn setIntegersMax(self: *Storage) usize {
        const value = self.config.get("set-max-intset-entries") catch return 512;
        const count = if (value == .int) value.int else return 512;
        return std.math.cast(usize, count) orelse 0;
    }

    /// The same for a string. An empty one may stay.
    pub fn findOrMakeString(self: *Storage, key: []const u8) !*Value.StringValue {
        if (try self.find(key, .string)) |string| return string;
        try self.put(key, .{ .string = .{ .data = &.{}, .expires_at = null } });
        return (try self.find(key, .string)).?;
    }

    /// The same for a hash. Until it has a field, nobody else finds it.
    pub fn findOrMakeHash(self: *Storage, key: []const u8) !*Value.HashValue {
        if (try self.find(key, .hash)) |hash| return hash;
        try self.put(key, .{ .hash = .{ .data = .init(self.allocator), .expires_at = null } });
        return &self.data.map.getPtr(key).?.hash;
    }

    /// No command makes a string longer than that.
    pub fn stringLengthMax(self: *Storage) usize {
        const default = 512 * 1024 * 1024;
        const value = self.config.get("proto-max-bulk-len") catch return default;
        const length = if (value == .int) value.int else return default;
        return std.math.cast(usize, length) orelse default;
    }

    // Values for whoever fills or reads them without a command

    pub fn set(self: *Storage, key: []const u8, value: []const u8, expires_at: ?i64) !void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const data = try self.allocator.dupe(u8, value);
        errdefer self.allocator.free(data);
        try self.put(key, .{ .string = .{ .data = data, .expires_at = expires_at } });
        self.noteChange(key);
    }

    pub fn rpush(
        self: *Storage,
        key: []const u8,
        elements: []const []const u8,
        expires_at: ?i64,
    ) !usize {
        return self.pushAll(key, .tail, elements, expires_at);
    }

    pub fn lpush(
        self: *Storage,
        key: []const u8,
        elements: []const []const u8,
        expires_at: ?i64,
    ) !usize {
        return self.pushAll(key, .head, elements, expires_at);
    }

    /// `expires_at` counts for a new key. Returns how many elements there are then.
    fn pushAll(
        self: *Storage,
        key: []const u8,
        end: ListEnd,
        elements: []const []const u8,
        expires_at: ?i64,
    ) !usize {
        assert(elements.len > 0);
        const is_new = !self.data.contains(key);
        const list = try self.findOrMakeList(key);
        if (is_new) list.expires_at = expires_at;
        for (elements) |element| try list.data.push(self.allocator, end, element);
        self.noteChange(key);
        return list.data.count();
    }

    pub fn llen(self: *Storage, key: []const u8) ?usize {
        const list = (self.find(key, .list) catch return null) orelse return null;
        return list.data.count();
    }

    /// The elements between two indexes. They belong to the list.
    pub fn lrange(
        self: *Storage,
        allocator: std.mem.Allocator,
        key: []const u8,
        first: i64,
        last: i64,
    ) !?[][]const u8 {
        const list = (self.find(key, .list) catch return null) orelse return null;
        const range = numbers.indexRange(first, last, list.data.count());
        const elements = try allocator.alloc([]const u8, range.end - range.start);
        for (elements, range.start..) |*element, index| element.* = list.data.at(index);
        return elements;
    }

    /// `expires_at` counts for a new key.
    pub fn zadd(
        self: *Storage,
        key: []const u8,
        scores: []const f64,
        members: []const []const u8,
        expires_at: ?i64,
    ) !void {
        assert(members.len > 0);
        const is_new = !self.data.contains(key);
        const sorted_set = try self.findOrMakeSortedSet(key);
        if (is_new) sorted_set.expires_at = expires_at;
        for (scores, members) |score, member| {
            try sorted_set.data.put(self.allocator, member, score);
        }
        self.noteChange(key);
    }

    pub fn zcard(self: *Storage, key: []const u8) ?usize {
        const sorted_set = (self.find(key, .sorted_set) catch return null) orelse return null;
        return sorted_set.data.count();
    }

    pub fn zscore(self: *Storage, key: []const u8, member: []const u8) ?f64 {
        const sorted_set = (self.find(key, .sorted_set) catch return null) orelse return null;
        return sorted_set.data.scoreOf(member);
    }

    /// `expires_at` counts for a new key. Returns how many members are new.
    pub fn sadd(
        self: *Storage,
        key: []const u8,
        members: []const []const u8,
        expires_at: ?i64,
    ) !usize {
        assert(members.len > 0);
        const is_new = !self.data.contains(key);
        const set_value = try self.findOrMakeSet(key);
        if (is_new) set_value.expires_at = expires_at;
        const integers_max = self.setIntegersMax();
        var added: usize = 0;
        for (members) |member| {
            if (try set_value.data.add(self.allocator, member, integers_max)) added += 1;
        }
        self.noteChange(key);
        return added;
    }

    pub fn scard(self: *Storage, key: []const u8) ?usize {
        const set_value = (self.find(key, .set) catch return null) orelse return null;
        return set_value.data.count();
    }

    /// Copies of the members, for the caller to free one by one.
    pub fn smembers(
        self: *Storage,
        allocator: std.mem.Allocator,
        key: []const u8,
    ) !?[]const []const u8 {
        const set_value = (self.find(key, .set) catch return null) orelse return null;
        return try set_value.data.copyAll(allocator);
    }

    /// Returns how many of the fields are new.
    pub fn hset(
        self: *Storage,
        key: []const u8,
        names: []const []const u8,
        values: []const []const u8,
        expires_at: ?i64,
    ) !usize {
        const hash = try self.findOrMakeHash(key);
        if (hash.data.storedCount() == 0) hash.expires_at = expires_at;
        var added: usize = 0;
        for (names, values) |name, value| {
            const expiry: HashFields.Expiry = .{ .at_ms = null };
            if (try hash.data.put(name, value, expiry, self.nowMs())) added += 1;
        }
        self.noteChange(key);
        return added;
    }

    pub fn hget(self: *Storage, key: []const u8, name: []const u8) ?[]const u8 {
        const hash = (self.find(key, .hash) catch return null) orelse return null;
        const field = hash.data.get(name, self.nowMs()) orelse return null;
        return field.data;
    }

    pub fn hlen(self: *Storage, key: []const u8) ?usize {
        const hash = (self.find(key, .hash) catch return null) orelse return null;
        return hash.data.count(self.nowMs());
    }

    /// Each name with its value after it. Only the slice is for the caller to free.
    pub fn hgetall(self: *Storage, allocator: std.mem.Allocator, key: []const u8) !?[][]const u8 {
        const hash = (self.find(key, .hash) catch return null) orelse return null;
        var parts: std.ArrayList([]const u8) = .empty;
        errdefer parts.deinit(allocator);
        var it = hash.data.iterator(self.nowMs());
        while (it.next()) |entry| {
            try parts.appendSlice(allocator, &.{ entry.name, entry.field.data });
        }
        return try parts.toOwnedSlice(allocator);
    }

    /// Count a change of a key.
    pub fn noteChange(self: *Storage, key: []const u8) void {
        self.data.map.noteChange(key);
        self.incrementDirty(1);
    }

    /// What the options of EXPIRE and HEXPIRE say about what expires at `current`, or never.
    pub fn mayExpireAt(current: ?i64, wanted: i64, options: u8) bool {
        const nx_flag = (options & 1) != 0; // NX: set expiry only if field has no expiry
        const xx_flag = (options & 2) != 0; // XX: set expiry only if field has expiry
        const gt_flag = (options & 4) != 0; // GT: set expiry only if new expiry > current
        const lt_flag = (options & 8) != 0; // LT: set expiry only if new expiry < current
        const expires_at = current orelse return !xx_flag and !gt_flag;
        if (nx_flag) return false;
        if (gt_flag and wanted <= expires_at) return false;
        if (lt_flag and wanted >= expires_at) return false;
        return true;
    }

    /// The number of keys, with those that have expired and are not gone yet, as in Redis.
    pub fn dbSize(self: *const Storage) usize {
        return self.data.count();
    }

    /// The value of a key as DUMP gives it, or null if there is no such key.
    pub fn dumpValue(self: *Storage, gpa: std.mem.Allocator, key: []const u8) !?[]u8 {
        const value = self.data.getPtr(key) orelse return null;
        return try value_codec.dump(gpa, value, self.nowMs());
    }

    pub fn getCurrentTimestamp(io: std.Io) i64 {
        return clock.unix_ms(io);
    }

    /// What time it is for the command that is running, in Unix milliseconds.
    pub fn nowMs(self: *const Storage) i64 {
        if (self.turn) |turn| return turn.clock.nowMs(self.io);
        return clock.unix_ms(self.io);
    }

    /// Get the Unix timestamp (seconds) of the last successful RDB save
    pub fn getLastSaveTime(self: *Storage) i64 {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        return self.server.last_save_time_s;
    }

    /// Update the last save time to current Unix timestamp and reset dirty counter
    pub fn updateLastSaveTime(self: *Storage) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.server.last_save_time_s = @divFloor(self.nowMs(), 1000);
        _ = self.server.dirty_count.store(0, .monotonic);
    }

    /// Return the number of write operations since the last successful RDB save
    pub fn getDirtyCount(self: *const Storage) u64 {
        return self.server.dirty_count.load(.monotonic);
    }

    /// Increment the dirty counter by n (called on each key-modifying operation)
    pub fn incrementDirty(self: *Storage, n: u64) void {
        _ = self.server.dirty_count.fetchAdd(n, .monotonic);
    }
};

// Embedded unit tests

test "storage - init and deinit" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();
}

test "storage - set and get string" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    try storage.set("key1", "value1", null);
    const result = storage.get("key1");
    try std.testing.expect(result != null);
    try std.testing.expectEqualStrings("value1", result.?);
}

test "storage - get non-existent key" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const result = storage.get("nosuchkey");
    try std.testing.expect(result == null);
}

test "storage - set overwrites existing key" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    try storage.set("key1", "value1", null);
    try storage.set("key1", "value2", null);
    const result = storage.get("key1");
    try std.testing.expect(result != null);
    try std.testing.expectEqualStrings("value2", result.?);
}

test "storage - set with expiration in future" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const now = Storage.getCurrentTimestamp(std.testing.io);
    const expires_at = now + 10000; // 10 seconds in future

    try storage.set("key1", "value1", expires_at);
    const result = storage.get("key1");
    try std.testing.expect(result != null);
    try std.testing.expectEqualStrings("value1", result.?);
}

test "storage - set updates expiration" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const now = Storage.getCurrentTimestamp(std.testing.io);

    // Set with expiration
    try storage.set("key1", "value1", now + 10000);

    // Update without expiration
    try storage.set("key1", "value2", null);

    const result = storage.get("key1");
    try std.testing.expect(result != null);
    try std.testing.expectEqualStrings("value2", result.?);
}

test "storage - set respects expiration" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const now = Storage.getCurrentTimestamp(std.testing.io);
    const expires_at = now - 1000; // Already expired

    const members = [_][]const u8{"one"};
    _ = try storage.sadd("myset", &members, expires_at);

    // Should return false/null for expired set
    const is_member = try storage.sismember("myset", "one");
    try std.testing.expect(!is_member);
}

// ── Stream tests ──────────────────────────────────────────────────────────────

test "keyspace notifications - expired flag required" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    // Enable keyspace/keyevent but NOT expired flag
    try storage.config.set("notify-keyspace-events", "KE");

    const now = Storage.getCurrentTimestamp(std.testing.io);
    const expires_at = now - 1000;

    try storage.set("key1", "value1", expires_at);

    // Expired event should not fire (flag not enabled)
    const result = storage.get("key1");
    try std.testing.expect(result == null);
}

// ===== HOTKEY TRACKER TESTS =====

test "HotkeyTracker init creates tracker with correct config" {
    const allocator = std.testing.allocator;

    const config = HotkeyTracker.TrackerConfig{
        .metrics_count = 2,
        .track_cpu = true,
        .track_net = true,
        .top_k = 10,
        .sample_ratio = 100,
        .duration_ms = null,
    };

    const tracker = try HotkeyTracker.init(allocator, std.testing.io, config);
    defer tracker.deinit();

    try std.testing.expect(!tracker.is_active);
    try std.testing.expectEqual(@as(u32, 2), tracker.metrics_count);
    try std.testing.expect(tracker.track_cpu);
    try std.testing.expect(tracker.track_net);
    try std.testing.expectEqual(@as(u32, 10), tracker.top_k);
    try std.testing.expectEqual(@as(u32, 100), tracker.sample_ratio);
    try std.testing.expect(tracker.duration_ms == null);
    try std.testing.expectEqual(@as(u64, 0), tracker.keys_sampled);
    try std.testing.expectEqual(@as(u64, 0), tracker.total_cpu_us);
    try std.testing.expectEqual(@as(u64, 0), tracker.total_net_bytes);
}

test "HotkeyTracker start marks active and records time" {
    const allocator = std.testing.allocator;

    const config = HotkeyTracker.TrackerConfig{
        .metrics_count = 1,
        .track_cpu = true,
        .track_net = false,
        .top_k = 5,
        .sample_ratio = 50,
        .duration_ms = 60000,
    };

    const tracker = try HotkeyTracker.init(allocator, std.testing.io, config);
    defer tracker.deinit();

    try std.testing.expect(!tracker.is_active);

    tracker.start();

    try std.testing.expect(tracker.is_active);
    try std.testing.expect(tracker.start_time_ms > 0);
}

test "HotkeyTracker stop marks inactive" {
    const allocator = std.testing.allocator;

    const config = HotkeyTracker.TrackerConfig{
        .metrics_count = 1,
        .track_cpu = true,
        .track_net = false,
        .top_k = 5,
        .sample_ratio = 50,
        .duration_ms = null,
    };

    const tracker = try HotkeyTracker.init(allocator, std.testing.io, config);
    defer tracker.deinit();

    tracker.start();
    try std.testing.expect(tracker.is_active);

    tracker.stop();
    try std.testing.expect(!tracker.is_active);
}

test "HotkeyTracker reset clears counters" {
    const allocator = std.testing.allocator;

    const config = HotkeyTracker.TrackerConfig{
        .metrics_count = 2,
        .track_cpu = true,
        .track_net = true,
        .top_k = 10,
        .sample_ratio = 100,
        .duration_ms = null,
    };

    const tracker = try HotkeyTracker.init(allocator, std.testing.io, config);
    defer tracker.deinit();

    tracker.start();
    tracker.recordAccess("key1", 100, 200);
    tracker.recordAccess("key2", 50, 150);

    try std.testing.expectEqual(@as(u64, 2), tracker.keys_sampled);
    try std.testing.expectEqual(@as(u64, 150), tracker.total_cpu_us);
    try std.testing.expectEqual(@as(u64, 350), tracker.total_net_bytes);

    tracker.reset();

    try std.testing.expectEqual(@as(u64, 0), tracker.keys_sampled);
    try std.testing.expectEqual(@as(u64, 0), tracker.total_cpu_us);
    try std.testing.expectEqual(@as(u64, 0), tracker.total_net_bytes);
    try std.testing.expectEqual(@as(i64, 0), tracker.start_time_ms);
}

test "HotkeyTracker recordAccess with CPU metric" {
    const allocator = std.testing.allocator;

    const config = HotkeyTracker.TrackerConfig{
        .metrics_count = 1,
        .track_cpu = true,
        .track_net = false,
        .top_k = 10,
        .sample_ratio = 100,
        .duration_ms = null,
    };

    const tracker = try HotkeyTracker.init(allocator, std.testing.io, config);
    defer tracker.deinit();

    tracker.recordAccess("key1", 123, 456);

    try std.testing.expectEqual(@as(u64, 1), tracker.keys_sampled);
    try std.testing.expectEqual(@as(u64, 123), tracker.total_cpu_us);
    try std.testing.expectEqual(@as(u64, 0), tracker.total_net_bytes); // NET not tracked
}

test "HotkeyTracker recordAccess with NET metric" {
    const allocator = std.testing.allocator;

    const config = HotkeyTracker.TrackerConfig{
        .metrics_count = 1,
        .track_cpu = false,
        .track_net = true,
        .top_k = 10,
        .sample_ratio = 100,
        .duration_ms = null,
    };

    const tracker = try HotkeyTracker.init(allocator, std.testing.io, config);
    defer tracker.deinit();

    tracker.recordAccess("key1", 123, 456);

    try std.testing.expectEqual(@as(u64, 1), tracker.keys_sampled);
    try std.testing.expectEqual(@as(u64, 0), tracker.total_cpu_us); // CPU not tracked
    try std.testing.expectEqual(@as(u64, 456), tracker.total_net_bytes);
}

test "HotkeyTracker recordAccess with both CPU and NET metrics" {
    const allocator = std.testing.allocator;

    const config = HotkeyTracker.TrackerConfig{
        .metrics_count = 2,
        .track_cpu = true,
        .track_net = true,
        .top_k = 10,
        .sample_ratio = 100,
        .duration_ms = null,
    };

    const tracker = try HotkeyTracker.init(allocator, std.testing.io, config);
    defer tracker.deinit();

    tracker.recordAccess("key1", 100, 200);
    tracker.recordAccess("key2", 50, 150);
    tracker.recordAccess("key3", 75, 100);

    try std.testing.expectEqual(@as(u64, 3), tracker.keys_sampled);
    try std.testing.expectEqual(@as(u64, 225), tracker.total_cpu_us); // 100 + 50 + 75
    try std.testing.expectEqual(@as(u64, 450), tracker.total_net_bytes); // 200 + 150 + 100
}

test "HotkeyTracker isExpired returns false when not active" {
    const allocator = std.testing.allocator;

    const config = HotkeyTracker.TrackerConfig{
        .metrics_count = 1,
        .track_cpu = true,
        .track_net = false,
        .top_k = 10,
        .sample_ratio = 100,
        .duration_ms = 1000,
    };

    const tracker = try HotkeyTracker.init(allocator, std.testing.io, config);
    defer tracker.deinit();

    // Not active, should return false regardless of duration
    try std.testing.expect(!tracker.isExpired());
}

test "HotkeyTracker isExpired returns false when duration is null" {
    const allocator = std.testing.allocator;

    const config = HotkeyTracker.TrackerConfig{
        .metrics_count = 1,
        .track_cpu = true,
        .track_net = false,
        .top_k = 10,
        .sample_ratio = 100,
        .duration_ms = null,
    };

    const tracker = try HotkeyTracker.init(allocator, std.testing.io, config);
    defer tracker.deinit();

    tracker.start();

    // Active but no duration set
    try std.testing.expect(!tracker.isExpired());
}

test "HotkeyTracker state transitions: init -> start -> stop -> reset" {
    const allocator = std.testing.allocator;

    const config = HotkeyTracker.TrackerConfig{
        .metrics_count = 2,
        .track_cpu = true,
        .track_net = true,
        .top_k = 10,
        .sample_ratio = 100,
        .duration_ms = null,
    };

    const tracker = try HotkeyTracker.init(allocator, std.testing.io, config);
    defer tracker.deinit();

    // Initial state: not active, zero counters
    try std.testing.expect(!tracker.is_active);
    try std.testing.expectEqual(@as(u64, 0), tracker.keys_sampled);

    // After start: active
    tracker.start();
    try std.testing.expect(tracker.is_active);

    // Record some data
    tracker.recordAccess("key1", 100, 200);
    try std.testing.expectEqual(@as(u64, 1), tracker.keys_sampled);
    try std.testing.expectEqual(@as(u64, 100), tracker.total_cpu_us);
    try std.testing.expectEqual(@as(u64, 200), tracker.total_net_bytes);

    // After stop: inactive but data preserved
    tracker.stop();
    try std.testing.expect(!tracker.is_active);
    try std.testing.expectEqual(@as(u64, 1), tracker.keys_sampled);
    try std.testing.expectEqual(@as(u64, 100), tracker.total_cpu_us);
    try std.testing.expectEqual(@as(u64, 200), tracker.total_net_bytes);

    // After reset: counters cleared
    tracker.reset();
    try std.testing.expectEqual(@as(u64, 0), tracker.keys_sampled);
    try std.testing.expectEqual(@as(u64, 0), tracker.total_cpu_us);
    try std.testing.expectEqual(@as(u64, 0), tracker.total_net_bytes);
}

test "HotkeyTracker multiple recordAccess accumulates correctly" {
    const allocator = std.testing.allocator;

    const config = HotkeyTracker.TrackerConfig{
        .metrics_count = 2,
        .track_cpu = true,
        .track_net = true,
        .top_k = 10,
        .sample_ratio = 100,
        .duration_ms = null,
    };

    const tracker = try HotkeyTracker.init(allocator, std.testing.io, config);
    defer tracker.deinit();

    // Record multiple accesses
    var i: u32 = 0;
    while (i < 10) : (i += 1) {
        tracker.recordAccess("key", 10, 20);
    }

    try std.testing.expectEqual(@as(u64, 10), tracker.keys_sampled);
    try std.testing.expectEqual(@as(u64, 100), tracker.total_cpu_us);
    try std.testing.expectEqual(@as(u64, 200), tracker.total_net_bytes);
}

// ─────────────────────────────────────────────────────────────────────────────
// bitcount BIT mode tests (Iteration 281 — Redis 7.0)
// ─────────────────────────────────────────────────────────────────────────────

// ── Keyspace hits/misses tracking tests ──────────────────────────────────────

test "keyspace hits - GET on existing string key increments hit counter" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    try storage.set("mykey", "hello", null);
    const initial_hits = storage.getKeyspaceHits();
    const initial_misses = storage.getKeyspaceMisses();

    _ = storage.get("mykey");

    try std.testing.expectEqual(initial_hits + 1, storage.getKeyspaceHits());
    try std.testing.expectEqual(initial_misses, storage.getKeyspaceMisses());
}

test "keyspace misses - GET on non-existent key increments miss counter" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const initial_hits = storage.getKeyspaceHits();
    const initial_misses = storage.getKeyspaceMisses();

    _ = storage.get("nosuchkey");

    try std.testing.expectEqual(initial_hits, storage.getKeyspaceHits());
    try std.testing.expectEqual(initial_misses + 1, storage.getKeyspaceMisses());
}

test "keyspace hits/misses - multiple GETs accumulate correctly" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    try storage.set("k1", "v1", null);
    try storage.set("k2", "v2", null);

    _ = storage.get("k1"); // hit
    _ = storage.get("k2"); // hit
    _ = storage.get("k3"); // miss
    _ = storage.get("k4"); // miss
    _ = storage.get("k5"); // miss

    try std.testing.expectEqual(@as(u64, 2), storage.getKeyspaceHits());
    try std.testing.expectEqual(@as(u64, 3), storage.getKeyspaceMisses());
}

test "keyspace stats - resetKeyspaceStats clears both counters" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    try storage.set("mykey", "hello", null);
    _ = storage.get("mykey");
    _ = storage.get("nosuchkey");

    // Verify counters are non-zero
    try std.testing.expect(storage.getKeyspaceHits() > 0);
    try std.testing.expect(storage.getKeyspaceMisses() > 0);

    storage.resetKeyspaceStats();

    try std.testing.expectEqual(@as(u64, 0), storage.getKeyspaceHits());
    try std.testing.expectEqual(@as(u64, 0), storage.getKeyspaceMisses());
}

test "keyspace hits - GET on expired key counts as miss" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    // Set with expiry far in the past (1 ms after epoch = already expired)
    const past_time_ms: i64 = 1;
    try storage.set("expiredkey", "value", past_time_ms);

    const initial_misses = storage.getKeyspaceMisses();

    // Attempt to GET the expired key — should count as miss
    _ = storage.get("expiredkey");

    try std.testing.expectEqual(initial_misses + 1, storage.getKeyspaceMisses());
}

test "commandstats - recordCommandStat increments calls and usec" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    storage.recordCommandStat("GET", 10);
    storage.recordCommandStat("GET", 20);
    storage.recordCommandStat("SET", 5);

    const snap = try storage.snapshotCommandStats(allocator);
    defer allocator.free(snap);

    var found_get = false;
    var found_set = false;
    for (snap) |item| {
        if (std.mem.eql(u8, item.name, "GET")) {
            try std.testing.expectEqual(@as(u64, 2), item.entry.calls);
            try std.testing.expectEqual(@as(u64, 30), item.entry.usec);
            found_get = true;
        }
        if (std.mem.eql(u8, item.name, "SET")) {
            try std.testing.expectEqual(@as(u64, 1), item.entry.calls);
            try std.testing.expectEqual(@as(u64, 5), item.entry.usec);
            found_set = true;
        }
    }
    try std.testing.expect(found_get);
    try std.testing.expect(found_set);
}

test "commandstats - resetCommandStats zeroes all entries" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    storage.recordCommandStat("GET", 100);
    storage.recordCommandStat("SET", 50);
    storage.resetCommandStats();

    const snap = try storage.snapshotCommandStats(allocator);
    defer allocator.free(snap);

    for (snap) |item| {
        try std.testing.expectEqual(@as(u64, 0), item.entry.calls);
        try std.testing.expectEqual(@as(u64, 0), item.entry.usec);
    }
}

test "errorstats - recordErrorStat increments count per type" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    storage.recordErrorStat("ERR");
    storage.recordErrorStat("ERR");
    storage.recordErrorStat("WRONGTYPE");

    const snap = try storage.snapshotErrorStats(allocator);
    defer allocator.free(snap);

    var err_count: u64 = 0;
    var wt_count: u64 = 0;
    for (snap) |item| {
        if (std.mem.eql(u8, item.error_type, "ERR")) err_count = item.count;
        if (std.mem.eql(u8, item.error_type, "WRONGTYPE")) wt_count = item.count;
    }
    try std.testing.expectEqual(@as(u64, 2), err_count);
    try std.testing.expectEqual(@as(u64, 1), wt_count);
}

test "errorstats - resetCommandStats zeroes error counts" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    storage.recordErrorStat("ERR");
    storage.resetCommandStats();

    const snap = try storage.snapshotErrorStats(allocator);
    defer allocator.free(snap);

    for (snap) |item| {
        try std.testing.expectEqual(@as(u64, 0), item.count);
    }
}

test "storage - expired_keys counter increments on lazy expiration" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    try std.testing.expectEqual(@as(u64, 0), storage.getExpiredKeysCount());

    const past = Storage.getCurrentTimestamp(std.testing.io) - 1000;
    try storage.set("key1", "val1", past);
    try storage.set("key2", "val2", past);

    // Accessing expired keys triggers lazy deletion and increments the counter
    _ = storage.get("key1");
    try std.testing.expectEqual(@as(u64, 1), storage.getExpiredKeysCount());
    _ = storage.get("key2");
    try std.testing.expectEqual(@as(u64, 2), storage.getExpiredKeysCount());
}

test "storage - run_id is 40 hex chars" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    try std.testing.expectEqual(@as(usize, 40), storage.server.run_id.len);
    for (storage.server.run_id) |c| {
        const is_hex = (c >= '0' and c <= '9') or (c >= 'a' and c <= 'f');
        try std.testing.expect(is_hex);
    }
}

test "storage - dirty_count increments on set()" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    try std.testing.expectEqual(@as(u64, 0), storage.getDirtyCount());

    try storage.set("k1", "v1", null);
    try std.testing.expectEqual(@as(u64, 1), storage.getDirtyCount());

    try storage.set("k1", "v2", null); // overwrite
    try std.testing.expectEqual(@as(u64, 2), storage.getDirtyCount());

    try storage.set("k2", "v2", null);
    try std.testing.expectEqual(@as(u64, 3), storage.getDirtyCount());
}

test "storage - dirty_count resets after updateLastSaveTime()" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    try storage.set("k1", "v1", null);
    try storage.set("k2", "v2", null);
    try std.testing.expect(storage.getDirtyCount() > 0);

    storage.updateLastSaveTime();
    try std.testing.expectEqual(@as(u64, 0), storage.getDirtyCount());

    // Writes after save increment again
    try storage.set("k3", "v3", null);
    try std.testing.expectEqual(@as(u64, 1), storage.getDirtyCount());
}

test "storage - dirty_count increments on lpush()" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const before = storage.getDirtyCount();
    _ = try storage.lpush("mylist", &[_][]const u8{ "a", "b" }, null);
    try std.testing.expectEqual(before + 1, storage.getDirtyCount());

    _ = try storage.lpush("mylist", &[_][]const u8{"c"}, null);
    try std.testing.expectEqual(before + 2, storage.getDirtyCount());
}

test "storage - dirty_count increments on hset()" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const before = storage.getDirtyCount();
    _ = try storage.hset("myhash", &[_][]const u8{"f1"}, &[_][]const u8{"v1"}, null);
    try std.testing.expectEqual(before + 1, storage.getDirtyCount());
}

// ── Tiger Style assertion baseline: lifecycle/stats/introspection coverage ──

test "storage - getUptimeSeconds reflects elapsed time since server_start_time" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    try std.testing.expect(storage.getUptimeSeconds() >= 0);

    // Reuse the existing millisecond clock helper (rather than a fresh
    // direct stdlib time call) to push server_start_time 100s into the past.
    storage.server.start_time_s = @divFloor(Storage.getCurrentTimestamp(std.testing.io), 1000) - 100;
    try std.testing.expect(storage.getUptimeSeconds() >= 100);
}

test "storage - incrementCommandsProcessed and incrementConnectionsReceived are independent" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    try std.testing.expectEqual(@as(u64, 0), storage.server.total_commands_processed.load(.monotonic));
    try std.testing.expectEqual(@as(u64, 0), storage.server.total_connections_received.load(.monotonic));

    storage.incrementCommandsProcessed();
    storage.incrementCommandsProcessed();
    storage.incrementConnectionsReceived();

    try std.testing.expectEqual(@as(u64, 2), storage.server.total_commands_processed.load(.monotonic));
    try std.testing.expectEqual(@as(u64, 1), storage.server.total_connections_received.load(.monotonic));
}

test "storage - the notification flags follow the setting" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    try std.testing.expectEqual(0, storage.config.notification_flags);
    try storage.config.set("notify-keyspace-events", "Kg");
    const expected = notifications_mod.parseNotificationFlags("Kg");
    try std.testing.expect(expected != 0);
    try std.testing.expectEqual(expected, storage.config.notification_flags);

    // Letters that mean nothing are ignored
    try storage.config.set("notify-keyspace-events", "Q!?");
    try std.testing.expectEqual(0, storage.config.notification_flags);
}

test "storage - updateLazyfreeFlags sets each flag independently and ignores unknown names" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    try std.testing.expect(!storage.server.lazy_expire.load(.acquire));
    try std.testing.expect(!storage.server.lazy_eviction.load(.acquire));
    try std.testing.expect(!storage.server.lazy_server_del.load(.acquire));

    storage.updateLazyfreeFlags("lazyfree-lazy-expire", true);
    try std.testing.expect(storage.server.lazy_expire.load(.acquire));
    try std.testing.expect(!storage.server.lazy_eviction.load(.acquire));
    try std.testing.expect(!storage.server.lazy_server_del.load(.acquire));

    storage.updateLazyfreeFlags("lazyfree-lazy-eviction", true);
    storage.updateLazyfreeFlags("lazyfree-lazy-server-del", true);
    try std.testing.expect(storage.server.lazy_eviction.load(.acquire));
    try std.testing.expect(storage.server.lazy_server_del.load(.acquire));

    // An unrecognized parameter name must not touch any flag.
    storage.updateLazyfreeFlags("lazyfree-lazy-unknown", true);
    storage.updateLazyfreeFlags("lazyfree-lazy-expire", false);
    try std.testing.expect(!storage.server.lazy_expire.load(.acquire));
    try std.testing.expect(storage.server.lazy_eviction.load(.acquire));
    try std.testing.expect(storage.server.lazy_server_del.load(.acquire));
}

// ── XINFO STREAM FULL format tests (Iteration 319) ───────────────────────────
