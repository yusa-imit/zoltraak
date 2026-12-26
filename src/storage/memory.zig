const std = @import("std");
const numbers = @import("../utils/numbers.zig");
const assert = std.debug.assert;
const config_mod = @import("config.zig");
const blocking_mod = @import("blocking.zig");
const slowlog_mod = @import("slowlog.zig");
const latency_mod = @import("latency.zig");
const memory_tracker_mod = @import("memory_tracker.zig");
const heavykeeper_mod = @import("heavykeeper.zig");
const acl_mod = @import("acl.zig");
const cluster_mod = @import("cluster.zig");
const sentinel_mod = @import("sentinel.zig");
const functions_mod = @import("functions.zig");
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
const eviction_mod = @import("eviction.zig");
const lazyfree_mod = @import("lazyfree.zig");
const defrag_mod = @import("defrag.zig");
const tls_config_mod = @import("tls_config.zig");
const modules_mod = @import("modules.zig");
const ListElements = @import("list_elements.zig").ListElements;
const ListEnd = @import("list_elements.zig").End;
const SetMembers = @import("set_members.zig").SetMembers;
const SortedMembers = @import("sorted_members.zig").SortedMembers;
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
const ServerState = @import("server_state.zig").ServerState;
pub const BlockedClient = blocking_mod.BlockedClient;
pub const ACLStore = acl_mod.ACLStore;
pub const BlockedXreadgroupClient = blocking_mod.BlockedXreadgroupClient;
pub const SlowLog = slowlog_mod.SlowLog;
pub const LatencyMonitor = latency_mod.LatencyMonitor;
pub const MemoryTracker = memory_tracker_mod.MemoryTracker;
pub const ClusterState = cluster_mod.ClusterState;
pub const SentinelState = sentinel_mod.SentinelState;
pub const FunctionStore = functions_mod.FunctionStore;
pub const SearchStore = search_mod.SearchStore;
pub const TimeSeriesValue = timeseries_mod.TimeSeriesValue;
pub const BloomFilterValue = bloom_mod.BloomFilterValue;
pub const CuckooFilterValue = cuckoo_mod.CuckooFilterValue;
pub const CountMinSketchValue = cms_mod.CountMinSketchValue;
pub const TopKValue = topk_mod.TopKValue;
pub const TDigestValue = tdigest_mod.TDigestValue;
pub const VectorSetValue = vector_mod.VectorSetValue;
pub const LRUClock = eviction_mod.LRUClock;
pub const LFUCounter = eviction_mod.LFUCounter;
pub const EvictionPolicy = eviction_mod.EvictionPolicy;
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

/// Mode for XACKDEL and XDELEX commands
pub const XRefMode = enum {
    keepref, // Default: preserve PEL references
    delref, // Aggressive: remove all PEL references
    acked, // Safe: only delete if all groups acknowledged
};

/// Range unit for BITPOS command (Redis 7.0.0+)
pub const RangeUnit = enum {
    byte, // Default: start/end are byte indices
    bit, // Redis 7.0+: start/end are bit indices
};

/// Idempotent message processing mode for XADD (Redis 8.6+)
pub const IdmpMode = union(enum) {
    /// IDMP producer-id idempotent-id — caller supplies both IDs explicitly.
    manual: struct { producer_id: []const u8, idempotent_id: []const u8 },
    /// IDMPAUTO producer-id — the idempotent-id is derived from field content.
    auto: struct { producer_id: []const u8 },
};

/// Options for XADD command (Redis 7.x+)
pub const XAddOptions = struct {
    nomkstream: bool = false, // If true, return null instead of creating stream
    maxlen: ?usize = null, // Trim to at most this many entries
    minid_str: ?[]const u8 = null, // Trim entries with ID strictly less than this
    approx: bool = false, // ~ vs = (approximate/exact trimming)
    limit: ?usize = null, // Max entries to delete per trimming call
    idmp: ?IdmpMode = null, // IDMP/IDMPAUTO idempotent message processing (Redis 8.6+)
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

    /// Stream entry ID in millisecondTimestamp-sequenceNumber format
    pub const StreamId = struct {
        ms: i64,
        seq: u64,

        /// Parse ID from string like "1234567890-0", "ms-*" (partial auto-seq), or "*" (full auto)
        pub fn parse(now_ms: i64, s: []const u8, last_id: ?StreamId) !StreamId {
            if (std.mem.eql(u8, s, "*")) {
                // Auto-generate ID based on current time
                const last = last_id orelse return StreamId{ .ms = now_ms, .seq = 0 };
                if (now_ms > last.ms) return StreamId{ .ms = now_ms, .seq = 0 };
                const seq = std.math.add(u64, last.seq, 1) catch {
                    const next_ms = std.math.add(i64, last.ms, 1) catch return error.InvalidStreamId;
                    return StreamId{ .ms = next_ms, .seq = 0 };
                };
                return StreamId{ .ms = last.ms, .seq = seq };
            }

            // Parse "ms-seq", "ms-*" (partial auto-seq) or "ms", which is "ms-0"
            const dash = std.mem.find(u8, s, "-") orelse s.len;
            const ms = std.fmt.parseInt(i64, s[0..dash], 10) catch return error.InvalidStreamId;
            if (dash == s.len) return StreamId{ .ms = ms, .seq = 0 };
            const seq_str = s[dash + 1 ..];
            if (std.mem.eql(u8, seq_str, "*")) {
                // Partial ID: ms is given, seq is auto-generated
                const last = last_id orelse return StreamId{ .ms = ms, .seq = 0 };
                if (ms != last.ms) return StreamId{ .ms = ms, .seq = 0 };
                // Without an ID after the last one, this one is not greater
                return StreamId{ .ms = ms, .seq = last.seq +| 1 };
            }
            const seq = std.fmt.parseInt(u64, seq_str, 10) catch return error.InvalidStreamId;
            return StreamId{ .ms = ms, .seq = seq };
        }

        /// Compare two stream IDs
        pub fn lessThan(a: StreamId, b: StreamId) bool {
            if (a.ms != b.ms) return a.ms < b.ms;
            return a.seq < b.seq;
        }

        /// Check if two stream IDs are equal
        pub fn equals(a: StreamId, b: StreamId) bool {
            return a.ms == b.ms and a.seq == b.seq;
        }

        /// Format ID as "ms-seq" string
        pub fn format(self: StreamId, allocator: std.mem.Allocator) ![]const u8 {
            return std.fmt.allocPrint(allocator, "{d}-{d}", .{ self.ms, self.seq });
        }
    };

    /// Single entry in a stream
    pub const StreamEntry = struct {
        id: StreamId,
        /// Field-value pairs stored as flat array: [field1, value1, field2, value2, ...]
        fields: std.ArrayList([]const u8),

        pub fn deinit(self: *StreamEntry, allocator: std.mem.Allocator) void {
            for (self.fields.items) |item| {
                allocator.free(item);
            }
            self.fields.deinit(allocator);
        }
    };

    /// Pending entry in a consumer group
    pub const PendingEntry = struct {
        id: StreamId,
        consumer: []const u8,
        delivery_time: i64, // Unix timestamp in ms
        delivery_count: u64,

        pub fn deinit(self: *PendingEntry, allocator: std.mem.Allocator) void {
            allocator.free(self.consumer);
        }
    };

    /// Consumer in a consumer group
    pub const Consumer = struct {
        name: []const u8,
        pending: std.ArrayList(StreamId), // IDs of messages pending acknowledgment
        last_attempted_time: i64, // Milliseconds since epoch - last XREADGROUP/XCLAIM attempt (for 'idle')
        last_successful_time: i64, // Milliseconds since epoch - last successful operation (for 'inactive')
        creation_time: i64, // Milliseconds since epoch - consumer creation time

        pub fn deinit(self: *Consumer, allocator: std.mem.Allocator) void {
            allocator.free(self.name);
            self.pending.deinit(allocator);
        }
    };

    /// Consumer group for stream
    pub const ConsumerGroup = struct {
        name: []const u8,
        last_delivered_id: StreamId, // Last ID delivered to any consumer
        consumers: std.StringHashMap(Consumer), // consumer_name -> Consumer
        pending: std.ArrayList(PendingEntry), // All pending entries across all consumers
        entries_read: u64, // Logical read counter - total entries delivered to this group
        creation_time: i64, // Milliseconds since epoch - group creation time
        arbitrary_start: bool, // True if group started at arbitrary position (affects lag calculation)

        pub fn deinit(self: *ConsumerGroup, allocator: std.mem.Allocator) void {
            allocator.free(self.name);
            var it = self.consumers.valueIterator();
            while (it.next()) |consumer| {
                var copy = consumer.*;
                copy.deinit(allocator);
            }
            self.consumers.deinit();
            for (self.pending.items) |*entry| {
                entry.deinit(allocator);
            }
            self.pending.deinit(allocator);
        }
    };

    /// A single tracked idempotent ID (iid) for one producer.
    pub const IdmpRecord = struct {
        entry_id: StreamId,
        added_at: i64, // Unix timestamp in seconds when this iid was recorded
    };

    /// Per-producer idempotency tracking: iid -> IdmpRecord, plus FIFO insertion
    /// order (oldest first) used for duration/maxsize-based eviction.
    pub const ProducerIdmp = struct {
        iids: std.StringHashMapUnmanaged(IdmpRecord) = .{},
        /// FIFO of iid strings in insertion order. Slices are owned by `iids`'
        /// keys (not duplicated here) — do not free through this list directly.
        order: std.ArrayList([]const u8) = .empty,

        pub fn deinit(self: *ProducerIdmp, allocator: std.mem.Allocator) void {
            var it = self.iids.keyIterator();
            while (it.next()) |k| allocator.free(k.*);
            self.iids.deinit(allocator);
            self.order.deinit(allocator);
        }
    };

    /// Stream value with optional expiration
    /// Ordered log of entries with unique IDs
    pub const StreamValue = struct {
        entries: std.ArrayList(StreamEntry),
        last_id: ?StreamId,
        expires_at: ?i64,
        consumer_groups: std.StringHashMap(ConsumerGroup), // group_name -> ConsumerGroup
        entries_added: u64, // Total entries ever added to this stream (for lag calculation)
        max_deleted_entry_id: StreamId, // Highest deleted entry ID (for compaction tracking)
        // IDMP (Idempotent Message Processing) configuration (Redis 8.6+)
        idmp_duration_sec: u32 = 100, // Default: 100 seconds (range: 1-86400)
        idmp_maxsize: u32 = 100, // Default: 100 entries per producer (range: 1-10000)
        /// producer_id -> ProducerIdmp (owns the producer_id key string)
        idmp_producers: std.StringHashMapUnmanaged(ProducerIdmp) = .{},
        idmp_iids_added: u64 = 0, // Lifetime count of messages recorded with an iid
        idmp_iids_duplicates: u64 = 0, // Lifetime count of duplicates prevented

        pub fn deinit(self: *StreamValue, allocator: std.mem.Allocator) void {
            for (self.entries.items) |*entry| {
                entry.deinit(allocator);
            }
            self.entries.deinit(allocator);

            var it = self.consumer_groups.valueIterator();
            while (it.next()) |group| {
                var copy = group.*;
                copy.deinit(allocator);
            }
            self.consumer_groups.deinit();

            var pit = self.idmp_producers.iterator();
            while (pit.next()) |entry| {
                allocator.free(entry.key_ptr.*);
                entry.value_ptr.deinit(allocator);
            }
            self.idmp_producers.deinit(allocator);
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

    /// Whether the value has expired as a whole, or as a hash that has no field left.
    pub fn isExpired(self: *const Value, now: i64) bool {
        if (self.getExpiration()) |expires_at| if (expires_at <= now) return true;
        return self.* == .hash and self.hash.data.count(now) == 0;
    }
};

comptime {
    assert(@sizeOf(Value) <= 208);
}

/// Estimate memory usage in bytes for a stored key/value pair, including
/// key and entry overhead. Shared by MEMORY USAGE and CLUSTER SLOT-STATS
/// (memory-bytes metric) so both report consistent numbers.
pub fn estimateValueMemory(key: []const u8, value: *const Value) usize {
    const key_overhead: usize = 48; // HashMap entry overhead
    const ttl_overhead: usize = 8; // Optional i64
    const data_size: usize = switch (value.*) {
        .string => |s| s.data.len + 24, // String struct + data
        .list => |l| l.data.count() * (@sizeOf([]const u8) + 32) + 64, // ArrayList + items
        .set => |s| s.data.count() * 64 + 128,
        .hash => |h| h.data.storedCount() * 128 + 128,
        .sorted_set => |zs| zs.data.count() * 160 + 256, // Member + score + indices
        .stream => |s| s.entries.items.len * 256 + 512, // Entry struct + metadata
        .hyperloglog => @sizeOf(HyperLogLog.Registers),
        .json => 512, // JSON tree * 6 bits
        .timeseries => |ts| ts.samples.items.len * 16 + 512, // DataPoint + metadata
        .bloom => |bf| blk: {
            var total: usize = 256; // Bloom struct overhead
            for (bf.filters.items) |filter| {
                total += filter.bits.len;
            }
            break :blk total;
        },
        .cuckoo => |cf| blk: {
            var total: usize = 256; // Cuckoo struct overhead
            for (cf.filters.items) |filter| {
                for (filter.buckets) |bucket| {
                    total += bucket.fingerprints.len;
                }
            }
            break :blk total;
        },
        .count_min_sketch => |cms| 256 + (cms.depth * cms.width * @sizeOf(u64)), // struct + counters
        .top_k => |tk| 256 + (tk.depth * tk.width * (@sizeOf(u8) + @sizeOf(u64))) + (tk.k * 64), // struct + hash table + heap
        .t_digest => |td| 256 + (td.centroids.items.len * (@sizeOf(f64) + @sizeOf(u64))), // struct + centroids
        .vector_set => |vs| 256 + (vs.vectors.count() * vs.dimensionality * @sizeOf(f32)), // struct + vectors
    };
    return key.len + key_overhead + ttl_overhead + data_size;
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
    /// What all databases of a server share. The fields up to `functions` point into it.
    server: *ServerState,
    config: *Config,
    acl: ?*ACLStore,
    cluster: *ClusterState,
    sentinel: *SentinelState,
    functions: *FunctionStore,
    search: SearchStore, // Search index storage
    cuckoo_load_contexts: std.StringHashMap(*cuckoo_mod.CuckooFilterValue.LoadContext), // Load contexts for CF.LOADCHUNK
    bloom_load_contexts: std.StringHashMap(*bloom_mod.BloomFilterValue.LoadContext), // Load contexts for BF.LOADCHUNK
    mutex: std.Io.Mutex,
    blocking_queue: BlockingQueue, // Clients blocked on XREAD/XREADGROUP BLOCK
    lru_clock: LRUClock, // LRU clock for eviction policies
    lfu_counter: LFUCounter, // LFU counter for eviction policies
    lfu_last_access: std.AutoHashMap(u64, i64), // LFU last access timestamps in milliseconds (key hash -> time_ms)
    pubsub_state: ?*pubsub_mod.PubSub, // Optional pubsub state for firing notifications (set by server after init)
    /// How the commands of a server take turns. Null outside a server.
    turn: ?*CommandTurn = null,
    key_versions: std.StringHashMap(u64), // Per-key modification counters (OBJECT VERSION, Redis 7.4)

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
            .acl = server.acl,
            .cluster = &server.cluster,
            .sentinel = &server.sentinel,
            .functions = &server.functions,
            .search = try SearchStore.init(allocator, io),
            .cuckoo_load_contexts = .init(allocator),
            .bloom_load_contexts = .init(allocator),
            .mutex = .init,
            .blocking_queue = BlockingQueue.init(allocator),
            .lru_clock = LRUClock.init(allocator),
            .lfu_counter = LFUCounter.init(allocator, io),
            .lfu_last_access = .init(allocator),
            .pubsub_state = null,
            .key_versions = .init(allocator),
        };
        assert(storage.data.count() == 0);
    }

    /// What belongs to the keys, and goes with them when two databases trade places.
    const swapped_fields = [_][]const u8{
        "data",
        "search",
        "cuckoo_load_contexts",
        "bloom_load_contexts",
        "lru_clock",
        "lfu_counter",
        "lfu_last_access",
        "key_versions",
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

    /// Increment the evicted keys counter atomically
    fn incrementEvictedKeys(self: *Storage) void {
        var current = self.server.evicted_keys.load(.monotonic);
        while (!self.server.evicted_keys.compareAndSwapWeak(current, current + 1, .monotonic, .monotonic)) |new_current| {
            current = new_current;
        }
    }

    /// Update lazyfree flags from config values.
    /// Called by CONFIG SET handlers for the 3 lazyfree-lazy-* parameters.
    /// Update the default ACL user's password when requirepass changes.
    /// Pass empty string to restore nopass behavior.
    pub fn updateRequirepass(self: *Storage, password: []const u8) void {
        if (self.acl) |acl_store| {
            acl_store.updateDefaultUserPassword(password) catch |err| {
                std.log.warn("Storage: failed to update requirepass in ACL: {any}", .{err});
            };
        }
    }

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

    /// Record the last access time for a key (in milliseconds) for LFU decay tracking
    /// Should be called when a key is accessed
    pub fn setKeyAccessTime(self: *Storage, key: []const u8, time_ms: i64) !void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        const key_hash = std.hash_map.hashString(key);
        try self.lfu_last_access.put(key_hash, time_ms);
    }

    /// Apply LFU decay to a key's frequency counter based on elapsed time.
    /// Decay formula: counter -= (current_time_ms - last_access_time_ms) / (lfu_decay_time * 60000)
    /// Counter is clamped to minimum of 0
    pub fn applyLfuDecay(self: *Storage, key: []const u8) !void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        // Get last access time for this key
        const key_hash = std.hash_map.hashString(key);
        const last_access_ms = self.lfu_last_access.get(key_hash) orelse {
            // If not tracked, just skip decay
            return;
        };

        const now_ms = self.nowMs();
        const time_elapsed_ms = now_ms - last_access_ms;

        // If time_elapsed is negative or zero, no decay
        if (time_elapsed_ms <= 0) {
            return;
        }

        // Get lfu-decay-time from config (in minutes, default 1)
        const decay_time_str = (self.config.getAsString(self.allocator, "lfu-decay-time") catch null);
        defer if (decay_time_str) |s| self.allocator.free(s);

        const decay_time_minutes: i64 = if (decay_time_str) |s|
            numbers.parseInt(i64, s) catch 1
        else
            1; // Default to 1 minute

        // Convert decay time to milliseconds
        const decay_time_ms = decay_time_minutes * 60 * 1000;
        if (decay_time_ms <= 0) {
            return; // Decay time not properly configured
        }

        // Get current counter
        const current_counter = self.lfu_counter.getCounter(key);

        // Calculate decay: counter_decrease = elapsed_ms / decay_time_ms
        const decay_amount: u8 = @intCast(std.math.min(
            current_counter,
            @as(u32, @intCast(time_elapsed_ms / decay_time_ms)),
        ));

        // Apply decay: never go below 0
        const new_counter: u8 = current_counter - decay_amount;

        try self.lfu_counter.counters.put(key, new_counter);
    }

    fn freeKeyVersions(self: *Storage) void {
        var it = self.key_versions.keyIterator();
        while (it.next()) |key| self.allocator.free(key.*);
        self.key_versions.clearRetainingCapacity();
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
        self.lru_clock.deinit();
        self.lfu_counter.deinit();
        self.lfu_last_access.deinit();
        self.freeKeyVersions();
        self.key_versions.deinit();
        self.* = undefined;
    }

    /// Check if memory limit is exceeded and evict keys if needed
    /// Returns error.OOM if noeviction policy and memory limit reached
    /// This should be called before write commands that grow memory
    pub fn checkMemoryLimitAndEvict(self: *Storage, command_name: []const u8) !void {
        assert(command_name.len > 0); // Precondition: callers always pass a real command name.

        // Get maxmemory config (0 = unlimited)
        const maxmemory_str = self.config.getAsString(self.allocator, "maxmemory") catch return; // Continue if not set
        defer if (maxmemory_str) |s| self.allocator.free(s);

        if (maxmemory_str == null) return; // No limit configured

        const maxmemory_i64 = numbers.parseInt(i64, maxmemory_str.?) catch return;
        if (maxmemory_i64 <= 0) return; // 0 or negative = unlimited
        const maxmemory: usize = @intCast(maxmemory_i64);

        // Get current memory usage
        const current_memory = self.server.memory_tracker.current_allocated;
        if (current_memory <= maxmemory) {
            return; // Memory OK
        }

        // Get eviction policy
        const policy_str_owned = self.config.getAsString(self.allocator, "maxmemory-policy") catch {
            return error.OOM; // Default to noeviction if not set
        };
        defer if (policy_str_owned) |s| self.allocator.free(s);

        const policy_str = policy_str_owned orelse {
            return error.OOM; // No policy configured, default to noeviction
        };

        const policy = EvictionPolicy.parse(policy_str) orelse {
            return error.OOM; // Invalid policy string
        };

        // Check if this command grows memory
        if (!eviction_mod.isMemoryGrowingCommand(command_name)) {
            return; // Commands that don't grow memory (GET, DEL, etc.) are always allowed
        }

        // Handle noeviction policy
        if (policy == .noeviction) {
            return error.OOM; // Return error immediately
        }

        // Attempt to evict keys until memory is under limit
        const max_evictions: usize = 100; // Safety limit to prevent infinite loop
        var evictions: usize = 0;

        while (evictions < max_evictions) {
            // Recheck memory after each eviction
            const current = self.server.memory_tracker.current_allocated;
            if (current <= maxmemory) {
                assert(evictions <= max_evictions); // Postcondition: eviction loop stayed in bound.
                return; // Success!
            }

            // Try to evict one key
            const evicted_before = self.getEvictedKeysCount();
            const evicted = try self.evictOneKey(policy);
            if (!evicted) {
                // No more keys can be evicted
                return error.OOM;
            }

            evictions += 1;
            // Two independent counters (local loop count, storage-wide stat) agree.
            assert(self.getEvictedKeysCount() == evicted_before + 1);
        }

        // If we exhausted max_evictions and memory still high, return error
        assert(evictions == max_evictions); // Postcondition: only this path exits at the bound.
        return error.OOM;
    }

    /// Helper to remove LFU tracking for a key by its string value
    /// Must be called before key is freed
    inline fn cleanupLfuTracking(self: *Storage, key: []const u8) void {
        const key_hash = std.hash_map.hashString(key);
        _ = self.lfu_last_access.remove(key_hash);
    }

    /// Drop what the database keeps about a key beside its value.
    pub fn forgetKey(self: *Storage, key: []const u8) void {
        self.cleanupLfuTracking(key);
        self.lfu_counter.remove(key);
        self.lru_clock.remove(key);
        if (self.key_versions.fetchRemove(key)) |version| self.allocator.free(version.key);
    }

    /// Remove a key and free it with its value.
    pub fn destroyKey(self: *Storage, key: []const u8) void {
        self.forgetKey(key);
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
        self.forgetKey(key);
        const kv = self.data.map.fetchRemove(key) orelse return;
        self.allocator.free(kv.key);
        self.server.lazyfree_task.submit(.{ .value = kv.value });
    }

    /// Remove all keys, and free them at once or let another thread do it.
    pub fn destroyAll(self: *Storage, when: enum { now, later }) void {
        var keys = self.data.takeAll();
        self.lru_clock.clear();
        self.lfu_last_access.clearRetainingCapacity();
        self.lfu_counter.clear();
        self.freeKeyVersions();
        if (when == .later) return self.server.lazyfree_task.submit(.{ .keys = keys });
        freeKeys(self.allocator, &keys);
    }

    fn freeKeys(gpa: std.mem.Allocator, keys: *KeyMap.Map) void {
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
        // Nothing may fail once the value has left its place
        const owned_key = try gpa.dupe(u8, target_key);
        errdefer gpa.free(owned_key);
        try target.data.map.ensureUnusedCapacity(1);
        target.destroyKey(target_key);
        const kv = self.data.fetchRemove(key).?;
        gpa.free(kv.key);
        target.data.put(owned_key, kv.value) catch unreachable; // There is place for it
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
        _ = self.server.expired_keys.fetchAdd(1, .monotonic);
        const is_lazy = self.server.lazy_expire.load(.acquire);
        if (is_lazy) self.destroyKeyLater(key) else self.destroyKey(key);
    }

    /// Helper to delete a key and fire evicted notification
    /// Fires evicted event before deletion if notifications are enabled and pubsub available
    /// When lazyfree-lazy-eviction is enabled, the value is freed asynchronously.
    /// Returns true if key was deleted, false otherwise
    fn deleteKeyWithEvictionNotification(self: *Storage, key: []const u8) bool {
        if (!self.data.contains(key)) return false;
        self.notify(.evicted, "evicted", key);
        self.incrementEvictedKeys(); // Increment evicted counter
        const is_lazy = self.server.lazy_eviction.load(.acquire);
        if (is_lazy) self.destroyKeyLater(key) else self.destroyKey(key);
        return true;
    }

    /// Evict a single key according to the eviction policy
    /// Returns true if a key was evicted, false if no candidates available
    fn evictOneKey(self: *Storage, policy: EvictionPolicy) !bool {
        // Get configurable sample size from maxmemory-samples config (default 5, range 1-10)
        const samples_str = (self.config.getAsString(self.allocator, "maxmemory-samples") catch null);
        defer if (samples_str) |s| self.allocator.free(s);

        const sample_size: usize = if (samples_str) |s| std.fmt.parseInt(usize, s, 10) catch 5 else 5;

        switch (policy) {
            .noeviction => return false, // Should not be called with noeviction
            .allkeys_lru => {
                // Sample N keys and find LRU
                var candidates = std.ArrayList([]const u8).empty;
                defer candidates.deinit();

                var it = self.data.keyIterator();
                var count: usize = 0;
                while (it.next()) |key_ptr| : (count += 1) {
                    if (count >= sample_size) break;
                    try candidates.append(key_ptr.*);
                }

                if (candidates.items.len == 0) {
                    return false; // No keys to evict
                }

                // Find key with max idle time (oldest LRU)
                var oldest_key: ?[]const u8 = null;
                var max_idle: u32 = 0;

                for (candidates.items) |key| {
                    const idle_time = self.lru_clock.getIdleTime(key) orelse 0;
                    if (oldest_key == null or idle_time > max_idle) {
                        oldest_key = key;
                        max_idle = idle_time;
                    }
                }

                if (oldest_key) |key| {
                    // Delete the key with eviction notification
                    if (self.deleteKeyWithEvictionNotification(key)) {
                        self.lru_clock.remove(key);
                        return true;
                    }
                }

                return false;
            },
            .volatile_lru => {
                // Sample N keys with TTL and find LRU
                var candidates = std.ArrayList([]const u8).empty;
                defer candidates.deinit();

                var it = self.data.iterator();
                var count: usize = 0;
                while (it.next()) |entry| {
                    // Only consider keys with expiration
                    const has_expiry = switch (entry.value_ptr.*) {
                        .string => |s| s.expires_at != null,
                        .list => |l| l.expires_at != null,
                        .set => |s| s.expires_at != null,
                        .sorted_set => |ss| ss.expires_at != null,
                        .hash => |h| h.expires_at != null,
                        .stream => |s| s.expires_at != null,
                        .hyperloglog => |hll| hll.expires_at != null,
                        .json => |j| j.expires_at != null,
                        .timeseries => |ts| ts.expires_at != null,
                        .bloom_filter => |bf| bf.expires_at != null,
                        .cuckoo_filter => |cf| cf.expires_at != null,
                        .count_min_sketch => |cms| cms.expires_at != null,
                        .topk => |tk| tk.expires_at != null,
                        .tdigest => |td| td.expires_at != null,
                        .vector_set => |vs| vs.expires_at != null,
                    };

                    if (has_expiry) {
                        try candidates.append(entry.key_ptr.*);
                        count += 1;
                        if (count >= sample_size) break;
                    }
                }

                if (candidates.items.len == 0) {
                    return false; // No keys with TTL
                }

                // Find key with max idle time
                var oldest_key: ?[]const u8 = null;
                var max_idle: u32 = 0;

                for (candidates.items) |key| {
                    const idle_time = self.lru_clock.getIdleTime(key) orelse 0;
                    if (oldest_key == null or idle_time > max_idle) {
                        oldest_key = key;
                        max_idle = idle_time;
                    }
                }

                if (oldest_key) |key| {
                    if (self.deleteKeyWithEvictionNotification(key)) {
                        self.lru_clock.remove(key);
                        self.lfu_counter.remove(key);
                        return true;
                    }
                }

                return false;
            },
            .allkeys_lfu => {
                // Sample N keys and find LFU (lowest frequency)
                var candidates = std.ArrayList([]const u8).empty;
                defer candidates.deinit();

                var it = self.data.keyIterator();
                var count: usize = 0;
                while (it.next()) |key_ptr| : (count += 1) {
                    if (count >= sample_size) break;
                    try candidates.append(key_ptr.*);
                }

                if (candidates.items.len == 0) {
                    return false;
                }

                // Find key with lowest frequency
                var lfu_key: ?[]const u8 = null;
                var min_freq: u8 = 255;

                for (candidates.items) |key| {
                    const freq = self.lfu_counter.getCounter(key);
                    if (lfu_key == null or freq < min_freq) {
                        lfu_key = key;
                        min_freq = freq;
                    }
                }

                if (lfu_key) |key| {
                    if (self.deleteKeyWithEvictionNotification(key)) {
                        self.lru_clock.remove(key);
                        self.lfu_counter.remove(key);
                        return true;
                    }
                }

                return false;
            },
            .volatile_lfu => {
                // Sample N keys with TTL and find LFU
                var candidates = std.ArrayList([]const u8).empty;
                defer candidates.deinit();

                var it = self.data.iterator();
                var count: usize = 0;
                while (it.next()) |entry| {
                    const has_expiry = switch (entry.value_ptr.*) {
                        .string => |s| s.expires_at != null,
                        .list => |l| l.expires_at != null,
                        .set => |s| s.expires_at != null,
                        .sorted_set => |ss| ss.expires_at != null,
                        .hash => |h| h.expires_at != null,
                        .stream => |s| s.expires_at != null,
                        .hyperloglog => |hll| hll.expires_at != null,
                        .json => |j| j.expires_at != null,
                        .timeseries => |ts| ts.expires_at != null,
                        .bloom_filter => |bf| bf.expires_at != null,
                        .cuckoo_filter => |cf| cf.expires_at != null,
                        .count_min_sketch => |cms| cms.expires_at != null,
                        .topk => |tk| tk.expires_at != null,
                        .tdigest => |td| td.expires_at != null,
                        .vector_set => |vs| vs.expires_at != null,
                    };

                    if (has_expiry) {
                        try candidates.append(entry.key_ptr.*);
                        count += 1;
                        if (count >= sample_size) break;
                    }
                }

                if (candidates.items.len == 0) {
                    return false;
                }

                // Find key with lowest frequency
                var lfu_key: ?[]const u8 = null;
                var min_freq: u8 = 255;

                for (candidates.items) |key| {
                    const freq = self.lfu_counter.getCounter(key);
                    if (lfu_key == null or freq < min_freq) {
                        lfu_key = key;
                        min_freq = freq;
                    }
                }

                if (lfu_key) |key| {
                    if (self.deleteKeyWithEvictionNotification(key)) {
                        self.lru_clock.remove(key);
                        self.lfu_counter.remove(key);
                        return true;
                    }
                }

                return false;
            },
            .allkeys_random => {
                // Sample N keys and pick one randomly
                var candidates = std.ArrayList([]const u8).empty;
                defer candidates.deinit();

                var it = self.data.keyIterator();
                var count: usize = 0;
                while (it.next()) |key_ptr| : (count += 1) {
                    if (count >= sample_size) break;
                    try candidates.append(key_ptr.*);
                }

                if (candidates.items.len == 0) {
                    return false;
                }

                // Pick a random key
                var prng = std.Random.DefaultPrng.init(@bitCast(clock.unix_ns(self.io)));
                const rand = prng.random();
                const idx = rand.intRangeAtMost(usize, 0, candidates.items.len - 1);
                const key = candidates.items[idx];

                if (self.deleteKeyWithEvictionNotification(key)) {
                    self.lru_clock.remove(key);
                    self.lfu_counter.remove(key);
                    return true;
                }

                return false;
            },
            .volatile_random => {
                // Sample N keys with TTL and pick one randomly
                var candidates = std.ArrayList([]const u8).empty;
                defer candidates.deinit();

                var it = self.data.iterator();
                var count: usize = 0;
                while (it.next()) |entry| {
                    const has_expiry = switch (entry.value_ptr.*) {
                        .string => |s| s.expires_at != null,
                        .list => |l| l.expires_at != null,
                        .set => |s| s.expires_at != null,
                        .sorted_set => |ss| ss.expires_at != null,
                        .hash => |h| h.expires_at != null,
                        .stream => |s| s.expires_at != null,
                        .hyperloglog => |hll| hll.expires_at != null,
                        .json => |j| j.expires_at != null,
                        .timeseries => |ts| ts.expires_at != null,
                        .bloom_filter => |bf| bf.expires_at != null,
                        .cuckoo_filter => |cf| cf.expires_at != null,
                        .count_min_sketch => |cms| cms.expires_at != null,
                        .topk => |tk| tk.expires_at != null,
                        .tdigest => |td| td.expires_at != null,
                        .vector_set => |vs| vs.expires_at != null,
                    };

                    if (has_expiry) {
                        try candidates.append(entry.key_ptr.*);
                        count += 1;
                        if (count >= sample_size) break;
                    }
                }

                if (candidates.items.len == 0) {
                    return false;
                }

                // Pick a random key
                var prng = std.Random.DefaultPrng.init(@bitCast(clock.unix_ns(self.io)));
                const rand = prng.random();
                const idx = rand.intRangeAtMost(usize, 0, candidates.items.len - 1);
                const key = candidates.items[idx];

                if (self.deleteKeyWithEvictionNotification(key)) {
                    self.lru_clock.remove(key);
                    self.lfu_counter.remove(key);
                    return true;
                }

                return false;
            },
            .volatile_ttl => {
                // Sample N keys with TTL and evict one with soonest expiration
                var candidates = std.ArrayList(struct { key: []const u8, ttl: i64 }).empty;
                defer candidates.deinit();

                const now_ms = self.nowMs();
                var it = self.data.iterator();
                var count: usize = 0;
                while (it.next()) |entry| {
                    const expires_at: ?i64 = switch (entry.value_ptr.*) {
                        .string => |s| s.expires_at,
                        .list => |l| l.expires_at,
                        .set => |s| s.expires_at,
                        .sorted_set => |ss| ss.expires_at,
                        .hash => |h| h.expires_at,
                        .stream => |s| s.expires_at,
                        .hyperloglog => |hll| hll.expires_at,
                        .json => |j| j.expires_at,
                        .timeseries => |ts| ts.expires_at,
                        .bloom_filter => |bf| bf.expires_at,
                        .cuckoo_filter => |cf| cf.expires_at,
                        .count_min_sketch => |cms| cms.expires_at,
                        .topk => |tk| tk.expires_at,
                        .tdigest => |td| td.expires_at,
                        .vector_set => |vs| vs.expires_at,
                    };

                    if (expires_at) |exp| {
                        try candidates.append(.{ .key = entry.key_ptr.*, .ttl = exp - now_ms });
                        count += 1;
                        if (count >= sample_size) break;
                    }
                }

                if (candidates.items.len == 0) {
                    return false;
                }

                // Find key with soonest expiration (lowest TTL)
                var soonest_key: ?[]const u8 = null;
                var min_ttl: i64 = std.math.maxInt(i64);

                for (candidates.items) |candidate| {
                    if (soonest_key == null or candidate.ttl < min_ttl) {
                        soonest_key = candidate.key;
                        min_ttl = candidate.ttl;
                    }
                }

                if (soonest_key) |key| {
                    if (self.deleteKeyWithEvictionNotification(key)) {
                        self.lru_clock.remove(key);
                        self.lfu_counter.remove(key);
                        return true;
                    }
                }

                return false;
            },
        }
    }

    /// Increment the modification counter for a key.
    /// Creates the counter starting at 1 if this is the first tracked write.
    /// Caller must NOT hold self.mutex (this method acquires it internally through the call path).
    /// This method is called while mutex is already held by the public write methods.
    fn bumpKeyVersionLocked(self: *Storage, key: []const u8) void {
        const gop = self.key_versions.getOrPut(key) catch return;
        if (gop.found_existing) {
            gop.value_ptr.* +%= 1; // wrapping add to avoid overflow
        } else {
            // New entry: duplicate key string for ownership
            const owned_key = self.allocator.dupe(u8, key) catch {
                // On OOM, remove the half-inserted entry
                _ = self.key_versions.remove(key);
                return;
            };
            gop.key_ptr.* = owned_key;
            gop.value_ptr.* = 1;
        }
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
        if (self.data.map.contains(key)) self.bumpKeyVersionLocked(key);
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

    /// Get current Unix timestamp in milliseconds
    /// Return the number of keys in storage (excluding expired)
    pub fn dbSize(self: *Storage) usize {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        const now = self.nowMs();
        var count: usize = 0;
        var it = self.data.iterator();
        while (it.next()) |entry| {
            if (!entry.value_ptr.isExpired(now)) count += 1;
        }
        return count;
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

    // ── Stream operations ─────────────────────────────────────────────────────

    /// Drop iids at the front of `producer`'s FIFO order that have aged past
    /// `duration_sec`. Order is chronological (oldest first), so this stops at
    /// the first non-expired entry.
    fn idmpPurgeExpired(allocator: std.mem.Allocator, producer: *Value.ProducerIdmp, duration_sec: u32, now_ms: i64) void {
        const duration_ms: i64 = @as(i64, duration_sec) * 1000;
        while (producer.order.items.len > 0) {
            const oldest_iid = producer.order.items[0];
            const rec = producer.iids.get(oldest_iid) orelse {
                _ = producer.order.orderedRemove(0);
                continue;
            };
            if (now_ms - rec.added_at >= duration_ms) {
                _ = producer.order.orderedRemove(0);
                if (producer.iids.fetchRemove(oldest_iid)) |kv| {
                    allocator.free(kv.key);
                }
            } else break;
        }
    }

    /// Evict oldest iids until `producer` has room for one more, honoring
    /// maxsize as a hard cap (stronger than duration-based expiry).
    fn idmpEvictOldestIfFull(allocator: std.mem.Allocator, producer: *Value.ProducerIdmp, maxsize: u32) void {
        while (producer.iids.count() >= maxsize and producer.order.items.len > 0) {
            const oldest_iid = producer.order.orderedRemove(0);
            if (producer.iids.fetchRemove(oldest_iid)) |kv| {
                allocator.free(kv.key);
            }
        }
    }

    /// Check whether (producer_id, iid) was already recorded for this stream.
    /// Purges expired iids for the producer as a side effect. Returns the
    /// original entry ID if this is a duplicate (and bumps the duplicate
    /// counter), or null if the (producer_id, iid) pair is new.
    fn checkIdmpDuplicate(self: *Storage, stream_val: *Value.StreamValue, producer_id: []const u8, iid: []const u8, now_ms: i64) ?Value.StreamId {
        const producer = stream_val.idmp_producers.getPtr(producer_id) orelse return null;
        idmpPurgeExpired(self.allocator, producer, stream_val.idmp_duration_sec, now_ms);
        const rec = producer.iids.get(iid) orelse return null;
        stream_val.idmp_iids_duplicates += 1;
        return rec.entry_id;
    }

    /// Record a newly-assigned entry ID under (producer_id, iid) for future
    /// deduplication, evicting expired/overflow iids for that producer first.
    fn recordIdmp(self: *Storage, stream_val: *Value.StreamValue, producer_id: []const u8, iid: []const u8, entry_id: Value.StreamId, now_ms: i64) !void {
        const gop = try stream_val.idmp_producers.getOrPut(self.allocator, producer_id);
        if (!gop.found_existing) {
            gop.key_ptr.* = try self.allocator.dupe(u8, producer_id);
            gop.value_ptr.* = .{};
        }
        const producer = gop.value_ptr;
        idmpPurgeExpired(self.allocator, producer, stream_val.idmp_duration_sec, now_ms);
        idmpEvictOldestIfFull(self.allocator, producer, stream_val.idmp_maxsize);

        const owned_iid = try self.allocator.dupe(u8, iid);
        errdefer self.allocator.free(owned_iid);
        try producer.iids.put(self.allocator, owned_iid, .{ .entry_id = entry_id, .added_at = now_ms });
        try producer.order.append(self.allocator, owned_iid);
        stream_val.idmp_iids_added += 1;
    }

    /// Free all tracked producer/iid state for a stream (used by XCFGSET when
    /// IDMP-DURATION or IDMP-MAXSIZE actually change).
    fn clearIdmpMap(allocator: std.mem.Allocator, stream_val: *Value.StreamValue) void {
        var it = stream_val.idmp_producers.iterator();
        while (it.next()) |entry| {
            allocator.free(entry.key_ptr.*);
            entry.value_ptr.deinit(allocator);
        }
        stream_val.idmp_producers.clearAndFree(allocator);
    }

    /// Add entry to stream with auto-generated or explicit ID.
    /// Returns the assigned StreamId or null if NOMKSTREAM and key doesn't exist.
    /// Other errors indicate invalid IDs or type mismatches.
    pub fn xadd(
        self: *Storage,
        key: []const u8,
        id_str: []const u8,
        fields: []const []const u8,
        expires_at: ?i64,
        opts: XAddOptions,
    ) error{ WrongType, OutOfMemory, InvalidStreamId, StreamIdTooSmall, Overflow, InvalidCharacter }!?Value.StreamId {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        const now = self.nowMs();

        const existing = self.data.getPtr(key);
        if (existing == null and opts.nomkstream) return null;
        const value = existing orelse try self.data.add(key, .{ .stream = .{
            .entries = .empty,
            .last_id = null,
            .expires_at = expires_at,
            .consumer_groups = .init(self.allocator),
            .entries_added = 0,
            .max_deleted_entry_id = .{ .ms = 0, .seq = 0 },
        } });
        // Without the entry that was to be added, there is no stream either.
        errdefer if (existing == null) self.destroyKey(key);

        switch (value.*) {
            .stream => |*stream_val| {
                // Resolve IDMP producer/idempotent IDs up front so a duplicate
                // can short-circuit before any entry is created.
                var idmp_iid_buf: [16]u8 = undefined;
                var idmp_pid: []const u8 = "";
                var idmp_iid: []const u8 = "";
                if (opts.idmp) |mode| {
                    switch (mode) {
                        .manual => |m| {
                            idmp_pid = m.producer_id;
                            idmp_iid = m.idempotent_id;
                        },
                        .auto => |a| {
                            idmp_pid = a.producer_id;
                            var hasher = std.hash.Wyhash.init(0);
                            for (fields) |f| hasher.update(f);
                            idmp_iid = std.fmt.bufPrint(
                                &idmp_iid_buf,
                                "{x:0>16}",
                                .{hasher.final()},
                            ) catch unreachable; // u64 hash is exactly 16 hex chars, buf is 16
                        },
                    }
                    if (self.checkIdmpDuplicate(stream_val, idmp_pid, idmp_iid, now)) |existing_id| {
                        return existing_id;
                    }
                }

                // Parse and validate ID
                const id = try Value.StreamId.parse(self.nowMs(), id_str, stream_val.last_id);

                // Validate ID is greater than last_id
                if (stream_val.last_id) |last| {
                    if (!id.lessThan(last) and !id.equals(last)) {
                        // ok
                    } else {
                        return error.StreamIdTooSmall;
                    }
                }

                const minid = if (opts.minid_str) |text|
                    try Value.StreamId.parse(now, text, null)
                else
                    null;

                // Until the stream has them, the copies of the fields are freed here
                {
                    var owned_fields: std.ArrayList([]const u8) = .empty;
                    errdefer {
                        for (owned_fields.items) |f| self.allocator.free(f);
                        owned_fields.deinit(self.allocator);
                    }
                    try owned_fields.ensureTotalCapacityPrecise(self.allocator, fields.len);
                    for (fields) |field| {
                        owned_fields.appendAssumeCapacity(try self.allocator.dupe(u8, field));
                    }
                    try stream_val.entries.append(self.allocator, .{
                        .id = id,
                        .fields = owned_fields,
                    });
                }
                stream_val.last_id = id;
                stream_val.entries_added += 1;

                if (opts.idmp != null) {
                    try self.recordIdmp(stream_val, idmp_pid, idmp_iid, id, now);
                }

                // Apply trimming if requested
                if (opts.maxlen) |maxlen| {
                    _ = try self.xtrimByMaxlen(key, maxlen, opts.limit);
                }
                if (minid) |first| {
                    _ = try self.xtrimByMinId(key, first, opts.limit);
                }

                return id;
            },
            else => return error.WrongType,
        }
    }

    /// Get stream length (number of entries).
    /// Returns null if key doesn't exist, error.WrongType if not a stream.
    pub fn xlen(self: *Storage, key: []const u8) error{WrongType}!?usize {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        const entry = self.data.getEntry(key) orelse return null;

        switch (entry.value_ptr.*) {
            .stream => |*stream_val| return stream_val.entries.items.len,
            else => return error.WrongType,
        }
    }

    /// Get the last entry ID of a stream without touching keyspace stats.
    /// Returns null if the key doesn't exist, has expired, or is not a stream.
    /// Used for resolving "$" IDs in blocking XREAD operations.
    pub fn getStreamLastId(self: *Storage, key: []const u8) ?Value.StreamId {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        const entry = self.data.getEntry(key) orelse return null;

        return switch (entry.value_ptr.*) {
            .stream => |*stream_val| stream_val.last_id,
            else => null,
        };
    }

    /// Query range of stream entries by ID.
    /// Returns slice of (id, fields) tuples. Caller must free.
    /// start/end can be "-" (min) or "+" (max) or specific IDs.
    pub fn xrange(
        self: *Storage,
        allocator: std.mem.Allocator,
        key: []const u8,
        start_str: []const u8,
        end_str: []const u8,
        count: ?usize,
    ) error{ WrongType, OutOfMemory, InvalidStreamId, Overflow, InvalidCharacter }!?[]const Value.StreamEntry {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        const entry = self.data.getEntry(key) orelse return null;

        switch (entry.value_ptr.*) {
            .stream => |*stream_val| {
                // Parse start/end
                const start_id = if (std.mem.eql(u8, start_str, "-"))
                    Value.StreamId{ .ms = std.math.minInt(i64), .seq = 0 }
                else
                    try Value.StreamId.parse(self.nowMs(), start_str, null);

                const end_id = if (std.mem.eql(u8, end_str, "+"))
                    Value.StreamId{ .ms = std.math.maxInt(i64), .seq = std.math.maxInt(u64) }
                else
                    try Value.StreamId.parse(self.nowMs(), end_str, null);

                // Filter entries in range - just reference existing entries
                var result = std.ArrayList(Value.StreamEntry).empty;
                defer result.deinit(allocator);

                for (stream_val.entries.items) |entry_item| {
                    if ((start_id.lessThan(entry_item.id) or start_id.equals(entry_item.id)) and
                        (entry_item.id.lessThan(end_id) or entry_item.id.equals(end_id)))
                    {
                        try result.append(allocator, entry_item);
                        if (count) |c| {
                            // COUNT 0 means no limit (return all entries)
                            if (c > 0 and result.items.len >= c) break;
                        }
                    }
                }

                const owned_slice = try result.toOwnedSlice(allocator);
                return owned_slice;
            },
            else => return error.WrongType,
        }
    }

    /// Query range of stream entries in reverse order (newest to oldest).
    /// Returns slice of entries. Caller must free.
    /// start/end can be "+" (max) or "-" (min) or specific IDs.
    pub fn xrevrange(
        self: *Storage,
        allocator: std.mem.Allocator,
        key: []const u8,
        start_str: []const u8,
        end_str: []const u8,
        count: ?usize,
    ) error{ WrongType, OutOfMemory, InvalidStreamId, Overflow, InvalidCharacter }!?[]const Value.StreamEntry {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        const entry = self.data.getEntry(key) orelse return null;

        switch (entry.value_ptr.*) {
            .stream => |*stream_val| {
                // Parse start/end (note: start is max, end is min in XREVRANGE)
                const start_id = if (std.mem.eql(u8, start_str, "+"))
                    Value.StreamId{ .ms = std.math.maxInt(i64), .seq = std.math.maxInt(u64) }
                else
                    try Value.StreamId.parse(self.nowMs(), start_str, null);

                const end_id = if (std.mem.eql(u8, end_str, "-"))
                    Value.StreamId{ .ms = std.math.minInt(i64), .seq = 0 }
                else
                    try Value.StreamId.parse(self.nowMs(), end_str, null);

                // Filter entries in range (reverse order)
                var result = std.ArrayList(Value.StreamEntry).empty;
                defer result.deinit(allocator);

                var i = stream_val.entries.items.len;
                while (i > 0) {
                    i -= 1;
                    const entry_item = stream_val.entries.items[i];
                    if ((end_id.lessThan(entry_item.id) or end_id.equals(entry_item.id)) and
                        (entry_item.id.lessThan(start_id) or entry_item.id.equals(start_id)))
                    {
                        try result.append(allocator, entry_item);
                        if (count) |c| {
                            // COUNT 0 means no limit (return all entries)
                            if (c > 0 and result.items.len >= c) break;
                        }
                    }
                }

                const owned_slice = try result.toOwnedSlice(allocator);
                return owned_slice;
            },
            else => return error.WrongType,
        }
    }

    /// Delete specific entries from stream by ID.
    /// Returns number of entries deleted.
    pub fn xdel(
        self: *Storage,
        key: []const u8,
        ids: []const []const u8,
    ) error{ WrongType, OutOfMemory, InvalidStreamId, Overflow, InvalidCharacter }!usize {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        const entry = self.data.getEntry(key) orelse return 0;

        switch (entry.value_ptr.*) {
            .stream => |*stream_val| {
                // Parse IDs to delete
                var target_ids = try std.ArrayList(Value.StreamId).initCapacity(self.allocator, ids.len);
                defer target_ids.deinit(self.allocator);

                for (ids) |id_str| {
                    const id = try Value.StreamId.parse(self.nowMs(), id_str, null);
                    try target_ids.append(self.allocator, id);
                }

                // Remove matching entries
                var deleted: usize = 0;
                var i: usize = 0;
                while (i < stream_val.entries.items.len) {
                    const entry_id = stream_val.entries.items[i].id;
                    var should_delete = false;
                    for (target_ids.items) |target| {
                        if (entry_id.equals(target)) {
                            should_delete = true;
                            break;
                        }
                    }

                    if (should_delete) {
                        var removed = stream_val.entries.orderedRemove(i);
                        removed.deinit(self.allocator);
                        deleted += 1;
                    } else {
                        i += 1;
                    }
                }

                return deleted;
            },
            else => return error.WrongType,
        }
    }

    /// Trim stream to at most maxlen entries (delete oldest entries).
    /// Returns number of entries deleted. Does not respect limit when deleting.
    fn xtrimByMaxlen(
        self: *Storage,
        key: []const u8,
        maxlen: usize,
        limit: ?usize,
    ) !usize {
        const entry = self.data.getEntry(key) orelse return 0;

        switch (entry.value_ptr.*) {
            .stream => |*stream_val| {
                const current_len = stream_val.entries.items.len;
                if (current_len <= maxlen) return 0;

                var to_delete = current_len - maxlen;
                if (limit) |lim| {
                    to_delete = @min(to_delete, lim);
                }

                // Delete oldest entries
                for (0..to_delete) |_| {
                    var removed = stream_val.entries.orderedRemove(0);
                    removed.deinit(self.allocator);
                }

                return to_delete;
            },
            else => return error.WrongType,
        }
    }

    /// Trim stream to remove entries with ID strictly less than minid.
    /// Returns number of entries deleted.
    /// This is private and should only be called from xadd() which holds the lock.
    fn xtrimByMinId(
        self: *Storage,
        key: []const u8,
        minid: Value.StreamId,
        limit: ?usize,
    ) !usize {
        const entry = self.data.getEntry(key) orelse return 0;

        switch (entry.value_ptr.*) {
            .stream => |*stream_val| {
                var deleted: usize = 0;
                var i: usize = 0;

                // Find the first entry with ID >= minid
                while (i < stream_val.entries.items.len and stream_val.entries.items[i].id.lessThan(minid)) {
                    i += 1;
                    deleted += 1;

                    // Respect LIMIT if provided
                    if (limit) |lim| {
                        if (deleted >= lim) break;
                    }
                }

                // Delete entries from beginning up to index i
                for (0..i) |_| {
                    var removed = stream_val.entries.orderedRemove(0);
                    removed.deinit(self.allocator);
                }

                return deleted;
            },
            else => return error.WrongType,
        }
    }

    /// Trim stream to approximately maxlen entries (using MAXLEN strategy).
    /// Returns number of entries deleted.
    /// Public wrapper for backward compatibility and command dispatch.
    pub fn xtrim(
        self: *Storage,
        key: []const u8,
        maxlen: usize,
    ) !usize {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        return try self.xtrimByMaxlen(key, maxlen, null);
    }

    /// Public wrapper for xtrimByMaxlen with mutex.
    /// Returns number of entries deleted.
    pub fn xtrimMaxlen(
        self: *Storage,
        key: []const u8,
        maxlen: usize,
        limit: ?usize,
    ) !usize {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        return try self.xtrimByMaxlen(key, maxlen, limit);
    }

    /// Public wrapper for xtrimByMinId with mutex.
    /// Returns number of entries deleted.
    pub fn xtrimMinid(
        self: *Storage,
        key: []const u8,
        minid_str: []const u8,
        limit: ?usize,
    ) !usize {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        const minid = try Value.StreamId.parse(self.nowMs(), minid_str, null);
        return try self.xtrimByMinId(key, minid, limit);
    }

    /// Create a consumer group for a stream
    pub fn xgroupCreate(
        self: *Storage,
        key: []const u8,
        group_name: []const u8,
        id_str: []const u8,
        entries_read: ?u64,
    ) !void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        const entry = self.data.getEntry(key) orelse return error.NoKey;

        switch (entry.value_ptr.*) {
            .stream => |*stream_val| {
                // Check if group already exists
                if (stream_val.consumer_groups.contains(group_name)) {
                    return error.GroupExists;
                }

                // Parse starting ID
                const starting_id = if (std.mem.eql(u8, id_str, "$"))
                    stream_val.last_id orelse Value.StreamId{ .ms = 0, .seq = 0 }
                else if (std.mem.eql(u8, id_str, "0"))
                    Value.StreamId{ .ms = 0, .seq = 0 }
                else
                    try Value.StreamId.parse(self.nowMs(), id_str, null);

                // Determine if this is an arbitrary start (affects lag calculation).
                // When entries_read is explicitly provided, treat as non-arbitrary.
                const is_arbitrary = if (entries_read != null) false else blk: {
                    if (std.mem.eql(u8, id_str, "0")) break :blk false;
                    if (std.mem.eql(u8, id_str, "$")) break :blk false;
                    break :blk true;
                };

                // entries_read: use explicit value if provided, else derive from id position
                const effective_entries_read: u64 = if (entries_read) |er| er else if (std.mem.eql(u8, id_str, "$"))
                    stream_val.entries_added
                else
                    0;

                // Create consumer group
                const owned_name = try self.allocator.dupe(u8, group_name);
                errdefer self.allocator.free(owned_name);

                const now_ms = self.nowMs();

                try stream_val.consumer_groups.put(owned_name, Value.ConsumerGroup{
                    .name = owned_name,
                    .last_delivered_id = starting_id,
                    .consumers = std.StringHashMap(Value.Consumer).init(self.allocator),
                    .pending = std.ArrayList(Value.PendingEntry).empty,
                    .entries_read = effective_entries_read,
                    .creation_time = now_ms,
                    .arbitrary_start = is_arbitrary,
                });
            },
            else => return error.WrongType,
        }
    }

    /// Destroy a consumer group
    pub fn xgroupDestroy(
        self: *Storage,
        key: []const u8,
        group_name: []const u8,
    ) !bool {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        const entry = self.data.getEntry(key) orelse return false;

        switch (entry.value_ptr.*) {
            .stream => |*stream_val| {
                if (stream_val.consumer_groups.fetchRemove(group_name)) |kv| {
                    var group = kv.value;
                    group.deinit(self.allocator);
                    return true;
                }
                return false;
            },
            else => return error.WrongType,
        }
    }

    /// Set the last delivered ID for a consumer group
    pub fn xgroupSetId(
        self: *Storage,
        key: []const u8,
        group_name: []const u8,
        id_str: []const u8,
        entries_read: ?u64,
    ) !void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        const entry = self.data.getEntry(key) orelse return error.NoKey;

        switch (entry.value_ptr.*) {
            .stream => |*stream_val| {
                const group_ptr = stream_val.consumer_groups.getPtr(group_name) orelse return error.NoGroup;

                const new_id = if (std.mem.eql(u8, id_str, "$"))
                    stream_val.last_id orelse Value.StreamId{ .ms = 0, .seq = 0 }
                else
                    try Value.StreamId.parse(self.nowMs(), id_str, null);

                group_ptr.last_delivered_id = new_id;

                if (entries_read) |er| {
                    // ENTRIESREAD provided: set counter and enable accurate lag calculation
                    group_ptr.entries_read = er;
                    group_ptr.arbitrary_start = false;
                } else {
                    // No ENTRIESREAD: mark as arbitrary if not "0" or "$"
                    if (!std.mem.eql(u8, id_str, "0") and !std.mem.eql(u8, id_str, "$")) {
                        group_ptr.arbitrary_start = true;
                    }
                }
            },
            else => return error.WrongType,
        }
    }

    /// Create a consumer in a consumer group
    /// Returns true if consumer was created, false if it already exists
    pub fn xgroupCreateConsumer(
        self: *Storage,
        key: []const u8,
        group_name: []const u8,
        consumer_name: []const u8,
    ) !bool {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        const entry = self.data.getEntry(key) orelse return error.NoKey;

        switch (entry.value_ptr.*) {
            .stream => |*stream_val| {
                const group_ptr = stream_val.consumer_groups.getPtr(group_name) orelse return error.NoGroup;

                // Check if consumer already exists
                if (group_ptr.consumers.contains(consumer_name)) {
                    return false;
                }

                // Create consumer
                const owned_consumer_name = try self.allocator.dupe(u8, consumer_name);
                errdefer self.allocator.free(owned_consumer_name);

                const now_ms = self.nowMs();

                try group_ptr.consumers.put(owned_consumer_name, Value.Consumer{
                    .name = owned_consumer_name,
                    .pending = std.ArrayList(Value.StreamId).empty,
                    .last_attempted_time = now_ms,
                    .last_successful_time = now_ms,
                    .creation_time = now_ms,
                });

                return true;
            },
            else => return error.WrongType,
        }
    }

    /// Delete a consumer from a consumer group
    /// Returns the number of pending messages the consumer had (always 0 or more)
    pub fn xgroupDelConsumer(
        self: *Storage,
        key: []const u8,
        group_name: []const u8,
        consumer_name: []const u8,
    ) !i64 {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        const entry = self.data.getEntry(key) orelse return error.NoKey;

        switch (entry.value_ptr.*) {
            .stream => |*stream_val| {
                const group_ptr = stream_val.consumer_groups.getPtr(group_name) orelse return error.NoGroup;

                // Remove consumer if exists
                if (group_ptr.consumers.fetchRemove(consumer_name)) |kv| {
                    var consumer = kv.value;
                    const pending_count: i64 = @intCast(consumer.pending.items.len);

                    // Remove all pending entries for this consumer from the group's pending list
                    var i: usize = 0;
                    while (i < group_ptr.pending.items.len) {
                        if (std.mem.eql(u8, group_ptr.pending.items[i].consumer, consumer_name)) {
                            var removed_entry = group_ptr.pending.orderedRemove(i);
                            removed_entry.deinit(self.allocator);
                        } else {
                            i += 1;
                        }
                    }

                    consumer.deinit(self.allocator);
                    return pending_count;
                }

                return error.NoConsumer;
            },
            else => return error.WrongType,
        }
    }

    /// Read from a stream for a consumer group
    pub fn xreadgroup(
        self: *Storage,
        allocator: std.mem.Allocator,
        group_name: []const u8,
        consumer_name: []const u8,
        key: []const u8,
        id_str: []const u8,
        count: ?usize,
        noack: bool,
    ) !?std.ArrayList(Value.StreamEntry) {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        const entry = self.data.getEntry(key) orelse return null;

        switch (entry.value_ptr.*) {
            .stream => |*stream_val| {
                const group_ptr = stream_val.consumer_groups.getPtr(group_name) orelse return error.NoGroup;

                const now_ms = self.nowMs();

                // Get or create consumer
                const consumer_entry = try group_ptr.consumers.getOrPut(consumer_name);
                if (!consumer_entry.found_existing) {
                    const owned_consumer_name = try self.allocator.dupe(u8, consumer_name);
                    consumer_entry.key_ptr.* = owned_consumer_name;
                    consumer_entry.value_ptr.* = Value.Consumer{
                        .name = owned_consumer_name,
                        .pending = std.ArrayList(Value.StreamId).empty,
                        .last_attempted_time = now_ms,
                        .last_successful_time = now_ms,
                        .creation_time = now_ms,
                    };
                }

                // Update last_attempted_time for every XREADGROUP call
                consumer_entry.value_ptr.last_attempted_time = now_ms;

                // Determine starting ID
                const start_id = if (std.mem.eql(u8, id_str, ">")) blk: {
                    // Read new messages (greater than last delivered)
                    break :blk group_ptr.last_delivered_id;
                } else if (std.mem.eql(u8, id_str, "0") or std.mem.eql(u8, id_str, "0-0")) {
                    // Read pending messages for this consumer
                    // For now, we'll return an empty list as pending message delivery is complex
                    return std.ArrayList(Value.StreamEntry).empty;
                } else blk: {
                    break :blk try Value.StreamId.parse(self.nowMs(), id_str, null);
                };

                // Collect entries
                var result = std.ArrayList(Value.StreamEntry).empty;
                errdefer result.deinit(allocator);

                var collected: usize = 0;
                for (stream_val.entries.items) |*entry_item| {
                    if (count) |max| {
                        if (collected >= max) break;
                    }

                    if (entry_item.id.lessThan(start_id) or entry_item.id.equals(start_id)) {
                        continue;
                    }

                    // Clone entry
                    var cloned_fields = std.ArrayList([]const u8).empty;
                    for (entry_item.fields.items) |field| {
                        const owned_field = try allocator.dupe(u8, field);
                        try cloned_fields.append(allocator, owned_field);
                    }

                    try result.append(allocator, Value.StreamEntry{
                        .id = entry_item.id,
                        .fields = cloned_fields,
                    });

                    collected += 1;

                    // Update last delivered ID
                    group_ptr.last_delivered_id = entry_item.id;

                    // Add to pending unless NOACK
                    if (!noack) {
                        try consumer_entry.value_ptr.pending.append(self.allocator, entry_item.id);
                        try group_ptr.pending.append(self.allocator, Value.PendingEntry{
                            .id = entry_item.id,
                            .consumer = try self.allocator.dupe(u8, consumer_name),
                            .delivery_time = self.nowMs(),
                            .delivery_count = 1,
                        });
                    }
                }

                if (result.items.len == 0) {
                    result.deinit(allocator);
                    return null;
                }

                // Update last_successful_time and entries_read when messages were delivered
                consumer_entry.value_ptr.last_successful_time = now_ms;
                group_ptr.entries_read += result.items.len;

                return result;
            },
            else => return error.WrongType,
        }
    }

    /// Acknowledge messages in a consumer group
    pub fn xack(
        self: *Storage,
        key: []const u8,
        group_name: []const u8,
        ids: []const []const u8,
    ) !usize {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        const entry = self.data.getEntry(key) orelse return 0;

        switch (entry.value_ptr.*) {
            .stream => |*stream_val| {
                const group_ptr = stream_val.consumer_groups.getPtr(group_name) orelse return 0;

                var acked: usize = 0;

                for (ids) |id_str| {
                    const id = Value.StreamId.parse(self.nowMs(), id_str, null) catch continue;

                    // Find and remove from pending list
                    var i: usize = 0;
                    while (i < group_ptr.pending.items.len) : (i += 1) {
                        if (group_ptr.pending.items[i].id.equals(id)) {
                            var removed = group_ptr.pending.orderedRemove(i);
                            removed.deinit(self.allocator);

                            // Also remove from consumer's pending list
                            if (group_ptr.consumers.getPtr(removed.consumer)) |consumer_ptr| {
                                var j: usize = 0;
                                while (j < consumer_ptr.pending.items.len) : (j += 1) {
                                    if (consumer_ptr.pending.items[j].equals(id)) {
                                        _ = consumer_ptr.pending.orderedRemove(j);
                                        break;
                                    }
                                }
                            }

                            acked += 1;
                            break;
                        }
                    }
                }

                return acked;
            },
            else => return error.WrongType,
        }
    }

    /// Check if an entry is acknowledged by ALL consumer groups
    /// Returns true if entry is not in any group's pending list
    fn checkAllGroupsAcknowledged(
        stream_val: *Value.StreamValue,
        id: Value.StreamId,
    ) bool {
        // If no consumer groups exist, return false (cannot verify)
        if (stream_val.consumer_groups.count() == 0) {
            return false;
        }

        // Check if ID exists in ANY group's pending list
        var it = stream_val.consumer_groups.valueIterator();
        while (it.next()) |group| {
            for (group.pending.items) |pending| {
                if (pending.id.equals(id)) {
                    return false; // Found in pending, not fully acknowledged
                }
            }
        }

        return true; // Not found in any pending list
    }

    /// Remove entry ID from all consumer groups' pending lists
    /// Used by DELREF mode for aggressive cleanup
    fn removeFromAllPendingLists(
        self: *Storage,
        stream_val: *Value.StreamValue,
        id: Value.StreamId,
    ) void {
        var group_it = stream_val.consumer_groups.valueIterator();
        while (group_it.next()) |group| {
            // Remove from group pending
            var i: usize = 0;
            while (i < group.pending.items.len) {
                if (group.pending.items[i].id.equals(id)) {
                    var removed = group.pending.orderedRemove(i);
                    removed.deinit(self.allocator);
                    // Don't increment i, next item shifted down
                } else {
                    i += 1;
                }
            }

            // Remove from all consumer pendings
            var consumer_it = group.consumers.valueIterator();
            while (consumer_it.next()) |consumer| {
                var j: usize = 0;
                while (j < consumer.pending.items.len) {
                    if (consumer.pending.items[j].equals(id)) {
                        _ = consumer.pending.orderedRemove(j);
                    } else {
                        j += 1;
                    }
                }
            }
        }
    }

    /// Acknowledge entries in a consumer group and conditionally delete from stream
    /// Returns array of status codes (1=deleted, -1=not found, 2=not deleted)
    pub fn xackdel(
        self: *Storage,
        allocator: std.mem.Allocator,
        key: []const u8,
        group_name: []const u8,
        ids: []const []const u8,
        mode: XRefMode,
    ) ![]i8 {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        var result = try std.ArrayList(i8).initCapacity(allocator, ids.len);
        errdefer result.deinit(allocator);

        const entry = self.data.getEntry(key) orelse {
            // Stream doesn't exist - return -1 for all IDs
            for (ids) |_| {
                try result.append(allocator, -1);
            }
            return try result.toOwnedSlice(allocator);
        };

        switch (entry.value_ptr.*) {
            .stream => |*stream_val| {
                const group_ptr = stream_val.consumer_groups.getPtr(group_name) orelse {
                    return error.NoGroup;
                };

                for (ids) |id_str| {
                    const id = Value.StreamId.parse(self.nowMs(), id_str, null) catch {
                        try result.append(allocator, -1);
                        continue;
                    };

                    // First, acknowledge the entry (remove from this group's PEL)
                    var acked_in_group = false;
                    var i: usize = 0;
                    while (i < group_ptr.pending.items.len) {
                        if (group_ptr.pending.items[i].id.equals(id)) {
                            var removed = group_ptr.pending.orderedRemove(i);
                            const consumer_name = removed.consumer;

                            // Also remove from consumer's pending list
                            if (group_ptr.consumers.getPtr(consumer_name)) |consumer_ptr| {
                                var j: usize = 0;
                                while (j < consumer_ptr.pending.items.len) {
                                    if (consumer_ptr.pending.items[j].equals(id)) {
                                        _ = consumer_ptr.pending.orderedRemove(j);
                                        break;
                                    } else {
                                        j += 1;
                                    }
                                }
                            }

                            removed.deinit(self.allocator);
                            acked_in_group = true;
                            break;
                        } else {
                            i += 1;
                        }
                    }

                    // Now handle deletion based on mode
                    switch (mode) {
                        .keepref => {
                            // Delete from stream, preserve PEL refs in other groups
                            var found_in_stream = false;
                            var k: usize = 0;
                            while (k < stream_val.entries.items.len) {
                                if (stream_val.entries.items[k].id.equals(id)) {
                                    var removed_entry = stream_val.entries.orderedRemove(k);
                                    removed_entry.deinit(self.allocator);
                                    found_in_stream = true;
                                    break;
                                } else {
                                    k += 1;
                                }
                            }
                            try result.append(allocator, if (found_in_stream) 1 else -1);
                        },
                        .delref => {
                            // Delete from stream AND remove all PEL refs
                            var found_in_stream = false;
                            var k: usize = 0;
                            while (k < stream_val.entries.items.len) {
                                if (stream_val.entries.items[k].id.equals(id)) {
                                    var removed_entry = stream_val.entries.orderedRemove(k);
                                    removed_entry.deinit(self.allocator);
                                    found_in_stream = true;
                                    break;
                                } else {
                                    k += 1;
                                }
                            }

                            // Remove from ALL group PELs (even if not in stream)
                            removeFromAllPendingLists(self, stream_val, id);

                            try result.append(allocator, if (found_in_stream) 1 else -1);
                        },
                        .acked => {
                            // Only delete if ALL groups acknowledged
                            if (checkAllGroupsAcknowledged(stream_val, id)) {
                                // All groups acknowledged - safe to delete
                                var found_in_stream = false;
                                var k: usize = 0;
                                while (k < stream_val.entries.items.len) {
                                    if (stream_val.entries.items[k].id.equals(id)) {
                                        var removed_entry = stream_val.entries.orderedRemove(k);
                                        removed_entry.deinit(self.allocator);
                                        found_in_stream = true;
                                        break;
                                    } else {
                                        k += 1;
                                    }
                                }
                                try result.append(allocator, if (found_in_stream) 1 else -1);
                            } else {
                                // Not all groups acknowledged - don't delete, return 2
                                try result.append(allocator, 2);
                            }
                        },
                    }
                }

                return try result.toOwnedSlice(allocator);
            },
            else => return error.WrongType,
        }
    }

    /// Delete stream entries with consumer group reference control
    /// Returns array of status codes (1=deleted, -1=not found, 2=not deleted)
    pub fn xdelex(
        self: *Storage,
        allocator: std.mem.Allocator,
        key: []const u8,
        ids: []const []const u8,
        mode: XRefMode,
    ) ![]i8 {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        var result = try std.ArrayList(i8).initCapacity(allocator, ids.len);
        errdefer result.deinit(allocator);

        const entry = self.data.getEntry(key) orelse {
            // Stream doesn't exist - return -1 for all IDs
            for (ids) |_| {
                try result.append(allocator, -1);
            }
            return try result.toOwnedSlice(allocator);
        };

        switch (entry.value_ptr.*) {
            .stream => |*stream_val| {
                for (ids) |id_str| {
                    const id = Value.StreamId.parse(self.nowMs(), id_str, null) catch {
                        try result.append(allocator, -1);
                        continue;
                    };

                    switch (mode) {
                        .keepref => {
                            // Traditional XDEL behavior - delete from stream, preserve PEL refs
                            var found_in_stream = false;
                            var i: usize = 0;
                            while (i < stream_val.entries.items.len) {
                                if (stream_val.entries.items[i].id.equals(id)) {
                                    var removed_entry = stream_val.entries.orderedRemove(i);
                                    removed_entry.deinit(self.allocator);
                                    found_in_stream = true;
                                    break;
                                } else {
                                    i += 1;
                                }
                            }
                            try result.append(allocator, if (found_in_stream) 1 else -1);
                        },
                        .delref => {
                            // Delete from stream AND remove all PEL refs
                            var found_in_stream = false;
                            var i: usize = 0;
                            while (i < stream_val.entries.items.len) {
                                if (stream_val.entries.items[i].id.equals(id)) {
                                    var removed_entry = stream_val.entries.orderedRemove(i);
                                    removed_entry.deinit(self.allocator);
                                    found_in_stream = true;
                                    break;
                                } else {
                                    i += 1;
                                }
                            }

                            // Remove from ALL group PELs (even if not in stream - cleans dangling refs)
                            removeFromAllPendingLists(self, stream_val, id);

                            try result.append(allocator, if (found_in_stream) 1 else -1);
                        },
                        .acked => {
                            // Only delete if ALL groups acknowledged
                            if (checkAllGroupsAcknowledged(stream_val, id)) {
                                // All groups acknowledged (or no groups exist) - safe to delete
                                var found_in_stream = false;
                                var i: usize = 0;
                                while (i < stream_val.entries.items.len) {
                                    if (stream_val.entries.items[i].id.equals(id)) {
                                        var removed_entry = stream_val.entries.orderedRemove(i);
                                        removed_entry.deinit(self.allocator);
                                        found_in_stream = true;
                                        break;
                                    } else {
                                        i += 1;
                                    }
                                }
                                try result.append(allocator, if (found_in_stream) 1 else -1);
                            } else {
                                // Not all groups acknowledged - don't delete, return 2
                                try result.append(allocator, 2);
                            }
                        },
                    }
                }

                return try result.toOwnedSlice(allocator);
            },
            else => return error.WrongType,
        }
    }

    /// Claim ownership of pending messages in a consumer group
    /// Returns claimed entries
    pub fn xclaim(
        self: *Storage,
        allocator: std.mem.Allocator,
        key: []const u8,
        group_name: []const u8,
        consumer_name: []const u8,
        min_idle_time: i64,
        ids: []const []const u8,
        idle: ?i64,
        time: ?i64,
        retrycount: ?u64,
        force: bool,
        justid: bool,
    ) !?std.ArrayList(Value.StreamEntry) {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        const entry = self.data.getEntry(key) orelse return error.NoKey;

        switch (entry.value_ptr.*) {
            .stream => |*stream_val| {
                const group_ptr = stream_val.consumer_groups.getPtr(group_name) orelse return error.NoGroup;

                const current_time = time orelse self.nowMs();

                // Ensure target consumer exists
                const consumer_entry = try group_ptr.consumers.getOrPut(consumer_name);
                if (!consumer_entry.found_existing) {
                    const owned_consumer_name = try self.allocator.dupe(u8, consumer_name);
                    consumer_entry.key_ptr.* = owned_consumer_name;
                    consumer_entry.value_ptr.* = Value.Consumer{
                        .name = owned_consumer_name,
                        .pending = std.ArrayList(Value.StreamId).empty,
                        .last_attempted_time = current_time,
                        .last_successful_time = current_time,
                        .creation_time = current_time,
                    };
                }

                // Update last_attempted_time for every XCLAIM call
                consumer_entry.value_ptr.last_attempted_time = current_time;
                var result = std.ArrayList(Value.StreamEntry).empty;

                for (ids) |id_str| {
                    const id = Value.StreamId.parse(self.nowMs(), id_str, null) catch continue;

                    // Find the pending entry
                    var pending_idx: ?usize = null;
                    var old_consumer: ?[]const u8 = null;
                    var old_delivery_count: u64 = 0;

                    for (group_ptr.pending.items, 0..) |*pending, idx| {
                        if (pending.id.equals(id)) {
                            // Check if idle time is sufficient
                            const idle_time = current_time - pending.delivery_time;
                            if (!force and idle_time < min_idle_time) {
                                continue;
                            }

                            pending_idx = idx;
                            old_consumer = pending.consumer;
                            old_delivery_count = pending.delivery_count;
                            break;
                        }
                    }

                    // If not in pending, check if FORCE is set
                    if (pending_idx == null and !force) {
                        continue;
                    }

                    // Find the actual stream entry
                    var stream_entry: ?*Value.StreamEntry = null;
                    for (stream_val.entries.items) |*item| {
                        if (item.id.equals(id)) {
                            stream_entry = item;
                            break;
                        }
                    }

                    if (stream_entry == null and !force) {
                        continue;
                    }

                    // Remove from old consumer's pending list if it exists
                    if (pending_idx) |idx| {
                        if (old_consumer) |old_cons| {
                            if (group_ptr.consumers.getPtr(old_cons)) |old_consumer_ptr| {
                                var i: usize = 0;
                                while (i < old_consumer_ptr.pending.items.len) : (i += 1) {
                                    if (old_consumer_ptr.pending.items[i].equals(id)) {
                                        _ = old_consumer_ptr.pending.orderedRemove(i);
                                        break;
                                    }
                                }
                            }
                        }

                        // Update the pending entry
                        var pending = &group_ptr.pending.items[idx];
                        self.allocator.free(pending.consumer);
                        pending.consumer = try self.allocator.dupe(u8, consumer_name);
                        pending.delivery_time = if (idle) |i| current_time - i else current_time;
                        if (retrycount) |rc| {
                            pending.delivery_count = rc;
                        } else {
                            pending.delivery_count = old_delivery_count + 1;
                        }
                    } else if (force) {
                        // Add new pending entry if FORCE is set and entry doesn't exist in PEL
                        try group_ptr.pending.append(self.allocator, Value.PendingEntry{
                            .id = id,
                            .consumer = try self.allocator.dupe(u8, consumer_name),
                            .delivery_time = if (idle) |i| current_time - i else current_time,
                            .delivery_count = retrycount orelse 1,
                        });
                    }

                    // Add to new consumer's pending list
                    try consumer_entry.value_ptr.pending.append(self.allocator, id);

                    // Build result entry
                    if (stream_entry) |se| {
                        if (!justid) {
                            var cloned_fields = std.ArrayList([]const u8).empty;
                            for (se.fields.items) |field| {
                                const owned_field = try allocator.dupe(u8, field);
                                try cloned_fields.append(allocator, owned_field);
                            }

                            try result.append(allocator, Value.StreamEntry{
                                .id = se.id,
                                .fields = cloned_fields,
                            });
                        } else {
                            // Empty fields for JUSTID.
                            try result.append(allocator, Value.StreamEntry{
                                .id = se.id,
                                .fields = std.ArrayList([]const u8).empty,
                            });
                        }
                    }
                }

                if (result.items.len == 0) {
                    result.deinit(allocator);
                    return null;
                }

                // Update last_successful_time when messages were claimed
                consumer_entry.value_ptr.last_successful_time = current_time;

                return result;
            },
            else => return error.WrongType,
        }
    }

    /// Auto-claim old pending messages in a consumer group
    /// Returns (claimed entries, next cursor, deleted IDs)
    /// deleted_ids: IDs that were in PEL but no longer exist in the stream (cleaned up automatically)
    pub fn xautoclaim(
        self: *Storage,
        allocator: std.mem.Allocator,
        key: []const u8,
        group_name: []const u8,
        consumer_name: []const u8,
        min_idle_time: i64,
        start: []const u8,
        count: usize,
        justid: bool,
    ) !struct { entries: ?std.ArrayList(Value.StreamEntry), next_cursor: []const u8, deleted_ids: std.ArrayList(Value.StreamId) } {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        const entry = self.data.getEntry(key) orelse return error.NoKey;

        switch (entry.value_ptr.*) {
            .stream => |*stream_val| {
                const group_ptr = stream_val.consumer_groups.getPtr(group_name) orelse return error.NoGroup;

                const current_time = self.nowMs();

                // Ensure target consumer exists
                const consumer_entry = try group_ptr.consumers.getOrPut(consumer_name);
                if (!consumer_entry.found_existing) {
                    const owned_consumer_name = try self.allocator.dupe(u8, consumer_name);
                    consumer_entry.key_ptr.* = owned_consumer_name;
                    consumer_entry.value_ptr.* = Value.Consumer{
                        .name = owned_consumer_name,
                        .pending = std.ArrayList(Value.StreamId).empty,
                        .last_attempted_time = current_time,
                        .last_successful_time = current_time,
                        .creation_time = current_time,
                    };
                }

                // Update last_attempted_time for every XAUTOCLAIM call
                consumer_entry.value_ptr.last_attempted_time = current_time;
                var result = std.ArrayList(Value.StreamEntry).empty;
                var deleted_ids = std.ArrayList(Value.StreamId).empty;
                errdefer deleted_ids.deinit(allocator);
                var deleted_indices = std.ArrayList(usize).empty;
                errdefer deleted_indices.deinit(allocator);
                var claimed_count: usize = 0;
                var next_id_str: []const u8 = "0-0";

                // Parse start cursor
                const start_id = if (std.mem.eql(u8, start, "0") or std.mem.eql(u8, start, "0-0"))
                    Value.StreamId{ .ms = 0, .seq = 0 }
                else
                    Value.StreamId.parse(self.nowMs(), start, null) catch
                        Value.StreamId{ .ms = 0, .seq = 0 };

                // Scan through pending entries looking for old ones
                for (group_ptr.pending.items, 0..) |*pending, pending_idx| {
                    // Skip entries before start cursor
                    if (pending.id.lessThan(start_id) or pending.id.equals(start_id)) {
                        continue;
                    }

                    if (claimed_count >= count) {
                        // Set next cursor
                        next_id_str = try std.fmt.allocPrint(allocator, "{d}-{d}", .{ pending.id.ms, pending.id.seq });
                        break;
                    }

                    // Check if entry is old enough
                    const idle_time = current_time - pending.delivery_time;
                    if (idle_time < min_idle_time) {
                        continue;
                    }

                    // Find the stream entry
                    var stream_entry: ?*Value.StreamEntry = null;
                    for (stream_val.entries.items) |*item| {
                        if (item.id.equals(pending.id)) {
                            stream_entry = item;
                            break;
                        }
                    }

                    if (stream_entry == null) {
                        // Entry exists in PEL but was deleted from stream via XDEL.
                        // Collect for removal and report to caller (Redis 7.0+ behavior).
                        try deleted_ids.append(allocator, pending.id);
                        try deleted_indices.append(allocator, pending_idx);
                        continue;
                    }

                    // Remove from old consumer
                    if (group_ptr.consumers.getPtr(pending.consumer)) |old_consumer_ptr| {
                        var i: usize = 0;
                        while (i < old_consumer_ptr.pending.items.len) : (i += 1) {
                            if (old_consumer_ptr.pending.items[i].equals(pending.id)) {
                                _ = old_consumer_ptr.pending.orderedRemove(i);
                                break;
                            }
                        }
                    }

                    // Update pending entry
                    self.allocator.free(pending.consumer);
                    pending.consumer = try self.allocator.dupe(u8, consumer_name);
                    pending.delivery_time = current_time;
                    pending.delivery_count += 1;

                    // Add to new consumer
                    try consumer_entry.value_ptr.pending.append(self.allocator, pending.id);

                    // Build result
                    if (stream_entry) |se| {
                        if (!justid) {
                            var cloned_fields = std.ArrayList([]const u8).empty;
                            for (se.fields.items) |field| {
                                const owned_field = try allocator.dupe(u8, field);
                                try cloned_fields.append(allocator, owned_field);
                            }

                            try result.append(allocator, Value.StreamEntry{
                                .id = se.id,
                                .fields = cloned_fields,
                            });
                        } else {
                            try result.append(allocator, Value.StreamEntry{
                                .id = se.id,
                                .fields = std.ArrayList([]const u8).empty,
                            });
                        }
                    }

                    claimed_count += 1;
                }

                // Remove deleted entries from PEL in reverse order (preserves earlier indices).
                // Also remove from the original consumer's pending list.
                var di = deleted_indices.items.len;
                while (di > 0) {
                    di -= 1;
                    const del_idx = deleted_indices.items[di];
                    const del_pending = group_ptr.pending.items[del_idx];
                    if (group_ptr.consumers.getPtr(del_pending.consumer)) |old_consumer_ptr| {
                        var ci: usize = 0;
                        while (ci < old_consumer_ptr.pending.items.len) : (ci += 1) {
                            if (old_consumer_ptr.pending.items[ci].equals(del_pending.id)) {
                                _ = old_consumer_ptr.pending.orderedRemove(ci);
                                break;
                            }
                        }
                    }
                    self.allocator.free(del_pending.consumer);
                    _ = group_ptr.pending.orderedRemove(del_idx);
                }
                deleted_indices.deinit(allocator);

                // Update last_successful_time if any messages were claimed
                if (claimed_count > 0) {
                    consumer_entry.value_ptr.last_successful_time = current_time;
                }

                return .{
                    .entries = if (result.items.len > 0) result else null,
                    .next_cursor = next_id_str,
                    .deleted_ids = deleted_ids,
                };
            },
            else => return error.WrongType,
        }
    }

    /// Get summary of pending messages for a consumer group
    /// Returns RESP-formatted string: [count, min_id, max_id, [[consumer, count], ...]]
    pub fn xpendingSummary(
        self: *Storage,
        allocator: std.mem.Allocator,
        key: []const u8,
        group_name: []const u8,
    ) ![]const u8 {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        const entry = self.data.getEntry(key) orelse return error.NoSuchKey;

        switch (entry.value_ptr.*) {
            .stream => |*stream_val| {
                const group_ptr = stream_val.consumer_groups.getPtr(group_name) orelse return error.NoSuchGroup;

                if (group_ptr.pending.items.len == 0) {
                    return try std.fmt.allocPrint(allocator, "*4\r\n:0\r\n$-1\r\n$-1\r\n*0\r\n", .{});
                }

                // Find min and max IDs
                var min_id = group_ptr.pending.items[0].id;
                var max_id = group_ptr.pending.items[0].id;
                for (group_ptr.pending.items) |pending| {
                    if (pending.id.lessThan(min_id)) min_id = pending.id;
                    if (max_id.lessThan(pending.id)) max_id = pending.id;
                }

                // Count per consumer
                var consumer_counts = std.StringHashMap(usize).init(allocator);
                defer consumer_counts.deinit();

                for (group_ptr.pending.items) |pending| {
                    const entry_ptr = try consumer_counts.getOrPut(pending.consumer);
                    if (entry_ptr.found_existing) {
                        entry_ptr.value_ptr.* += 1;
                    } else {
                        entry_ptr.value_ptr.* = 1;
                    }
                }

                // Format response
                var buf = std.ArrayList(u8).empty;
                defer buf.deinit(allocator);

                const writer = ListWriter.init(&buf, allocator);
                try writer.print("*4\r\n:{d}\r\n${d}\r\n{d}-{d}\r\n${d}\r\n{d}-{d}\r\n*{d}\r\n", .{
                    group_ptr.pending.items.len,
                    std.fmt.count("{d}-{d}", .{ min_id.ms, min_id.seq }),
                    min_id.ms,
                    min_id.seq,
                    std.fmt.count("{d}-{d}", .{ max_id.ms, max_id.seq }),
                    max_id.ms,
                    max_id.seq,
                    consumer_counts.count(),
                });

                var it = consumer_counts.iterator();
                while (it.next()) |kv| {
                    try writer.print("*2\r\n${d}\r\n{s}\r\n:{d}\r\n", .{
                        kv.key_ptr.len,
                        kv.key_ptr.*,
                        kv.value_ptr.*,
                    });
                }

                return try allocator.dupe(u8, buf.items);
            },
            else => return error.WrongType,
        }
    }

    /// Get detailed list of pending messages in a range
    pub fn xpendingRange(
        self: *Storage,
        allocator: std.mem.Allocator,
        key: []const u8,
        group_name: []const u8,
        start: []const u8,
        end: []const u8,
        count: usize,
        consumer_name: ?[]const u8,
        idle_time: ?i64,
    ) ![]const u8 {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        const entry = self.data.getEntry(key) orelse return error.NoSuchKey;

        switch (entry.value_ptr.*) {
            .stream => |*stream_val| {
                const group_ptr = stream_val.consumer_groups.getPtr(group_name) orelse return error.NoSuchGroup;

                // Parse start and end IDs
                const start_id = if (std.mem.eql(u8, start, "-"))
                    Value.StreamId{ .ms = 0, .seq = 0 }
                else
                    try Value.StreamId.parse(self.nowMs(), start, null);

                const end_id = if (std.mem.eql(u8, end, "+"))
                    Value.StreamId{ .ms = std.math.maxInt(i64), .seq = std.math.maxInt(u64) }
                else
                    try Value.StreamId.parse(self.nowMs(), end, null);

                // Collect matching pending entries
                var result_list = std.ArrayList(Value.PendingEntry).empty;
                defer result_list.deinit(allocator);

                const now = self.nowMs();

                for (group_ptr.pending.items) |pending| {
                    if (pending.id.lessThan(start_id) or end_id.lessThan(pending.id)) {
                        continue;
                    }

                    // Filter by consumer if specified
                    if (consumer_name) |cname| {
                        if (!std.mem.eql(u8, pending.consumer, cname)) {
                            continue;
                        }
                    }

                    // Filter by idle time if specified
                    if (idle_time) |idle_ms| {
                        const elapsed = now - pending.delivery_time;
                        if (elapsed < idle_ms) {
                            continue;
                        }
                    }

                    try result_list.append(allocator, pending);

                    if (result_list.items.len >= count) {
                        break;
                    }
                }

                // Format response: array of [id, consumer, elapsed_ms, delivery_count]
                var buf = std.ArrayList(u8).empty;
                defer buf.deinit(allocator);

                const writer = ListWriter.init(&buf, allocator);
                try writer.print("*{d}\r\n", .{result_list.items.len});

                for (result_list.items) |pending| {
                    const elapsed = now - pending.delivery_time;
                    const id_str = try std.fmt.allocPrint(allocator, "{d}-{d}", .{ pending.id.ms, pending.id.seq });
                    defer allocator.free(id_str);

                    try writer.print("*4\r\n${d}\r\n{s}\r\n${d}\r\n{s}\r\n:{d}\r\n:{d}\r\n", .{
                        id_str.len,
                        id_str,
                        pending.consumer.len,
                        pending.consumer,
                        elapsed,
                        pending.delivery_count,
                    });
                }

                return try allocator.dupe(u8, buf.items);
            },
            else => return error.WrongType,
        }
    }

    /// Get information about a stream
    pub fn xinfoStream(
        self: *Storage,
        allocator: std.mem.Allocator,
        key: []const u8,
        full_mode: bool,
        count_limit: ?usize,
        resp3: bool,
    ) ![]const u8 {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        const entry = self.data.getEntry(key) orelse return error.NoSuchKey;

        switch (entry.value_ptr.*) {
            .stream => |*stream_val| {
                var buf = std.ArrayList(u8).empty;
                defer buf.deinit(allocator);

                const writer = ListWriter.init(&buf, allocator);

                if (!full_mode) {
                    // Simple mode: Redis 7.x format — 10 key-value pairs
                    // RESP3: outer object is map (%10), RESP2: flat array (*20)
                    const last_id = stream_val.last_id orelse Value.StreamId{ .ms = 0, .seq = 0 };
                    const max_del = stream_val.max_deleted_entry_id;
                    // recorded-first-entry-id: first entry ID, or 0-0 if stream is empty
                    const rec_first_id = if (stream_val.entries.items.len > 0)
                        stream_val.entries.items[0].id
                    else
                        Value.StreamId{ .ms = 0, .seq = 0 };

                    if (resp3) {
                        try writer.print("%10\r\n", .{});
                    } else {
                        try writer.print("*20\r\n", .{});
                    }
                    try writer.print("$6\r\nlength\r\n:{d}\r\n", .{stream_val.entries.items.len});
                    try writer.print("$15\r\nradix-tree-keys\r\n:1\r\n", .{});
                    try writer.print("$16\r\nradix-tree-nodes\r\n:2\r\n", .{});
                    try writer.print("$17\r\nlast-generated-id\r\n${d}\r\n{d}-{d}\r\n", .{
                        std.fmt.count("{d}-{d}", .{ last_id.ms, last_id.seq }),
                        last_id.ms,
                        last_id.seq,
                    });
                    try writer.print("$20\r\nmax-deleted-entry-id\r\n${d}\r\n{d}-{d}\r\n", .{
                        std.fmt.count("{d}-{d}", .{ max_del.ms, max_del.seq }),
                        max_del.ms,
                        max_del.seq,
                    });
                    try writer.print("$13\r\nentries-added\r\n:{d}\r\n", .{stream_val.entries_added});
                    try writer.print("$23\r\nrecorded-first-entry-id\r\n${d}\r\n{d}-{d}\r\n", .{
                        std.fmt.count("{d}-{d}", .{ rec_first_id.ms, rec_first_id.seq }),
                        rec_first_id.ms,
                        rec_first_id.seq,
                    });
                    try writer.print("$6\r\ngroups\r\n:{d}\r\n", .{stream_val.consumer_groups.count()});
                    try writer.print("$11\r\nfirst-entry\r\n", .{});
                    if (stream_val.entries.items.len > 0) {
                        const first_entry = stream_val.entries.items[0];
                        const n_fields = first_entry.fields.items.len;
                        if (resp3) {
                            // RESP3: *2 [id, %{n/2} {field-map}]
                            try writer.print("*2\r\n${d}\r\n{d}-{d}\r\n%{d}\r\n", .{
                                std.fmt.count("{d}-{d}", .{ first_entry.id.ms, first_entry.id.seq }),
                                first_entry.id.ms,
                                first_entry.id.seq,
                                n_fields / 2,
                            });
                        } else {
                            try writer.print("*2\r\n${d}\r\n{d}-{d}\r\n*{d}\r\n", .{
                                std.fmt.count("{d}-{d}", .{ first_entry.id.ms, first_entry.id.seq }),
                                first_entry.id.ms,
                                first_entry.id.seq,
                                n_fields,
                            });
                        }
                        for (first_entry.fields.items) |field| {
                            try writer.print("${d}\r\n{s}\r\n", .{ field.len, field });
                        }
                    } else {
                        try writer.print("$-1\r\n", .{});
                    }
                    try writer.print("$10\r\nlast-entry\r\n", .{});
                    if (stream_val.entries.items.len > 0) {
                        const last_entry = stream_val.entries.items[stream_val.entries.items.len - 1];
                        const n_fields = last_entry.fields.items.len;
                        if (resp3) {
                            // RESP3: *2 [id, %{n/2} {field-map}]
                            try writer.print("*2\r\n${d}\r\n{d}-{d}\r\n%{d}\r\n", .{
                                std.fmt.count("{d}-{d}", .{ last_entry.id.ms, last_entry.id.seq }),
                                last_entry.id.ms,
                                last_entry.id.seq,
                                n_fields / 2,
                            });
                        } else {
                            try writer.print("*2\r\n${d}\r\n{d}-{d}\r\n*{d}\r\n", .{
                                std.fmt.count("{d}-{d}", .{ last_entry.id.ms, last_entry.id.seq }),
                                last_entry.id.ms,
                                last_entry.id.seq,
                                n_fields,
                            });
                        }
                        for (last_entry.fields.items) |field| {
                            try writer.print("${d}\r\n{s}\r\n", .{ field.len, field });
                        }
                    } else {
                        try writer.print("$-1\r\n", .{});
                    }
                } else {
                    // Full mode: Redis 7.x format — 9 key-value pairs
                    // RESP3: outer object is map (%9), RESP2: flat array (*18)
                    const limit = count_limit orelse stream_val.entries.items.len;
                    const num_entries = @min(limit, stream_val.entries.items.len);

                    const last_id = stream_val.last_id orelse Value.StreamId{ .ms = 0, .seq = 0 };
                    const max_del = stream_val.max_deleted_entry_id;
                    const rec_first_id = if (stream_val.entries.items.len > 0)
                        stream_val.entries.items[0].id
                    else
                        Value.StreamId{ .ms = 0, .seq = 0 };

                    if (resp3) {
                        try writer.print("%9\r\n", .{});
                    } else {
                        try writer.print("*18\r\n", .{});
                    }
                    try writer.print("$6\r\nlength\r\n:{d}\r\n", .{stream_val.entries.items.len});
                    try writer.print("$15\r\nradix-tree-keys\r\n:1\r\n", .{});
                    try writer.print("$16\r\nradix-tree-nodes\r\n:2\r\n", .{});
                    try writer.print("$17\r\nlast-generated-id\r\n${d}\r\n{d}-{d}\r\n", .{
                        std.fmt.count("{d}-{d}", .{ last_id.ms, last_id.seq }),
                        last_id.ms,
                        last_id.seq,
                    });
                    try writer.print("$20\r\nmax-deleted-entry-id\r\n${d}\r\n{d}-{d}\r\n", .{
                        std.fmt.count("{d}-{d}", .{ max_del.ms, max_del.seq }),
                        max_del.ms,
                        max_del.seq,
                    });
                    try writer.print("$13\r\nentries-added\r\n:{d}\r\n", .{stream_val.entries_added});
                    try writer.print("$23\r\nrecorded-first-entry-id\r\n${d}\r\n{d}-{d}\r\n", .{
                        std.fmt.count("{d}-{d}", .{ rec_first_id.ms, rec_first_id.seq }),
                        rec_first_id.ms,
                        rec_first_id.seq,
                    });

                    try writer.print("$7\r\nentries\r\n*{d}\r\n", .{num_entries});
                    for (stream_val.entries.items[0..num_entries]) |stream_entry| {
                        const n_fields = stream_entry.fields.items.len;
                        if (resp3) {
                            // RESP3: *2 [id, %{n/2} {field-map}]
                            try writer.print("*2\r\n${d}\r\n{d}-{d}\r\n%{d}\r\n", .{
                                std.fmt.count("{d}-{d}", .{ stream_entry.id.ms, stream_entry.id.seq }),
                                stream_entry.id.ms,
                                stream_entry.id.seq,
                                n_fields / 2,
                            });
                        } else {
                            try writer.print("*2\r\n${d}\r\n{d}-{d}\r\n*{d}\r\n", .{
                                std.fmt.count("{d}-{d}", .{ stream_entry.id.ms, stream_entry.id.seq }),
                                stream_entry.id.ms,
                                stream_entry.id.seq,
                                n_fields,
                            });
                        }
                        for (stream_entry.fields.items) |field| {
                            try writer.print("${d}\r\n{s}\r\n", .{ field.len, field });
                        }
                    }

                    try writer.print("$6\r\ngroups\r\n*{d}\r\n", .{stream_val.consumer_groups.count()});
                    var group_it = stream_val.consumer_groups.iterator();
                    while (group_it.next()) |group_kv| {
                        const group = group_kv.value_ptr;
                        // 6 key-value pairs per group
                        // RESP3: %6, RESP2: *12
                        if (resp3) {
                            try writer.print("%6\r\n", .{});
                        } else {
                            try writer.print("*12\r\n", .{});
                        }

                        // 1. name
                        try writer.print("$4\r\nname\r\n${d}\r\n{s}\r\n", .{ group_kv.key_ptr.len, group_kv.key_ptr.* });

                        // 2. last-delivered-id
                        try writer.print("$17\r\nlast-delivered-id\r\n${d}\r\n{d}-{d}\r\n", .{
                            std.fmt.count("{d}-{d}", .{ group.last_delivered_id.ms, group.last_delivered_id.seq }),
                            group.last_delivered_id.ms,
                            group.last_delivered_id.seq,
                        });

                        // 3. entries-read: nil if group started at arbitrary position, integer otherwise
                        try writer.print("$12\r\nentries-read\r\n", .{});
                        if (group.arbitrary_start) {
                            try writer.print("$-1\r\n", .{});
                        } else {
                            try writer.print(":{d}\r\n", .{group.entries_read});
                        }

                        // 4. pel-count: total pending entries across all consumers
                        try writer.print("$9\r\npel-count\r\n:{d}\r\n", .{group.pending.items.len});

                        // 5. pending: array of [id, consumer-name, delivery_time_ms, delivery_count]
                        try writer.print("$7\r\npending\r\n*{d}\r\n", .{group.pending.items.len});
                        for (group.pending.items) |pending| {
                            const id_str_len = std.fmt.count("{d}-{d}", .{ pending.id.ms, pending.id.seq });
                            try writer.print("*4\r\n${d}\r\n{d}-{d}\r\n${d}\r\n{s}\r\n:{d}\r\n:{d}\r\n", .{
                                id_str_len,
                                pending.id.ms,
                                pending.id.seq,
                                pending.consumer.len,
                                pending.consumer,
                                pending.delivery_time,
                                pending.delivery_count,
                            });
                        }

                        // 6. consumers: array of consumer objects with per-consumer pending info
                        try writer.print("$9\r\nconsumers\r\n*{d}\r\n", .{group.consumers.count()});
                        var consumer_it = group.consumers.iterator();
                        while (consumer_it.next()) |consumer_kv| {
                            const consumer = consumer_kv.value_ptr;
                            // 5 key-value pairs per consumer
                            // RESP3: %5, RESP2: *10
                            if (resp3) {
                                try writer.print("%5\r\n", .{});
                            } else {
                                try writer.print("*10\r\n", .{});
                            }

                            // consumer name
                            try writer.print("$4\r\nname\r\n${d}\r\n{s}\r\n", .{ consumer_kv.key_ptr.len, consumer_kv.key_ptr.* });

                            // seen-time: last interaction in ms since epoch
                            try writer.print("$9\r\nseen-time\r\n:{d}\r\n", .{consumer.last_attempted_time});

                            // active-time: last successful delivery in ms since epoch
                            try writer.print("$11\r\nactive-time\r\n:{d}\r\n", .{consumer.last_successful_time});

                            // pel-count: number of pending messages for this consumer
                            try writer.print("$9\r\npel-count\r\n:{d}\r\n", .{consumer.pending.items.len});

                            // pending: array of [id, delivery_time_ms, delivery_count]
                            try writer.print("$7\r\npending\r\n*{d}\r\n", .{consumer.pending.items.len});
                            for (consumer.pending.items) |pending_id| {
                                // Look up delivery info from group-level PEL
                                var delivery_time: i64 = 0;
                                var delivery_count: u64 = 0;
                                for (group.pending.items) |gpe| {
                                    if (gpe.id.ms == pending_id.ms and gpe.id.seq == pending_id.seq) {
                                        delivery_time = gpe.delivery_time;
                                        delivery_count = gpe.delivery_count;
                                        break;
                                    }
                                }
                                const pid_str_len = std.fmt.count("{d}-{d}", .{ pending_id.ms, pending_id.seq });
                                try writer.print("*3\r\n${d}\r\n{d}-{d}\r\n:{d}\r\n:{d}\r\n", .{
                                    pid_str_len,
                                    pending_id.ms,
                                    pending_id.seq,
                                    delivery_time,
                                    delivery_count,
                                });
                            }
                        }
                    }
                }

                return try allocator.dupe(u8, buf.items);
            },
            else => return error.WrongType,
        }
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
    fn incrementDirty(self: *Storage, n: u64) void {
        _ = self.server.dirty_count.fetchAdd(n, .monotonic);
    }

    /// Update peak memory usage if current > stored peak (called from INFO memory section)
    pub fn updatePeakMemory(self: *Storage, current_bytes: usize) void {
        var current_peak = self.server.peak_memory.load(.monotonic);
        while (current_bytes > current_peak) {
            if (self.server.peak_memory.cmpxchgWeak(current_peak, current_bytes, .monotonic, .monotonic)) |updated| {
                current_peak = updated;
            } else {
                break;
            }
        }
    }

    /// Get peak memory usage in bytes
    pub fn getPeakMemory(self: *const Storage) usize {
        return self.server.peak_memory.load(.monotonic);
    }

    /// Get consumer information for a group (XINFO CONSUMERS)
    /// Returns array of consumers with name, pending, idle, inactive fields
    pub fn xinfoConsumers(
        self: *Storage,
        allocator: std.mem.Allocator,
        key: []const u8,
        group_name: []const u8,
        resp3: bool,
    ) ![]const u8 {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        const entry = self.data.getEntry(key) orelse return error.NoGroup;

        switch (entry.value_ptr.*) {
            .stream => |*stream_val| {
                const group_ptr = stream_val.consumer_groups.getPtr(group_name) orelse return error.NoGroup;

                const now_ms = self.nowMs();
                var buf = std.ArrayList(u8).empty;
                const writer = ListWriter.init(&buf, allocator);

                // RESP array header for consumers
                try writer.print("*{d}\r\n", .{group_ptr.consumers.count()});

                // Iterate over consumers
                var it = group_ptr.consumers.iterator();
                while (it.next()) |cons_entry| {
                    const consumer = cons_entry.value_ptr.*;

                    // RESP3: map type (%4\r\n); RESP2: flat array (*8\r\n)
                    if (resp3) {
                        try writer.writeAll("%4\r\n");
                    } else {
                        try writer.writeAll("*8\r\n");
                    }

                    // name
                    try writer.writeAll("$4\r\nname\r\n");
                    try writer.print("${d}\r\n{s}\r\n", .{ consumer.name.len, consumer.name });

                    // pending
                    try writer.writeAll("$7\r\npending\r\n");
                    try writer.print(":{d}\r\n", .{consumer.pending.items.len});

                    // idle (ms since last attempt)
                    try writer.writeAll("$4\r\nidle\r\n");
                    const idle_ms = now_ms - consumer.last_attempted_time;
                    try writer.print(":{d}\r\n", .{idle_ms});

                    // inactive (ms since last success)
                    try writer.writeAll("$8\r\ninactive\r\n");
                    const inactive_ms = now_ms - consumer.last_successful_time;
                    try writer.print(":{d}\r\n", .{inactive_ms});
                }

                return try buf.toOwnedSlice(allocator);
            },
            else => return error.WrongType,
        }
    }

    /// Get consumer group information (XINFO GROUPS)
    /// Returns array of groups with name, consumers, pending, last-delivered-id, entries-read, lag fields
    /// RESP3: each group entry is a map (%6\r\n); RESP2: flat array (*12\r\n)
    pub fn xinfoGroups(
        self: *Storage,
        allocator: std.mem.Allocator,
        key: []const u8,
        resp3: bool,
    ) ![]const u8 {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        const entry = self.data.getEntry(key) orelse {
            // Key not found - return empty array (different from CONSUMERS which returns NOGROUP)
            return try allocator.dupe(u8, "*0\r\n");
        };

        switch (entry.value_ptr.*) {
            .stream => |*stream_val| {
                var buf = std.ArrayList(u8).empty;
                const writer = ListWriter.init(&buf, allocator);

                // RESP array header for groups
                try writer.print("*{d}\r\n", .{stream_val.consumer_groups.count()});

                // Iterate over groups
                var it = stream_val.consumer_groups.iterator();
                while (it.next()) |group_entry| {
                    const group = group_entry.value_ptr.*;

                    // RESP3: map type (%6\r\n); RESP2: flat array (*12\r\n)
                    if (resp3) {
                        try writer.writeAll("%6\r\n");
                    } else {
                        try writer.writeAll("*12\r\n");
                    }

                    // name
                    try writer.writeAll("$4\r\nname\r\n");
                    try writer.print("${d}\r\n{s}\r\n", .{ group.name.len, group.name });

                    // consumers
                    try writer.writeAll("$9\r\nconsumers\r\n");
                    try writer.print(":{d}\r\n", .{group.consumers.count()});

                    // pending
                    try writer.writeAll("$7\r\npending\r\n");
                    try writer.print(":{d}\r\n", .{group.pending.items.len});

                    // last-delivered-id
                    try writer.writeAll("$17\r\nlast-delivered-id\r\n");
                    const id_str = try std.fmt.allocPrint(allocator, "{d}-{d}", .{ group.last_delivered_id.ms, group.last_delivered_id.seq });
                    defer allocator.free(id_str);
                    try writer.print("${d}\r\n{s}\r\n", .{ id_str.len, id_str });

                    // entries-read
                    try writer.writeAll("$12\r\nentries-read\r\n");
                    try writer.print(":{d}\r\n", .{group.entries_read});

                    // lag (null if arbitrary start, otherwise stream.entries_added - group.entries_read)
                    try writer.writeAll("$3\r\nlag\r\n");
                    if (group.arbitrary_start) {
                        // Lag is unavailable (null bulk string)
                        try writer.writeAll("$-1\r\n");
                    } else {
                        const lag: i64 = @as(i64, @intCast(stream_val.entries_added)) - @as(i64, @intCast(group.entries_read));
                        try writer.print(":{d}\r\n", .{lag});
                    }
                }

                return try buf.toOwnedSlice(allocator);
            },
            else => return error.WrongType,
        }
    }

    /// XSETID key <ID | $> [ENTRIESADDED entries-added] [MAXDELETEDID max-deleted-id]
    /// Set stream metadata (last_id, entries_added, max_deleted_entry_id)
    /// Creates stream if it doesn't exist
    /// Returns error if key exists and is not a stream
    /// Set stream metadata (last_id, entries_added, max_deleted_entry_id).
    ///
    /// Creates stream if it doesn't exist. For new streams, $ placeholder uses 0-0.
    /// For existing streams, $ placeholder preserves current last_id.
    ///
    /// Arguments:
    ///   - key: Stream key name
    ///   - new_last_id: Stream ID string or "$" placeholder
    ///   - entries_added: Optional total entries counter
    ///   - max_deleted_id: Optional highest deleted entry ID
    ///
    /// Returns error.WrongType if key exists but is not a stream.
    /// Returns error.InvalidStreamId if ID format is invalid.
    pub fn xsetid(
        self: *Storage,
        key: []const u8,
        new_last_id: []const u8,
        entries_added: ?u64,
        max_deleted_id: ?[]const u8,
    ) error{ NoSuchKey, WrongType, InvalidStreamId, Overflow, InvalidCharacter }!void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        const value = self.data.getPtr(key) orelse return error.NoSuchKey;
        if (value.* != .stream) return error.WrongType;
        const stream = &value.stream;

        // Read both before changing anything. $ is the ID that the stream has.
        const last_id = if (std.mem.eql(u8, new_last_id, "$"))
            stream.last_id orelse Value.StreamId{ .ms = 0, .seq = 0 }
        else
            try Value.StreamId.parse(self.nowMs(), new_last_id, null);
        if (max_deleted_id) |text| {
            stream.max_deleted_entry_id = try Value.StreamId.parse(self.nowMs(), text, null);
        }
        stream.last_id = last_id;
        if (entries_added) |count| stream.entries_added = count;
    }

    /// Configure stream IDMP (Idempotent Message Processing) settings (Redis 8.6+)
    /// XCFGSET key [IDMP-DURATION duration] [IDMP-MAXSIZE maxsize]
    ///
    /// Parameters:
    /// - duration: 1-86400 seconds (time to retain idempotent IDs)
    /// - maxsize: 1-10000 entries (max iids per producer)
    ///
    /// Important: Calling XCFGSET with a duration or maxsize different from
    /// the stream's current value clears the IDMP producer/iid map.
    ///
    /// Returns error if:
    /// - Stream does not exist
    /// - Key is not a stream
    /// - Duration/maxsize out of valid range
    pub fn xcfgset(
        self: *Storage,
        key: []const u8,
        duration: ?u32,
        maxsize: ?u32,
    ) error{ NoSuchKey, WrongType, InvalidDuration, InvalidMaxsize }!void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        // At least one parameter must be provided (validated by caller)
        // Stream must exist (no implicit creation)
        const entry = self.data.getEntry(key) orelse return error.NoSuchKey;

        switch (entry.value_ptr.*) {
            .stream => |*stream_val| {
                var changed = false;

                // Validate duration (1-86400 seconds)
                if (duration) |d| {
                    if (d < 1 or d > 86400) {
                        return error.InvalidDuration;
                    }
                    if (d != stream_val.idmp_duration_sec) changed = true;
                    stream_val.idmp_duration_sec = d;
                }

                // Validate maxsize (1-10000 entries)
                if (maxsize) |ms| {
                    if (ms < 1 or ms > 10000) {
                        return error.InvalidMaxsize;
                    }
                    if (ms != stream_val.idmp_maxsize) changed = true;
                    stream_val.idmp_maxsize = ms;
                }

                if (changed) {
                    clearIdmpMap(self.allocator, stream_val);
                }
            },
            else => return error.WrongType,
        }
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

test "storage - xadd creates stream with auto-generated ID" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const fields = [_][]const u8{ "temp", "25", "humidity", "60" };
    const id = try storage.xadd("weather", "*", &fields, null, .{});

    try std.testing.expect(id.ms > 0);
    try std.testing.expectEqual(@as(u64, 0), id.seq);
}

test "storage - xadd with explicit ID" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const fields = [_][]const u8{ "field1", "value1" };
    const id = try storage.xadd("mystream", "1234567890-0", &fields, null, .{});

    try std.testing.expectEqual(@as(i64, 1234567890), id.ms);
    try std.testing.expectEqual(@as(u64, 0), id.seq);
}

test "storage - xadd enforces ID ordering" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const fields = [_][]const u8{ "a", "1" };
    _ = try storage.xadd("s", "1000-0", &fields, null, .{});

    // Try to add earlier ID - should fail
    const result = storage.xadd("s", "999-0", &fields, null, .{});
    try std.testing.expectError(error.StreamIdTooSmall, result);
}

test "storage - xadd with partial auto-seq ID (ms-*)" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const fields = [_][]const u8{ "field", "value" };
    // Use a fixed ms with auto seq
    const id = try storage.xadd("mystream", "1700000000-*", &fields, null, .{});

    try std.testing.expectEqual(@as(i64, 1700000000), id.ms);
    try std.testing.expectEqual(@as(u64, 0), id.seq);
}

test "storage - xadd partial auto-seq increments seq when same ms" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const fields = [_][]const u8{ "f", "v" };
    // Insert explicit entry at ms=5000 seq=2
    _ = try storage.xadd("s", "5000-2", &fields, null, .{});
    // Now partial ID with same ms — should get seq=3
    const id = try storage.xadd("s", "5000-*", &fields, null, .{});
    try std.testing.expectEqual(@as(i64, 5000), id.ms);
    try std.testing.expectEqual(@as(u64, 3), id.seq);
}

test "storage - xadd partial auto-seq resets seq for new ms" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const fields = [_][]const u8{ "f", "v" };
    _ = try storage.xadd("s", "5000-7", &fields, null, .{});
    // Different ms — seq resets to 0
    const id = try storage.xadd("s", "6000-*", &fields, null, .{});
    try std.testing.expectEqual(@as(i64, 6000), id.ms);
    try std.testing.expectEqual(@as(u64, 0), id.seq);
}

test "storage - xadd partial auto-seq on empty stream starts at 0" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const fields = [_][]const u8{ "f", "v" };
    const id = try storage.xadd("newstream", "9999-*", &fields, null, .{});
    try std.testing.expectEqual(@as(i64, 9999), id.ms);
    try std.testing.expectEqual(@as(u64, 0), id.seq);
}

test "storage - xadd partial auto-seq enforces ms ordering" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const fields = [_][]const u8{ "f", "v" };
    _ = try storage.xadd("s", "9000-5", &fields, null, .{});
    // Older ms-* should fail
    const result = storage.xadd("s", "8000-*", &fields, null, .{});
    try std.testing.expectError(error.StreamIdTooSmall, result);
}

test "storage - xlen returns entry count" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const fields = [_][]const u8{ "a", "1" };
    _ = try storage.xadd("s", "1000-0", &fields, null, .{});
    _ = try storage.xadd("s", "1001-0", &fields, null, .{});
    _ = try storage.xadd("s", "1002-0", &fields, null, .{});

    const len = (try storage.xlen("s")).?;
    try std.testing.expectEqual(@as(usize, 3), len);
}

test "storage - xlen on non-existent key" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const len = try storage.xlen("nosuchkey");
    try std.testing.expect(len == null);
}

test "storage - xrange returns entries in range" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const fields = [_][]const u8{ "data", "x" };
    _ = try storage.xadd("s", "1000-0", &fields, null, .{});
    _ = try storage.xadd("s", "2000-0", &fields, null, .{});
    _ = try storage.xadd("s", "3000-0", &fields, null, .{});

    const result = (try storage.xrange(allocator, "s", "1500-0", "2500-0", null)).?;
    defer allocator.free(result);

    try std.testing.expectEqual(@as(usize, 1), result.len);
    try std.testing.expectEqual(@as(i64, 2000), result[0].id.ms);
}

test "storage - xrange with - and + bounds" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const fields = [_][]const u8{ "x", "y" };
    _ = try storage.xadd("s", "1000-0", &fields, null, .{});
    _ = try storage.xadd("s", "2000-0", &fields, null, .{});

    const result = (try storage.xrange(allocator, "s", "-", "+", null)).?;
    defer allocator.free(result);

    try std.testing.expectEqual(@as(usize, 2), result.len);
}

test "storage - xrange with COUNT limit" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const fields = [_][]const u8{ "a", "b" };
    _ = try storage.xadd("s", "1000-0", &fields, null, .{});
    _ = try storage.xadd("s", "2000-0", &fields, null, .{});
    _ = try storage.xadd("s", "3000-0", &fields, null, .{});

    const result = (try storage.xrange(allocator, "s", "-", "+", 2)).?;
    defer allocator.free(result);

    try std.testing.expectEqual(@as(usize, 2), result.len);
}

test "storage - xrange COUNT 0 returns all entries (no limit)" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const fields = [_][]const u8{ "a", "b" };
    _ = try storage.xadd("s", "1000-0", &fields, null, .{});
    _ = try storage.xadd("s", "2000-0", &fields, null, .{});
    _ = try storage.xadd("s", "3000-0", &fields, null, .{});
    _ = try storage.xadd("s", "4000-0", &fields, null, .{});

    // COUNT 0 should return all entries, not 0 entries
    const result = (try storage.xrange(allocator, "s", "-", "+", 0)).?;
    defer allocator.free(result);

    try std.testing.expectEqual(@as(usize, 4), result.len);
}

test "storage - xrevrange COUNT 0 returns all entries (no limit)" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const fields = [_][]const u8{ "x", "y" };
    _ = try storage.xadd("r", "1000-0", &fields, null, .{});
    _ = try storage.xadd("r", "2000-0", &fields, null, .{});
    _ = try storage.xadd("r", "3000-0", &fields, null, .{});

    // COUNT 0 should return all entries in reverse, not 0 entries
    const result = (try storage.xrevrange(allocator, "r", "+", "-", 0)).?;
    defer allocator.free(result);

    try std.testing.expectEqual(@as(usize, 3), result.len);
    // Verify reverse order: first entry should have highest ms
    try std.testing.expectEqual(@as(i64, 3000), result[0].id.ms);
    try std.testing.expectEqual(@as(i64, 1000), result[2].id.ms);
}

test "storage - xinfoConsumers returns consumer list with timing fields" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    // Create stream and group
    const fields = [_][]const u8{ "x", "1" };
    _ = try storage.xadd("s", "1000-0", &fields, null, .{});
    try storage.xgroupCreate("s", "g", "0", null);

    // Create consumer via XREADGROUP
    _ = try storage.xreadgroup(allocator, "g", "c1", "s", ">", null, false);

    // Get consumer info
    const info = try storage.xinfoConsumers(allocator, "s", "g", false);
    defer allocator.free(info);

    // Should contain consumer "c1" with pending, idle, inactive fields
    try std.testing.expect(std.mem.find(u8, info, "c1") != null);
    try std.testing.expect(std.mem.find(u8, info, "pending") != null);
    try std.testing.expect(std.mem.find(u8, info, "idle") != null);
    try std.testing.expect(std.mem.find(u8, info, "inactive") != null);
}

test "storage - xinfoConsumers returns NOGROUP for missing group" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const fields = [_][]const u8{ "x", "1" };
    _ = try storage.xadd("s", "1000-0", &fields, null, .{});

    const result = storage.xinfoConsumers(allocator, "s", "nogroup", false);
    try std.testing.expectError(error.NoGroup, result);
}

test "storage - xinfoGroups returns group list with lag" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    // Create stream with 3 entries
    const fields = [_][]const u8{ "x", "1" };
    _ = try storage.xadd("s", "1000-0", &fields, null, .{});
    _ = try storage.xadd("s", "1001-0", &fields, null, .{});
    _ = try storage.xadd("s", "1002-0", &fields, null, .{});

    // Create group starting at 0
    try storage.xgroupCreate("s", "g", "0", null);

    // Read 1 entry
    if (try storage.xreadgroup(allocator, "g", "c1", "s", ">", 1, false)) |entries_const| {
        var entries = entries_const;
        for (entries.items) |*entry| {
            entry.deinit(allocator);
        }
        entries.deinit(allocator);
    }

    // Get group info
    const info = try storage.xinfoGroups(allocator, "s", false);
    defer allocator.free(info);

    // Should contain group "g" with lag field
    try std.testing.expect(std.mem.find(u8, info, "name") != null);
    try std.testing.expect(std.mem.find(u8, info, "consumers") != null);
    try std.testing.expect(std.mem.find(u8, info, "pending") != null);
    try std.testing.expect(std.mem.find(u8, info, "entries-read") != null);
    try std.testing.expect(std.mem.find(u8, info, "lag") != null);
}

test "storage - xinfoGroups lag is null for arbitrary start" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const fields = [_][]const u8{ "x", "1" };
    _ = try storage.xadd("s", "1000-0", &fields, null, .{});
    _ = try storage.xadd("s", "2000-0", &fields, null, .{});

    // Create group at arbitrary position (not 0 or $)
    try storage.xgroupCreate("s", "g", "1500-0", null);

    const info = try storage.xinfoGroups(allocator, "s", false);
    defer allocator.free(info);

    // Lag should be null ($-1 in RESP)
    try std.testing.expect(std.mem.find(u8, info, "$-1") != null);
}

test "storage - xinfoGroups returns empty array for missing key" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const info = try storage.xinfoGroups(allocator, "nosuchkey", false);
    defer allocator.free(info);

    try std.testing.expectEqualStrings("*0\r\n", info);
}

test "storage - xgroupCreate with ENTRIESREAD sets non-arbitrary lag" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const fields = [_][]const u8{ "x", "1" };
    _ = try storage.xadd("s", "1000-0", &fields, null, .{});
    _ = try storage.xadd("s", "2000-0", &fields, null, .{});
    _ = try storage.xadd("s", "3000-0", &fields, null, .{});

    // Arbitrary ID but ENTRIESREAD=1 provided — should have non-null lag
    try storage.xgroupCreate("s", "g", "1500-0", 1);

    const info = try storage.xinfoGroups(allocator, "s", false);
    defer allocator.free(info);

    // entries_added=3, entries_read=1 → lag=2; no null lag
    try std.testing.expect(std.mem.find(u8, info, "$-1") == null);
    try std.testing.expect(std.mem.find(u8, info, ":2") != null);
}

test "storage - xgroupCreate ENTRIESREAD=0 with $ id overrides default" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const fields = [_][]const u8{ "x", "1" };
    _ = try storage.xadd("s", "1000-0", &fields, null, .{});
    _ = try storage.xadd("s", "2000-0", &fields, null, .{});

    // $ normally means entries_read=entries_added; ENTRIESREAD=0 overrides
    try storage.xgroupCreate("s", "g", "$", 0);

    const info = try storage.xinfoGroups(allocator, "s", false);
    defer allocator.free(info);

    // entries_added=2, entries_read=0 → lag=2
    try std.testing.expect(std.mem.find(u8, info, "$-1") == null);
    try std.testing.expect(std.mem.find(u8, info, ":2") != null);
}

test "storage - xgroupSetId with ENTRIESREAD enables accurate lag" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const fields = [_][]const u8{ "x", "1" };
    _ = try storage.xadd("s", "1000-0", &fields, null, .{});
    _ = try storage.xadd("s", "2000-0", &fields, null, .{});
    _ = try storage.xadd("s", "3000-0", &fields, null, .{});

    // Create group at arbitrary position — lag would be null
    try storage.xgroupCreate("s", "g", "1500-0", null);

    // XGROUP SETID with ENTRIESREAD 1 (we've read 1 entry logically)
    try storage.xgroupSetId("s", "g", "1500-0", 1);

    const info = try storage.xinfoGroups(allocator, "s", false);
    defer allocator.free(info);

    // Lag should now be available (not null): entries_added=3, entries_read=1, lag=2
    try std.testing.expect(std.mem.find(u8, info, "$-1") == null); // no null lag
    try std.testing.expect(std.mem.find(u8, info, ":2") != null); // lag is 2
}

test "storage - xgroupSetId without ENTRIESREAD preserves arbitrary_start" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const fields = [_][]const u8{ "x", "1" };
    _ = try storage.xadd("s", "1000-0", &fields, null, .{});
    _ = try storage.xadd("s", "2000-0", &fields, null, .{});

    // Create group at arbitrary position
    try storage.xgroupCreate("s", "g", "1500-0", null);

    // XGROUP SETID without ENTRIESREAD should still be arbitrary
    try storage.xgroupSetId("s", "g", "1800-0", null);

    const info = try storage.xinfoGroups(allocator, "s", false);
    defer allocator.free(info);

    // Lag should be null because arbitrary_start is still true
    try std.testing.expect(std.mem.find(u8, info, "$-1") != null);
}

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

test "keyspace notifications - evicted event infrastructure" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    // Enable evicted notifications
    try storage.config.set("notify-keyspace-events", "Ee");

    // Verify infrastructure is properly configured
    const flags = storage.config.notification_flags;
    try std.testing.expect(notifications_mod.shouldNotify(flags, .evicted));

    // Set a key to verify eviction paths work
    try storage.set("test_key", "test_value", null);
    try std.testing.expect(storage.get("test_key") != null);
}

test "LFU decay - counter decreases over time" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    // Set lfu-decay-time to 1 minute
    try storage.config.set(allocator, "lfu-decay-time", "1");

    // Set a key and increment its LFU counter
    try storage.set("key1", "value1", null);
    try storage.lfu_counter.increment("key1");
    try storage.lfu_counter.increment("key1");
    try storage.lfu_counter.increment("key1");

    const initial_counter = storage.lfu_counter.getCounter("key1");
    try std.testing.expect(initial_counter > 0);

    // Manually set last access time to 61 seconds ago (decay_time = 1 minute = 60 seconds)
    const now_ms = Storage.getCurrentTimestamp(std.testing.io);
    const old_time_ms = now_ms - (61 * 1000); // 61 seconds ago
    try storage.setKeyAccessTime("key1", old_time_ms);

    // Apply decay
    try storage.applyLfuDecay("key1");

    const decayed_counter = storage.lfu_counter.getCounter("key1");
    // Counter should have decreased by at least 1
    try std.testing.expect(decayed_counter < initial_counter);
}

test "LFU decay - respects lfu_decay_time config" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    // Create two keys
    try storage.set("key_fast_decay", "value1", null);
    try storage.set("key_slow_decay", "value2", null);

    // Set counter to 10 for both
    try storage.lfu_counter.counters.put("key_fast_decay", 10);
    try storage.lfu_counter.counters.put("key_slow_decay", 10);

    const now_ms = Storage.getCurrentTimestamp(std.testing.io);
    const old_time_ms = now_ms - (5 * 60 * 1000); // 5 minutes ago

    // Fast decay: lfu_decay_time = 1 minute
    try storage.config.set(allocator, "lfu-decay-time", "1");
    try storage.setKeyAccessTime("key_fast_decay", old_time_ms);
    try storage.applyLfuDecay("key_fast_decay");
    const fast_decay_counter = storage.lfu_counter.getCounter("key_fast_decay");

    // Slow decay: lfu_decay_time = 10 minutes
    try storage.config.set(allocator, "lfu-decay-time", "10");
    try storage.setKeyAccessTime("key_slow_decay", old_time_ms);
    try storage.applyLfuDecay("key_slow_decay");
    const slow_decay_counter = storage.lfu_counter.getCounter("key_slow_decay");

    // Fast decay should have decayed more than slow decay
    try std.testing.expect(fast_decay_counter < slow_decay_counter);
}

test "LFU decay - counter never goes negative" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    try storage.config.set(allocator, "lfu-decay-time", "1");

    try storage.set("key1", "value1", null);
    // Set counter to 1
    try storage.lfu_counter.counters.put("key1", 1);

    const now_ms = Storage.getCurrentTimestamp(std.testing.io);
    // Simulate 10 decay periods (10 minutes with 1 minute decay_time)
    const very_old_time_ms = now_ms - (10 * 60 * 1000);
    try storage.setKeyAccessTime("key1", very_old_time_ms);

    try storage.applyLfuDecay("key1");

    const final_counter = storage.lfu_counter.getCounter("key1");
    // Counter should never be negative
    try std.testing.expect(final_counter >= 0);
    // Counter should be 0 after sufficient decay
    try std.testing.expectEqual(@as(u8, 0), final_counter);
}

test "LFU decay - recent access prevents decay" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    try storage.config.set(allocator, "lfu-decay-time", "1");

    try storage.set("key1", "value1", null);
    try storage.lfu_counter.counters.put("key1", 5);

    // Set access time to NOW
    const now_ms = Storage.getCurrentTimestamp(std.testing.io);
    try storage.setKeyAccessTime("key1", now_ms);

    const initial_counter = storage.lfu_counter.getCounter("key1");
    try storage.applyLfuDecay("key1");
    const after_decay = storage.lfu_counter.getCounter("key1");

    // Counter should be unchanged when accessed recently
    try std.testing.expectEqual(initial_counter, after_decay);
}

test "LFU decay - multiple periods accumulate" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    try storage.config.set(allocator, "lfu-decay-time", "1");

    try storage.set("key1", "value1", null);
    try storage.lfu_counter.counters.put("key1", 10);

    const now_ms = Storage.getCurrentTimestamp(std.testing.io);
    // Simulate 5 minutes elapsed with 1 minute decay_time
    const old_time_ms = now_ms - (5 * 60 * 1000);
    try storage.setKeyAccessTime("key1", old_time_ms);

    try storage.applyLfuDecay("key1");

    const decayed_counter = storage.lfu_counter.getCounter("key1");
    // With decay_time=1 min and elapsed=5 min, counter should decrease by ~5
    // (formula: counter -= elapsed_ms / (decay_time_ms))
    // This test allows some margin for rounding
    try std.testing.expect(decayed_counter <= 5);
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

test "storage - xadd with NOMKSTREAM returns null when stream doesn't exist" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const fields = [_][]const u8{ "a", "1" };
    const opts = XAddOptions{ .nomkstream = true };
    const result = try storage.xadd("nonexistent", "*", &fields, null, opts);

    try std.testing.expectEqual(@as(?Value.StreamId, null), result);
}

test "storage - xadd with NOMKSTREAM adds when stream exists" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    // Create stream first
    const fields1 = [_][]const u8{ "a", "1" };
    _ = try storage.xadd("mystream", "1000-0", &fields1, null, .{});

    // Add with NOMKSTREAM to existing
    const fields2 = [_][]const u8{ "b", "2" };
    const opts = XAddOptions{ .nomkstream = true };
    const result = try storage.xadd("mystream", "2000-0", &fields2, null, opts);

    try std.testing.expect(result != null);
    try std.testing.expectEqual(@as(i64, 2000), result.?.ms);
}

test "storage - xtrimByMinId removes entries less than threshold" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    // Add entries at 1000-0, 2000-0, 3000-0
    const ids = [_][]const u8{ "1000-0", "2000-0", "3000-0" };
    for (ids) |id| {
        const fields = [_][]const u8{ "f", "v" };
        _ = try storage.xadd("s", id, &fields, null, .{});
    }

    // Trim entries < 2500-0 (should remove 1000-0 and 2000-0)
    const deleted = try storage.xtrimMinid("s", "2500-0", null);

    try std.testing.expectEqual(@as(usize, 2), deleted);

    // Verify remaining count
    const len = try storage.xlen("s");
    try std.testing.expectEqual(@as(?usize, 1), len);
}

test "storage - xtrimByMinId with LIMIT respects deletion limit" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    // Add 5 entries: 1000-0 through 5000-0
    var i: u32 = 1000;
    while (i <= 5000) : (i += 1000) {
        const fields = [_][]const u8{ "f", "v" };
        const id = try std.fmt.allocPrint(allocator, "{d}-0", .{i});
        defer allocator.free(id);
        _ = try storage.xadd("s", id, &fields, null, .{});
    }

    // Trim with LIMIT 2 (should delete at most 2)
    const deleted = try storage.xtrimMinid("s", "3500-0", 2);

    try std.testing.expectEqual(@as(usize, 2), deleted);

    // Verify remaining count: 3 (3000-0, 4000-0, 5000-0)
    const len = try storage.xlen("s");
    try std.testing.expectEqual(@as(?usize, 3), len);
}

test "storage - xtrimByMaxlen with LIMIT respects deletion limit" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    // Add 5 entries
    var i: u32 = 1000;
    while (i <= 5000) : (i += 1000) {
        const fields = [_][]const u8{ "f", "v" };
        const id = try std.fmt.allocPrint(allocator, "{d}-0", .{i});
        defer allocator.free(id);
        _ = try storage.xadd("s", id, &fields, null, .{});
    }

    // Trim to 1 entry with LIMIT 2 (should delete at most 2)
    const deleted = try storage.xtrimMaxlen("s", 1, 2);

    try std.testing.expectEqual(@as(usize, 2), deleted);

    // Verify remaining count: 3
    const len = try storage.xlen("s");
    try std.testing.expectEqual(@as(?usize, 3), len);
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

test "storage - checkMemoryLimitAndEvict allows writes when maxmemory is unlimited (default)" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    // Default maxmemory is 0 (unlimited). Pretend memory usage is enormous;
    // the unlimited config must still let a memory-growing command through.
    storage.server.memory_tracker.current_allocated = 1_000_000_000;
    try storage.checkMemoryLimitAndEvict("SET");
}

test "storage - checkMemoryLimitAndEvict allows non-memory-growing commands over the limit" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    try storage.config.set("maxmemory", "1");
    storage.server.memory_tracker.current_allocated = 1_000_000;

    // GET does not grow memory, so it is always allowed regardless of policy
    // or how far over the (fake) limit current usage is.
    try storage.checkMemoryLimitAndEvict("GET");
}

test "storage - checkMemoryLimitAndEvict returns OOM under noeviction policy when over the limit" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    try storage.config.set("maxmemory", "1");
    try storage.config.set("maxmemory-policy", "noeviction");
    storage.server.memory_tracker.current_allocated = 1_000_000;

    try std.testing.expectError(error.OOM, storage.checkMemoryLimitAndEvict("SET"));
}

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

test "storage - updateRequirepass sets and then clears the default ACL user's password" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    // Fresh storage starts nopass.
    const default_user = storage.acl.?.getUser("default").?;
    try std.testing.expectEqual(@as(?[]const u8, null), default_user.password);

    storage.updateRequirepass("s3cret");
    try std.testing.expectEqualStrings("s3cret", default_user.password.?);

    // Empty string restores nopass behavior.
    storage.updateRequirepass("");
    try std.testing.expectEqual(@as(?[]const u8, null), default_user.password);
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

test "storage - xinfoStream FULL empty group has 12 elements" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    _ = try storage.xadd(allocator, "mystream", null, null, false, &[_][]const u8{ "f", "v" });
    try storage.xgroupCreate("mystream", "grp1", "0-0", null);

    const result = try storage.xinfoStream(allocator, "mystream", true, null, false);
    defer allocator.free(result);

    // Full mode group should have *12 elements (6 key-value pairs)
    try std.testing.expect(std.mem.find(u8, result, "*12\r\n") != null);
    // Should include all 6 keys
    try std.testing.expect(std.mem.find(u8, result, "entries-read") != null);
    try std.testing.expect(std.mem.find(u8, result, "pel-count") != null);
    try std.testing.expect(std.mem.find(u8, result, "last-delivered-id") != null);
    try std.testing.expect(std.mem.find(u8, result, "consumers") != null);
    try std.testing.expect(std.mem.find(u8, result, "pending") != null);
}

test "storage - xinfoStream FULL entries-read is nil for arbitrary_start" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    _ = try storage.xadd(allocator, "mystream", null, null, false, &[_][]const u8{ "f", "v" });
    // "0-0" is not matched by "0" or "$" checks, so arbitrary_start=true
    try storage.xgroupCreate("mystream", "grp1", "0-0", null);

    const result = try storage.xinfoStream(allocator, "mystream", true, null, false);
    defer allocator.free(result);

    // entries-read should be nil ($-1\r\n) for arbitrary_start groups
    try std.testing.expect(std.mem.find(u8, result, "entries-read\r\n$-1\r\n") != null);
}

test "storage - xinfoStream FULL entries-read is numeric for groups starting at 0" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    _ = try storage.xadd(allocator, "mystream", null, null, false, &[_][]const u8{ "f", "v" });
    // "0" exactly sets arbitrary_start=false and entries_read=0
    try storage.xgroupCreate("mystream", "grp1", "0", null);

    const result = try storage.xinfoStream(allocator, "mystream", true, null, false);
    defer allocator.free(result);

    // entries-read should be integer (not $-1) for non-arbitrary groups
    // 0 entries have been read (no XREADGROUP yet)
    try std.testing.expect(std.mem.find(u8, result, "entries-read\r\n:0\r\n") != null);
}

test "storage - xinfoStream FULL pending array has id/consumer/time/count" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    _ = try storage.xadd(allocator, "mystream", null, null, false, &[_][]const u8{ "f", "v" });
    try storage.xgroupCreate("mystream", "grp1", "0", null);
    // Read the entry (creates pending for consumer "c1")
    const read_result = try storage.xreadgroup(allocator, "grp1", "c1", "mystream", ">", null, false);
    defer if (read_result) |entries| {
        var list = entries;
        for (list.items) |*e| e.deinit(allocator);
        list.deinit(allocator);
    };

    const result = try storage.xinfoStream(allocator, "mystream", true, null, false);
    defer allocator.free(result);

    // Group's pending array should have *4 entries (id, consumer, delivery_time, delivery_count)
    try std.testing.expect(std.mem.find(u8, result, "*4\r\n") != null);
    // Consumer name "c1" should appear in pending
    try std.testing.expect(std.mem.find(u8, result, "$2\r\nc1\r\n") != null);
    // pel-count should be 1
    try std.testing.expect(std.mem.find(u8, result, "pel-count\r\n:1\r\n") != null);
}

test "storage - xinfoStream FULL consumers array has proper objects" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    _ = try storage.xadd(allocator, "mystream", null, null, false, &[_][]const u8{ "f", "v" });
    try storage.xgroupCreate("mystream", "grp1", "0", null);
    const read_result2 = try storage.xreadgroup(allocator, "grp1", "consumer1", "mystream", ">", null, false);
    defer if (read_result2) |entries| {
        var list = entries;
        for (list.items) |*e| e.deinit(allocator);
        list.deinit(allocator);
    };

    const result = try storage.xinfoStream(allocator, "mystream", true, null, false);
    defer allocator.free(result);

    // Each consumer object has 10 elements (5 key-value pairs)
    try std.testing.expect(std.mem.find(u8, result, "*10\r\n") != null);
    // Consumer name should appear
    try std.testing.expect(std.mem.find(u8, result, "$4\r\nname\r\n$9\r\nconsumer1\r\n") != null);
    // Consumer should have seen-time and active-time
    try std.testing.expect(std.mem.find(u8, result, "seen-time") != null);
    try std.testing.expect(std.mem.find(u8, result, "active-time") != null);
}

test "storage - getStreamLastId returns null for non-existent key" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    try std.testing.expectEqual(@as(?Value.StreamId, null), storage.getStreamLastId("nonexistent"));
}

test "storage - getStreamLastId returns null for non-stream type" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    _ = try storage.set(allocator, "mykey", "value");

    try std.testing.expectEqual(@as(?Value.StreamId, null), storage.getStreamLastId("mykey"));
}

test "storage - getStreamLastId returns correct last ID after XADD" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const fields = [_][]const u8{ "name", "alice" };
    _ = try storage.xadd("s", "1000-0", &fields, null, .{});
    const id2 = (try storage.xadd("s", "2000-0", &fields, null, .{})).?;

    const last = storage.getStreamLastId("s");
    try std.testing.expect(last != null);
    try std.testing.expectEqual(id2.ms, last.?.ms);
    try std.testing.expectEqual(id2.seq, last.?.seq);
}
