//! What a server has once, however many databases it has: its settings, users, scripts, logs,
//! counters and background threads.
//!
//! A database (`Storage`) only points to it, so that a setting holds for all of them, and so that
//! SWAPDB exchanges keys and nothing else.
//!
//! Allocation: it lives where `create` puts it until `destroy`. Threads and modules keep its
//! address.

const std = @import("std");
const assert = std.debug.assert;
const clock = @import("../utils/clock.zig");
const cluster_mod = @import("cluster.zig");
const latency = @import("latency.zig");
const memory = @import("memory.zig");
const AclLog = @import("acl_log.zig").Log;
const CountedMemory = @import("counted_memory.zig").CountedMemory;
const Saving = @import("saving.zig").Saving;
const ScriptStore = @import("../scripting/scripts.zig").ScriptStore;
const Tracking = @import("tracking.zig").Tracking;
const Users = @import("acl.zig").Users;

const Allocator = std.mem.Allocator;
const Atomic = std.atomic.Value;

pub const ServerState = struct {
    /// Everything that the server has is from here, but for this itself.
    memory: *CountedMemory,
    /// How much it had before there was any key or client.
    start_bytes: u64 = 0,
    gpa: Allocator,
    io: std.Io,
    /// The settings of CONFIG SET.
    config: *memory.Config,
    /// The users and what each may do.
    users: Users,
    acl_log: AclLog,
    /// Who is told when a key changes.
    tracking: Tracking,
    cluster: memory.ClusterState,
    /// Where the state of the cluster is saved.
    cluster_config_path: []const u8 = "nodes.conf",
    sentinel: memory.SentinelState,
    sentinel_config_path: []const u8 = "sentinel.conf",
    /// The file that the settings come from, which CONFIG REWRITE changes. Null if there is none.
    settings_path: ?[]const u8 = null,
    /// The scripts of EVAL and the libraries of FUNCTION LOAD.
    scripts: ScriptStore,
    modules: memory.ModuleStore,
    slowlog: memory.SlowLog,
    latency_monitor: latency.Monitor = .{},
    /// Null until HOTKEYS START.
    hotkey_tracker: ?*memory.HotkeyTracker = null,
    lazyfree_task: memory.LazyFreeTask,
    defrag_task: memory.DefragTask,
    /// DEBUG QUICKLIST-PACKED-THRESHOLD: a list with a longer element is no listpack.
    packed_node_len_max: i64 = 4096,
    /// DEBUG SET-ACTIVE-EXPIRE.
    active_expire_enabled: bool = true,

    /// For what need not be hard to guess.
    random_source: std.Random.DefaultPrng,
    /// 40 hex digits that are others at every start.
    run_id: [40]u8,
    start_time_s: i64,
    /// The file that SAVE or BGSAVE writes now.
    saving: Saving = .{},
    /// Unix time of the last such file. Zero if there was none.
    last_save_time_s: i64 = 0,
    /// The children that have written copies of the data: `data_copy.zig`.
    forks_count: u64 = 0,
    /// How long all others waited for the last one to be there.
    last_fork_us: u64 = 0,
    /// Changes since then.
    dirty_count: Atomic(u64) = .init(0),
    total_commands_processed: Atomic(u64) = .init(0),
    total_connections_received: Atomic(u64) = .init(0),
    keyspace_hits: Atomic(u64) = .init(0),
    keyspace_misses: Atomic(u64) = .init(0),
    expired_keys: Atomic(u64) = .init(0),
    evicted_keys: Atomic(u64) = .init(0),
    /// By the name of the command.
    command_stats: std.StringHashMapUnmanaged(memory.CommandStatEntry) = .empty,
    /// How many commands have answered with an error, also in transactions and scripts.
    failed_calls: u64 = 0,
    error_stats_mutex: std.Io.Mutex = .init,
    /// How often each kind of error was answered.
    error_stats: std.StringHashMapUnmanaged(u64) = .empty,

    /// `port` and `bind` are where the server listens.
    pub fn create(parent: Allocator, io: std.Io, port: u16, bind: []const u8) !*ServerState {
        assert(bind.len > 0);
        const counted = try parent.create(CountedMemory);
        errdefer parent.destroy(counted);
        counted.* = .{ .parent = parent };
        const gpa = counted.allocator();
        const self = try gpa.create(ServerState);
        errdefer gpa.destroy(self);

        const config = try memory.Config.init(gpa, io, port, bind);
        errdefer config.deinit();
        var users = try Users.init(gpa);
        errdefer users.deinit();
        var lazyfree_task = try memory.LazyFreeTask.init(gpa, io);
        errdefer lazyfree_task.deinit();
        var defrag_task = try memory.DefragTask.init(gpa, io);
        errdefer defrag_task.deinit();
        self.* = .{
            .memory = counted,
            .gpa = gpa,
            .io = io,
            .config = config,
            .users = users,
            .acl_log = .{ .gpa = gpa },
            .tracking = .init(gpa),
            .cluster = undefined, // It is too large for the stack
            .sentinel = .init(gpa, io),
            .scripts = .init(gpa),
            .modules = try .init(gpa, io),
            .slowlog = .init(gpa),
            .lazyfree_task = lazyfree_task,
            .defrag_task = defrag_task,
            .random_source = .init(seed(io)),
            .run_id = randomId(io),
            .start_time_s = clock.unix_s(io),
        };
        self.modules.server = self;
        self.cluster = .init(gpa, io);
        errdefer self.cluster.deinit();
        try addOwnNode(&self.cluster, port, bind);
        // From here on, the threads have the addresses of the tasks
        try self.lazyfree_task.start();
        return self;
    }

    /// No database may use it any more.
    pub fn destroy(self: *ServerState) void {
        const gpa = self.gpa;
        assert(self.error_stats_mutex.tryLock());
        // First the threads, which use what the others own
        self.lazyfree_task.deinit();
        self.defrag_task.deinit();
        self.users.deinit();
        self.acl_log.deinit();
        self.tracking.deinit();
        self.cluster.deinit();
        self.sentinel.deinit();
        self.scripts.deinit();
        self.modules.deinit();
        self.slowlog.deinit();
        if (self.hotkey_tracker) |tracker| tracker.deinit();
        freeCounters(gpa, &self.command_stats);
        freeCounters(gpa, &self.error_stats);
        self.config.deinit();
        const counted = self.memory;
        gpa.destroy(self);
        counted.parent.destroy(counted);
    }

    fn freeCounters(gpa: Allocator, counters: anytype) void {
        var it = counters.keyIterator();
        while (it.next()) |name| gpa.free(name.*);
        counters.deinit(gpa);
    }

    /// A cluster that is not enabled has this server alone, with all the slots.
    fn addOwnNode(cluster: *memory.ClusterState, port: u16, bind: []const u8) !void {
        const gpa = cluster.allocator;
        const id = randomId(cluster.io);
        const node = try gpa.create(cluster_mod.ClusterNode);
        {
            errdefer gpa.destroy(node);
            node.* = try .init(gpa, cluster.io, id, bind, port);
            errdefer node.deinit(gpa);
            const key = try gpa.dupe(u8, &id);
            errdefer gpa.free(key);
            try cluster.nodes.put(key, node);
        }
        cluster.myself = node;
        cluster.state = .ok;
        cluster.current_epoch = 1;
        try cluster.assignSlots(node, 0, cluster_mod.CLUSTER_SLOTS - 1);
    }

    pub fn random(self: *ServerState) std.Random {
        return self.random_source.random();
    }

    fn seed(io: std.Io) u64 {
        var bytes: [8]u8 = undefined;
        io.random(&bytes);
        return @bitCast(bytes);
    }

    fn randomId(io: std.Io) [40]u8 {
        var bytes: [20]u8 = undefined;
        io.random(&bytes);
        return std.fmt.bytesToHex(bytes, .lower);
    }
};
