//! What a server has once, however many databases it has: its settings, users, scripts, logs,
//! counters and background threads.
//!
//! A database (`Storage`) only points to it, so that a setting holds for all of them, and so that
//! SWAPDB exchanges keys and nothing else.
//!
//! Allocation: it lives where `create` puts it until `destroy`. Threads keep its address.

const std = @import("std");
const assert = std.debug.assert;
const clock = @import("../utils/clock.zig");
const latency = @import("latency.zig");
const AclLog = @import("acl_log.zig").Log;
const Config = @import("config.zig").Config;
const CountedMemory = @import("counted_memory.zig").CountedMemory;
const LazyFreeTask = @import("lazyfree.zig").LazyFreeTask;
const ReplicationState = @import("replication.zig").ReplicationState;
const Saving = @import("saving.zig").Saving;
const ScriptStore = @import("../scripting/scripts.zig").ScriptStore;
const SlowLog = @import("slowlog.zig").SlowLog;
const Statistics = @import("statistics.zig").Statistics;
const Tracking = @import("tracking.zig").Tracking;
const Traffic = @import("../network/traffic.zig").Traffic;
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
    config: *Config,
    /// The users and what each may do.
    users: Users,
    acl_log: AclLog,
    /// Who is told when a key changes.
    tracking: Tracking,
    /// The file that the settings come from, which CONFIG REWRITE changes. Null if there is none.
    settings_path: ?[]const u8 = null,
    /// The scripts of EVAL and the libraries of FUNCTION LOAD.
    scripts: ScriptStore,
    slowlog: SlowLog,
    latency_monitor: latency.Monitor = .{},
    lazyfree_task: LazyFreeTask,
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
    last_save_time_s: i64,
    /// Changes since then.
    dirty_count: Atomic(u64) = .init(0),
    /// The children that have written copies of the data: `data_copy.zig`.
    forks_count: u64 = 0,
    /// How long all others waited for the last one to be there.
    last_fork_us: u64 = 0,
    statistics: Statistics,
    traffic: Traffic = .{},
    /// Null outside a server.
    replication: ?*ReplicationState = null,

    /// `port` and `bind` are where the server listens.
    pub fn create(parent: Allocator, io: std.Io, port: u16, bind: []const u8) !*ServerState {
        assert(bind.len > 0);
        const counted = try parent.create(CountedMemory);
        errdefer parent.destroy(counted);
        counted.* = .{ .parent = parent };
        const gpa = counted.allocator();
        const self = try gpa.create(ServerState);
        errdefer gpa.destroy(self);

        const config = try Config.init(gpa, io, port, bind);
        errdefer config.deinit();
        var users = try Users.init(gpa);
        errdefer users.deinit();
        var lazyfree_task = try LazyFreeTask.init(gpa, io);
        errdefer lazyfree_task.deinit();
        self.* = .{
            .memory = counted,
            .gpa = gpa,
            .io = io,
            .config = config,
            .users = users,
            .acl_log = .{ .gpa = gpa },
            .tracking = .init(gpa),
            .scripts = .init(gpa),
            .slowlog = .init(gpa),
            .statistics = .{ .gpa = gpa },
            .lazyfree_task = lazyfree_task,
            .random_source = .init(seed(io)),
            .run_id = randomId(io),
            .start_time_s = clock.unix_s(io),
            .last_save_time_s = clock.unix_s(io),
        };
        // From here on, the threads have the addresses of the tasks
        try self.lazyfree_task.start();
        return self;
    }

    /// A file is there with all but the last changes: those since then still count.
    pub fn noteSaved(self: *ServerState, changes_count: u64) void {
        self.last_save_time_s = clock.unix_s(self.io);
        _ = self.dirty_count.fetchSub(changes_count, .monotonic);
    }

    /// No database may use it any more.
    pub fn destroy(self: *ServerState) void {
        const gpa = self.gpa;
        // First the threads, which use what the others own
        self.lazyfree_task.deinit();
        self.users.deinit();
        self.acl_log.deinit();
        self.tracking.deinit();
        self.scripts.deinit();
        self.slowlog.deinit();
        self.statistics.deinit();
        self.config.deinit();
        const counted = self.memory;
        gpa.destroy(self);
        counted.parent.destroy(counted);
    }

    /// A cluster that is not enabled has this server alone, with all the slots.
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
