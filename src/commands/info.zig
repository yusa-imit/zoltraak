//! INFO: what people and their monitoring want to know about a server.
//!
//! Every line that Redis 7.0 has is here, in its order, because a program may take one that is
//! missing for an error. What this server does not have or count is 0.
//!
//! Allocation: the text is in the arena of the command until it is in the reply.

const std = @import("std");
const builtin = @import("builtin");
const aof_mod = @import("../storage/aof.zig");
const call_mod = @import("call.zig");
const clock = @import("../utils/clock.zig");
const command_table = @import("command_table.zig");
const group_replies = @import("group_replies.zig");
const system_heap = @import("../utils/system_heap.zig");
const version = @import("../version.zig");
const Call = call_mod.Call;
const Map = @import("../storage/key_map.zig").Map;
const MemoryNumbers = @import("memory.zig").Numbers;
const Rates = @import("../storage/rates.zig").Rates;
const ReplicationState = @import("../storage/replication.zig").ReplicationState;
const Storage = @import("../storage/memory.zig").Storage;
const Syncs = @import("../storage/replication.zig").Syncs;

const Allocator = std.mem.Allocator;
const Writer = std.Io.Writer;

pub const commands = [_]struct { []const u8, call_mod.Command }{.{ "INFO", info }};

/// The parts of INFO, in the order in which they are told.
const Section = enum {
    server,
    clients,
    memory,
    persistence,
    stats,
    replication,
    cpu,
    modules,
    commandstats,
    errorstats,
    latencystats,
    cluster,
    keyspace,

    fn title(self: Section) []const u8 {
        return switch (self) {
            .cpu => "CPU",
            inline else => |section| comptime blk: {
                const name = @tagName(section);
                break :blk [1]u8{std.ascii.toUpper(name[0])} ++ name[1..];
            },
        };
    }

    fn write(self: Section, call: *Call, w: *Writer) !void {
        return switch (self) {
            .server => writeServer(call, w),
            .clients => writeClients(call, w),
            .memory => writeMemory(call, w),
            .persistence => writePersistence(call, w),
            .stats => writeStats(call, w),
            .replication => writeReplication(call, w),
            .cpu => writeCpu(call, w),
            .modules => {}, // There are none
            .commandstats => writeCommandStats(call, w),
            .errorstats => writeErrorStats(call, w),
            .latencystats => writeLatencyStats(call, w),
            .cluster => writeLines(w, .{ .cluster_enabled = call.client.session.isForCluster() }),
            .keyspace => writeKeyspace(call, w),
        };
    }
};

const Sections = std.enums.EnumSet(Section);

/// What a client gets that names none.
const usual_sections: Sections = .initMany(&.{
    .server, .clients, .memory,     .persistence, .stats,    .replication,
    .cpu,    .modules, .errorstats, .cluster,     .keyspace,
});

/// Redis does not mind names that it does not know.
fn sectionsOf(names: []const []const u8) Sections {
    if (names.len == 0) return usual_sections;
    var sections: Sections = .empty;
    for (names) |name| {
        const eql = std.ascii.eqlIgnoreCase;
        if (eql(name, "all") or eql(name, "everything")) return .full;
        if (eql(name, "default")) sections.setUnion(usual_sections);
        for (std.enums.values(Section)) |section| {
            if (eql(name, @tagName(section))) sections.insert(section);
        }
    }
    return sections;
}

/// INFO [section ...]
fn info(call: *Call) !void {
    var text: Writer.Allocating = .init(call.arena);
    const w = &text.writer;
    const sections = sectionsOf(call.words[1..]);
    var wanted = sections.iterator();
    while (wanted.next()) |section| {
        if (text.written().len > 0) try w.writeAll("\r\n");
        try w.print("# {s}\r\n", .{section.title()});
        try section.write(call, w);
    }
    try call.reply.verbatim(text.written());
}

/// Write each field of `lines`, which is a number, a text or a yes or no, with its name before it.
fn writeLines(w: *Writer, lines: anytype) Writer.Error!void {
    inline for (comptime std.meta.fieldNames(@TypeOf(lines))) |name| {
        const value = @field(lines, name);
        const format = name ++ if (@typeInfo(@TypeOf(value)) == .pointer) ":{s}\r\n" else ":{d}\r\n";
        try w.print(format, .{if (@TypeOf(value) == bool) @intFromBool(value) else value});
    }
}

fn writeServer(call: *Call, w: *Writer) !void {
    const state = call.storage.server;
    const io = call.storage.io;
    const uptime_s = clock.unix_s(io) - state.start_time_s;
    const hz = call.storage.config.integer("hz");
    const lru_clock: u24 = @truncate(@as(u64, @intCast(clock.unix_s(io))));
    const executable = std.process.executablePathAlloc(io, call.arena) catch "";
    try writeLines(w, .{
        .redis_version = version.redis,
        .server_name = "zoltraak",
        .zoltraak_version = version.own,
        .redis_git_sha1 = "00000000",
        .redis_git_dirty = 0,
        .redis_build_id = "zoltraak",
        .redis_mode = if (call.client.session.isForCluster()) "cluster" else "standalone",
        .os = try systemName(call.arena),
        .arch_bits = @bitSizeOf(usize),
        .monotonic_clock = "POSIX clock_gettime",
        .multiplexing_api = switch (builtin.os.tag) {
            .linux => "epoll",
            .macos, .freebsd, .openbsd, .netbsd, .dragonfly => "kqueue",
            else => "select",
        },
        .atomicvar_api = "atomic-builtin",
        .gcc_version = "0.0.0",
        .process_id = if (builtin.os.tag == .linux) std.os.linux.getpid() else std.c.getpid(),
        .process_supervised = "no",
        .run_id = @as([]const u8, &state.run_id),
        .tcp_port = call.storage.config.integer("port"),
        .server_time_usec = clock.unix_us(io),
        .uptime_in_seconds = uptime_s,
        .uptime_in_days = @divTrunc(uptime_s, 24 * 60 * 60),
        .hz = hz,
        .configured_hz = hz,
        .lru_clock = lru_clock,
        .executable = executable,
        .config_file = state.settings_path orelse "",
        .io_threads_active = 0,
    });
}

/// Its name, version and processor, as in Redis.
fn systemName(arena: Allocator) Allocator.Error![]const u8 {
    const system = std.posix.uname();
    return std.fmt.allocPrint(arena, "{s} {s} {s}", .{
        std.mem.sliceTo(&system.sysname, 0),
        std.mem.sliceTo(&system.release, 0),
        std.mem.sliceTo(&system.machine, 0),
    });
}

fn writeClients(call: *Call, w: *Writer) !void {
    const turn = call.storage.turn;
    try writeLines(w, .{
        .connected_clients = call.client.session.client_registry.countWithoutReplicas(),
        .cluster_connections = 0,
        .maxclients = call.storage.config.integer("maxclients"),
        .client_recent_max_input_buffer = 0,
        .client_recent_max_output_buffer = 0,
        .blocked_clients = if (turn) |t| t.waits.len() else 0,
        .tracking_clients = call.storage.server.tracking.clients.count(),
        .clients_in_timeout_table = 0,
        .total_blocking_keys = 0,
        .total_blocking_keys_on_nokey = 0,
        .total_watched_keys = if (turn) |t| try t.countWatchedKeys(call.arena) else 0,
    });
}

fn writeMemory(call: *Call, w: *Writer) !void {
    const arena = call.arena;
    const server = call.storage.server;
    const limits = &call.storage.config.limits;
    const now: MemoryNumbers = .read(call.databases, call.client.session.repl);
    const machine_bytes = std.process.totalSystemMemory() catch 0;
    try writeLines(w, .{
        .used_memory = now.used,
        .used_memory_human = try sizeText(arena, now.used),
        .used_memory_rss = now.resident,
        .used_memory_rss_human = try sizeText(arena, now.resident),
        .used_memory_peak = now.peak,
        .used_memory_peak_human = try sizeText(arena, now.peak),
        .used_memory_peak_perc = try std.fmt.allocPrint(arena, "{d:.2}%", .{now.peakPercentage()}),
        .used_memory_overhead = now.overhead,
        .used_memory_startup = now.start,
        .used_memory_dataset = now.dataset(),
        .used_memory_dataset_perc = try std.fmt.allocPrint(arena, "{d:.2}%", .{
            now.datasetPercentage(),
        }),
        .allocator_allocated = now.used,
        .allocator_active = now.resident,
        .allocator_resident = now.resident,
        .total_system_memory = machine_bytes,
        .total_system_memory_human = try sizeText(arena, machine_bytes),
        .used_memory_lua = now.lua,
        .used_memory_vm_eval = now.lua,
        .used_memory_lua_human = try sizeText(arena, now.lua),
        .used_memory_scripts_eval = 0,
        .number_of_cached_scripts = server.scripts.scripts.count(),
        .number_of_functions = server.scripts.libraries.functions.count(),
        .number_of_libraries = server.scripts.libraries.libraries.count(),
        .used_memory_vm_functions = 0, // They are in the same one
        .used_memory_vm_total = now.lua,
        .used_memory_vm_total_human = try sizeText(arena, now.lua),
        .used_memory_functions = 0,
        .used_memory_scripts = 0,
        .used_memory_scripts_human = "0B",
        .maxmemory = limits.bytes_max,
        .maxmemory_human = try sizeText(arena, limits.bytes_max),
        .maxmemory_policy = @as([]const u8, @tagName(limits.policy)),
        .allocator_frag_ratio = try ratioText(arena, now.fragmentation()),
        .allocator_frag_bytes = now.fragmentationBytes(),
        .allocator_rss_ratio = "1.00",
        .allocator_rss_bytes = 0,
        .rss_overhead_ratio = "1.00",
        .rss_overhead_bytes = 0,
        .mem_fragmentation_ratio = try ratioText(arena, now.fragmentation()),
        .mem_fragmentation_bytes = now.fragmentationBytes(),
        .mem_not_counted_for_evict = now.replicas,
        .mem_replication_backlog = now.backlog,
        .mem_total_replication_buffers = now.replicas,
        .mem_clients_slaves = now.replicas,
        .mem_clients_normal = 0,
        .mem_cluster_links = 0,
        .mem_aof_buffer = 0,
        .mem_allocator = system_heap.name,
        .active_defrag_running = 0,
        .lazyfree_pending_objects = server.lazyfree_task.getPendingCount(),
        .lazyfreed_objects = server.lazyfree_task.getFreedCount(),
    });
}

fn ratioText(arena: Allocator, ratio: f64) Allocator.Error![]const u8 {
    return std.fmt.allocPrint(arena, "{d:.2}", .{ratio});
}

/// A number of bytes for people.
fn sizeText(arena: Allocator, bytes: u64) Allocator.Error![]const u8 {
    if (bytes < 1024) return std.fmt.allocPrint(arena, "{d}B", .{bytes});
    var value = @as(f64, @floatFromInt(bytes)) / 1024;
    var units: []const u8 = "KMGTPE";
    while (value >= 1024 and units.len > 1) : (units = units[1..]) value /= 1024;
    return std.fmt.allocPrint(arena, "{d:.2}{c}", .{ value, units[0] });
}

test "sizeText has two digits after the point and the largest unit that fits" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    for ([_]struct { u64, []const u8 }{
        .{ 0, "0B" },
        .{ 1023, "1023B" },
        .{ 1024, "1.00K" },
        .{ 1536 * 1024, "1.50M" },
        .{ std.math.maxInt(u64), "16.00E" },
    }) |case| {
        const text = try sizeText(arena_state.allocator(), case[0]);
        try std.testing.expectEqualStrings(case[1], text);
    }
}

fn writePersistence(call: *Call, w: *Writer) !void {
    const state = call.storage.server;
    const saving = &state.saving;
    const now_us = clock.awake_us(call.storage.io);
    const since_us = if (saving.under_way) |under_way| under_way.since_us else null;
    const has_failed = saving.failed > 0 and saving.failed == saving.ended;
    try writeLines(w, .{
        .loading = 0,
        .async_loading = 0,
        .current_cow_peak = 0,
        .current_cow_size = 0,
        .current_cow_size_age = 0,
        .current_fork_perc = "0.00",
        .current_save_keys_processed = 0,
        .current_save_keys_total = 0,
        .rdb_changes_since_last_save = state.dirty_count.load(.monotonic),
        .rdb_bgsave_in_progress = since_us != null,
        .rdb_last_save_time = state.last_save_time_s,
        .rdb_last_bgsave_status = if (has_failed) "err" else "ok",
        .rdb_last_bgsave_time_sec = secondsOf(if (saving.ended > 0) saving.last_us else null),
        .rdb_current_bgsave_time_sec = secondsOf(if (since_us) |us| now_us - us else null),
        .rdb_saves = saving.count,
        .rdb_last_cow_size = 0,
        .rdb_last_load_keys_expired = 0,
        .rdb_last_load_keys_loaded = 0,
    });
    // A group has its own log instead
    const aof = call.client.session.aof;
    const log = if (aof != null and !aof.?.isInGroup()) aof else null;
    const progress = if (log) |l| l.progress else aof_mod.Progress{};
    const rewrite_us = if (progress.since_us) |us| now_us - us else null;
    try writeLines(w, .{
        .aof_enabled = log != null,
        .aof_rewrite_in_progress = progress.since_us != null,
        .aof_rewrite_scheduled = progress.is_wanted,
        .aof_last_rewrite_time_sec = secondsOf(progress.last_us),
        .aof_current_rewrite_time_sec = secondsOf(rewrite_us),
        .aof_last_bgrewrite_status = if (progress.failed_count > 0) "err" else "ok",
        .aof_rewrites = progress.count,
        .aof_rewrites_consecutive_failures = progress.failed_count,
        .aof_last_write_status = if (log != null and log.?.failing) "err" else "ok",
        .aof_last_cow_size = 0,
        .module_fork_in_progress = 0,
        .module_fork_last_cow_size = 0,
    });
    if (log) |l| try writeLines(w, .{
        .aof_current_size = l.length(),
        .aof_base_size = l.baseLen(),
        .aof_pending_rewrite = 0,
        .aof_buffer_length = 0,
        .aof_pending_bio_fsync = 0,
        .aof_delayed_fsync = 0,
    });
}

/// How long something took, or -1 if there was nothing.
fn secondsOf(duration_us: ?i64) i64 {
    return @divFloor(duration_us orelse return -1, 1_000_000);
}

fn writeStats(call: *Call, w: *Writer) !void {
    const state = call.storage.server;
    const statistics = &state.statistics;
    const pubsub = call.client.pubsub;
    const tracking = &state.tracking;
    const denied = &state.acl_log.denied_counts;
    const repl = call.client.session.repl;
    const syncs: Syncs = if (repl) |r| r.syncs else .{};
    const traffic = &state.traffic;
    try writeLines(w, .{
        .total_connections_received = statistics.connections_count,
        .total_commands_processed = statistics.commands_count,
        .instantaneous_ops_per_sec = @as(u64, @round(statistics.rates.of(.commands))),
        .total_net_input_bytes = traffic.from_clients.bytes(),
        .total_net_output_bytes = traffic.to_clients.bytes(),
        .total_net_repl_input_bytes = traffic.from_primary.bytes(),
        .total_net_repl_output_bytes = traffic.to_replicas.bytes(),
        .instantaneous_input_kbps = try kbps(call, .from_clients),
        .instantaneous_output_kbps = try kbps(call, .to_clients),
        .instantaneous_input_repl_kbps = try kbps(call, .from_primary),
        .instantaneous_output_repl_kbps = try kbps(call, .to_replicas),
        .rejected_connections = statistics.refused_count,
        .sync_full = syncs.full,
        .sync_partial_ok = syncs.partial,
        .sync_partial_err = syncs.refused,
        .expired_keys = statistics.expired_count - statistics.expired_before_count,
        .expired_stale_perc = "0.00",
        .expired_time_cap_reached_count = 0,
        .expire_cycle_cpu_milliseconds = 0,
        .evicted_keys = statistics.evicted_count,
        .evicted_clients = 0,
        .total_eviction_exceeded_time = 0,
        .current_eviction_exceeded_time = 0,
        .keyspace_hits = statistics.hits_count,
        .keyspace_misses = statistics.misses_count,
        .pubsub_channels = pubsub.allNames(.channel).len,
        .pubsub_patterns = pubsub.allNames(.pattern).len,
        .pubsubshard_channels = pubsub.allNames(.shard).len,
        .latest_fork_usec = state.last_fork_us,
        .total_forks = state.forks_count,
        .migrate_cached_sockets = 0,
        .slave_expires_tracked_keys = 0,
        // Nothing moves values to closer places here: see `activedefrag` in the settings
        .active_defrag_hits = 0,
        .active_defrag_misses = 0,
        .active_defrag_key_hits = 0,
        .active_defrag_key_misses = 0,
        .total_active_defrag_time = 0,
        .current_active_defrag_time = 0,
        .tracking_total_keys = tracking.readers.count(),
        .tracking_total_items = tracking.reads_count,
        .tracking_total_prefixes = tracking.audiences.count(),
        .unexpected_error_replies = if (repl) |r| r.failed_count else 0,
        .total_error_replies = statistics.countErrors(),
        .dump_payload_sanitizations = 0,
        .total_reads_processed = traffic.from_clients.calls() + traffic.from_primary.calls(),
        .total_writes_processed = traffic.to_clients.calls() + traffic.to_replicas.calls(),
        .io_threaded_reads_processed = 0,
        .io_threaded_writes_processed = 0,
        .reply_buffer_shrinks = 0,
        .reply_buffer_expands = 0,
        .acl_access_denied_auth = denied.get(.auth),
        .acl_access_denied_cmd = denied.get(.command),
        .acl_access_denied_key = denied.get(.key),
        .acl_access_denied_channel = denied.get(.channel),
    });
}

/// Kilobytes in a second.
fn kbps(call: *Call, comptime flow: Rates.Counter) Allocator.Error![]const u8 {
    return ratioText(call.arena, call.storage.server.statistics.rates.of(flow) / 1024);
}

fn writeReplication(call: *Call, w: *Writer) !void {
    const repl = call.client.session.repl orelse return;
    const config = call.storage.config;
    try writeLines(w, .{ .role = if (repl.role == .primary) "master" else "slave" });
    if (repl.group) |group| return group_replies.writeInfo(w, repl, group);

    if (repl.role == .replica) {
        const is_up = repl.link == .up;
        const now_ms = clock.awake_ms(repl.io);
        try writeLines(w, .{
            .master_host = @as([]const u8, repl.primary_host orelse "unknown"),
            .master_port = repl.primary_port,
            .master_link_status = if (is_up) "up" else "down",
            .master_last_io_seconds_ago = if (is_up) msToS(now_ms - repl.heard_ms) else -1,
            .master_sync_in_progress = repl.link == .syncing,
            .slave_read_repl_offset = repl.repl_offset,
            .slave_repl_offset = repl.repl_offset,
        });
        if (!is_up) try writeLines(w, .{
            .master_link_down_since_seconds = if (repl.lost_ms) |ms| msToS(now_ms - ms) else -1,
        });
        try writeLines(w, .{
            .slave_priority = config.integer("replica-priority"),
            .slave_read_only = 1,
            .replica_announced = config.isOn("replica-announced"),
        });
    }
    try writeReplicas(call, w, repl);

    const stage = if (repl.failover) |failover| failover.stage else .failed;
    const none: ReplicationState.Previous = .{ .replid = @splat('0'), .offset = -2 };
    const previous = repl.previous orelse none;
    try writeLines(w, .{
        .master_failover_state = switch (stage) {
            .waiting => "waiting-for-sync",
            .handing_over => "failover-in-progress",
            .failed => "no-failover",
        },
        .master_replid = @as([]const u8, &repl.replid),
        .master_replid2 = @as([]const u8, &previous.replid),
        .master_repl_offset = repl.repl_offset,
        .second_repl_offset = previous.offset + 1,
        .repl_backlog_active = repl.backlog != null,
        .repl_backlog_size = config.integer("repl-backlog-size"),
        .repl_backlog_first_byte_offset = if (repl.backlog) |*log| log.start() + 1 else 0,
        .repl_backlog_histlen = if (repl.backlog) |*log| log.len else 0,
    });
}

fn writeReplicas(call: *Call, w: *Writer, repl: *const ReplicationState) !void {
    try writeLines(w, .{ .connected_slaves = repl.replicas.items.len });
    const needed = call.storage.config.replicas_needed;
    if (!needed.isNone()) {
        try writeLines(w, .{ .min_slaves_good_slaves = repl.countGoodReplicas(needed) });
    }
    const now_ms = clock.awake_ms(repl.io);
    for (repl.replicas.items, 0..) |*replica, number| {
        var ip_buffer: [64]u8 = undefined;
        try w.print("slave{d}:ip={s},port={d},state={s},offset={d},lag={d}\r\n", .{
            number,
            replica.host(&ip_buffer),
            replica.introduction.port,
            switch (replica.state) {
                .handshake => "wait_bgsave",
                .rdb_transfer => "send_bulk",
                .online => "online",
            },
            replica.repl_offset,
            msToS(now_ms - (replica.heard_ms orelse now_ms)),
        });
    }
}

fn msToS(duration_ms: i64) i64 {
    return @divFloor(duration_ms, 1000);
}

/// How long the server and its children have computed.
fn writeCpu(call: *Call, w: *Writer) !void {
    const own = std.posix.getrusage(std.posix.rusage.SELF);
    const children = std.posix.getrusage(std.posix.rusage.CHILDREN);
    const system = try timeText(call.arena, own.stime);
    const user = try timeText(call.arena, own.utime);
    try writeLines(w, .{
        .used_cpu_sys = system,
        .used_cpu_user = user,
        .used_cpu_sys_children = try timeText(call.arena, children.stime),
        .used_cpu_user_children = try timeText(call.arena, children.utime),
        // Any thread runs commands
        .used_cpu_sys_main_thread = system,
        .used_cpu_user_main_thread = user,
    });
}

fn timeText(arena: Allocator, time: std.posix.timeval) Allocator.Error![]const u8 {
    return std.fmt.allocPrint(arena, "{d}.{d:0>6}", .{ time.sec, @as(u32, @intCast(time.usec)) });
}

fn writeCommandStats(call: *Call, w: *Writer) !void {
    for (call.storage.server.statistics.commands, 0..) |use, number| {
        const stat = use orelse continue;
        const usec: f64 = @floatFromInt(stat.usec);
        const calls: f64 = @floatFromInt(@max(1, stat.calls));
        try w.print("cmdstat_{s}:calls={d},usec={d},usec_per_call={d:.2},rejected_calls={d}," ++
            "failed_calls={d}\r\n", .{
            command_table.withNumber(number).name, stat.calls,          stat.usec,
            usec / calls,                          stat.rejected_calls, stat.failed_calls,
        });
    }
}

/// How long the commands took, as exact as the times of LATENCY HISTOGRAM.
fn writeLatencyStats(call: *Call, w: *Writer) !void {
    for (call.storage.server.statistics.commands, 0..) |use, number| {
        const stat = use orelse continue;
        if (stat.calls == 0) continue;
        const times = &stat.times;
        const line = "latency_percentiles_usec_{s}:p50={d}.000,p99={d}.000,p99.9={d}.000\r\n";
        try w.print(line, .{
            command_table.withNumber(number).name, times.percentile(500),
            times.percentile(990),                 times.percentile(999),
        });
    }
}

/// How many errors of each kind there were, by their names.
fn writeErrorStats(call: *Call, w: *Writer) !void {
    const errors = &call.storage.server.statistics.errors;
    var names: std.ArrayList([]const u8) = .empty;
    var it = errors.keyIterator();
    while (it.next()) |name| try names.append(call.arena, name.*);
    std.mem.sort([]const u8, names.items, {}, isBefore);
    for (names.items) |name| {
        try w.print("errorstat_{s}:count={d}\r\n", .{ name, errors.get(name).? });
    }
}

fn isBefore(_: void, a: []const u8, b: []const u8) bool {
    return std.mem.lessThan(u8, a, b);
}

/// One line about each database that has keys.
fn writeKeyspace(call: *Call, w: *Writer) !void {
    for (call.databases) |*database| {
        const map = &database.data.map;
        if (map.count() == 0) continue;
        try w.print("db{d}:keys={d},expires={d},avg_ttl={d}\r\n", .{
            database.index,
            map.count(),
            map.expiring_count,
            averageTtl(map, database.nowMs()),
        });
    }
}

/// For how long keys that expire still live, in milliseconds. Keys have places by chance, so in a
/// big map some of them can stand for all.
fn averageTtl(map: *const Map, now_ms: i64) i64 {
    const places_max = 16 * 1024;
    var sum_ms: i64 = 0;
    var count: i64 = 0;
    var it = map.places.iterator();
    while (it.next()) |place| {
        if (it.placesPassed() > places_max) break;
        const expires_at_ms = place.value_ptr.expires_at_ms;
        if (expires_at_ms == Map.never) continue;
        sum_ms +|= @max(0, expires_at_ms -| now_ms);
        count += 1;
    }
    return if (count == 0) 0 else @divTrunc(sum_ms, count);
}

test "averageTtl leaves out keys that stay" {
    const storage = try Storage.init(std.testing.allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();
    const map = &storage.data.map;
    try storage.putText("stays", "value", null);
    try std.testing.expectEqual(0, averageTtl(map, 0));
    try storage.putText("a", "value", 10_000);
    try storage.putText("b", "value", 30_000);
    try std.testing.expectEqual(20_000, averageTtl(map, 0));
    // One that is over but still there has no time left
    try std.testing.expectEqual(5_000, averageTtl(map, 20_000));
}
