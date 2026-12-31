//! INFO (`src/commands/info.zig`): which parts of it a client gets, and what they say.

const std = @import("std");
const testing = std.testing;
const replicas = @import("replicas.zig");
const running_server = @import("running_server.zig");
const stored_data = @import("stored_data.zig");

const Io = std.Io;
const Running = running_server.Running;

const io = testing.io;

/// The titles of all parts, in one line.
fn titlesOf(client: Io.net.Stream, request: []const u8, buffer: []u8) ![]const u8 {
    try running_server.write_all(client, request);
    var read_buffer: [4096]u8 = undefined;
    var reader = client.reader(io, &read_buffer);
    const head = try reader.interface.takeDelimiterInclusive('\n');
    var left = try std.fmt.parseInt(usize, std.mem.trimEnd(u8, head[1..], "\r\n"), 10) + 2;
    var titles: Io.Writer = .fixed(buffer);
    while (left > 0) {
        const line = try reader.interface.takeDelimiterInclusive('\n');
        left -= line.len;
        if (line[0] == '#') try titles.print("{s} ", .{std.mem.trimEnd(u8, line[2..], "\r\n")});
    }
    return titles.buffered();
}

test "INFO: the parts that Redis 7.0 gives" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(io);
    const all = "Server Clients Memory Persistence Stats Replication CPU Modules Commandstats " ++
        "Errorstats Latencystats Cluster Keyspace ";
    const usual = "Server Clients Memory Persistence Stats Replication CPU Modules Errorstats " ++
        "Cluster Keyspace ";
    for ([_][2][]const u8{
        .{ "INFO\r\n", usual },
        .{ "INFO default\r\n", usual },
        .{ "INFO all\r\n", all },
        .{ "INFO everything\r\n", all },
        .{ "INFO CPU\r\n", "CPU " },
        // More than one, in the usual order and each once
        .{ "INFO keyspace server Server\r\n", "Server Keyspace " },
        .{ "INFO default commandstats latencystats\r\n", all },
        .{ "INFO nosuch\r\n", "" },
        .{ "INFO nosuch stats\r\n", "Stats " },
    }) |pair| {
        var buffer: [512]u8 = undefined;
        try testing.expectEqualStrings(pair[1], try titlesOf(client, pair[0], &buffer));
    }
}

/// The lines of the parts in Redis 7.0.15, in its order. Programs take what is not there for an
/// error, or for a server that they do not know.
const lines_in_redis =
    \\# Server
    \\redis_version redis_git_sha1 redis_git_dirty redis_build_id redis_mode os arch_bits
    \\monotonic_clock multiplexing_api atomicvar_api gcc_version process_id process_supervised run_id
    \\tcp_port server_time_usec uptime_in_seconds uptime_in_days hz configured_hz lru_clock
    \\executable config_file io_threads_active
    \\# Clients
    \\connected_clients cluster_connections maxclients client_recent_max_input_buffer
    \\client_recent_max_output_buffer blocked_clients tracking_clients clients_in_timeout_table
    \\# Memory
    \\used_memory used_memory_human used_memory_rss used_memory_rss_human used_memory_peak
    \\used_memory_peak_human used_memory_peak_perc used_memory_overhead used_memory_startup
    \\used_memory_dataset used_memory_dataset_perc allocator_allocated allocator_active
    \\allocator_resident total_system_memory total_system_memory_human used_memory_lua
    \\used_memory_vm_eval used_memory_lua_human used_memory_scripts_eval number_of_cached_scripts
    \\number_of_functions number_of_libraries used_memory_vm_functions used_memory_vm_total
    \\used_memory_vm_total_human used_memory_functions used_memory_scripts used_memory_scripts_human
    \\maxmemory maxmemory_human maxmemory_policy allocator_frag_ratio allocator_frag_bytes
    \\allocator_rss_ratio allocator_rss_bytes rss_overhead_ratio rss_overhead_bytes
    \\mem_fragmentation_ratio mem_fragmentation_bytes mem_not_counted_for_evict
    \\mem_replication_backlog mem_total_replication_buffers mem_clients_slaves mem_clients_normal
    \\mem_cluster_links mem_aof_buffer mem_allocator active_defrag_running lazyfree_pending_objects
    \\lazyfreed_objects
    \\# Persistence
    \\loading async_loading current_cow_peak current_cow_size current_cow_size_age current_fork_perc
    \\current_save_keys_processed current_save_keys_total rdb_changes_since_last_save
    \\rdb_bgsave_in_progress rdb_last_save_time rdb_last_bgsave_status rdb_last_bgsave_time_sec
    \\rdb_current_bgsave_time_sec rdb_saves rdb_last_cow_size rdb_last_load_keys_expired
    \\rdb_last_load_keys_loaded aof_enabled aof_rewrite_in_progress aof_rewrite_scheduled
    \\aof_last_rewrite_time_sec aof_current_rewrite_time_sec aof_last_bgrewrite_status aof_rewrites
    \\aof_rewrites_consecutive_failures aof_last_write_status aof_last_cow_size
    \\module_fork_in_progress module_fork_last_cow_size aof_current_size aof_base_size
    \\aof_pending_rewrite aof_buffer_length aof_pending_bio_fsync aof_delayed_fsync
    \\# Stats
    \\total_connections_received total_commands_processed instantaneous_ops_per_sec
    \\total_net_input_bytes total_net_output_bytes total_net_repl_input_bytes
    \\total_net_repl_output_bytes instantaneous_input_kbps instantaneous_output_kbps
    \\instantaneous_input_repl_kbps instantaneous_output_repl_kbps rejected_connections sync_full
    \\sync_partial_ok sync_partial_err expired_keys expired_stale_perc
    \\expired_time_cap_reached_count expire_cycle_cpu_milliseconds evicted_keys evicted_clients
    \\total_eviction_exceeded_time current_eviction_exceeded_time keyspace_hits keyspace_misses
    \\pubsub_channels pubsub_patterns pubsubshard_channels latest_fork_usec total_forks
    \\migrate_cached_sockets slave_expires_tracked_keys active_defrag_hits active_defrag_misses
    \\active_defrag_key_hits active_defrag_key_misses total_active_defrag_time
    \\current_active_defrag_time tracking_total_keys tracking_total_items tracking_total_prefixes
    \\unexpected_error_replies total_error_replies dump_payload_sanitizations total_reads_processed
    \\total_writes_processed io_threaded_reads_processed io_threaded_writes_processed
    \\reply_buffer_shrinks reply_buffer_expands
    \\# Replication
    \\role connected_slaves master_failover_state master_replid master_replid2 master_repl_offset
    \\second_repl_offset repl_backlog_active repl_backlog_size repl_backlog_first_byte_offset
    \\repl_backlog_histlen
    \\# CPU
    \\used_cpu_sys used_cpu_user used_cpu_sys_children used_cpu_user_children
    \\used_cpu_sys_main_thread used_cpu_user_main_thread
    \\# Cluster
    \\cluster_enabled
;

const Info = struct {
    text: []const u8,

    fn ask(client: Io.net.Stream, arena: std.mem.Allocator, section: []const u8) !Info {
        const line = try std.fmt.allocPrint(arena, "INFO {s}", .{section});
        return .{ .text = (try stored_data.send(client, arena, line)).text };
    }

    /// Fails if there is no such line.
    fn valueOf(self: *const Info, name: []const u8) ![]const u8 {
        var lines = std.mem.splitSequence(u8, self.text, "\r\n");
        while (lines.next()) |line| {
            const colon = std.mem.findScalar(u8, line, ':') orelse continue;
            if (std.mem.eql(u8, line[0..colon], name)) return line[colon + 1 ..];
        }
        std.debug.print("no {s} in\n{s}\n", .{ name, self.text });
        return error.NoSuchLine;
    }

    fn numberOf(self: *const Info, name: []const u8) !u64 {
        return std.fmt.parseInt(u64, try self.valueOf(name), 10);
    }

    /// Each of `lines` is a name with its value.
    fn expectLines(self: *const Info, lines: []const [2][]const u8) !void {
        for (lines) |line| {
            testing.expectEqualStrings(line[1], try self.valueOf(line[0])) catch |err| {
                std.debug.print("this was {s}\n", .{line[0]});
                return err;
            };
        }
    }
};

test "INFO: every line that Redis 7.0 has, and in its order" {
    var dir = testing.tmpDir(.{});
    defer dir.cleanup();
    var path_buffer: [Io.Dir.max_path_bytes]u8 = undefined;
    const path = path_buffer[0..try dir.dir.realPath(io, &path_buffer)];
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var running: Running = undefined;
    const log_path = try std.fs.path.join(arena, &.{ path, "log" });
    try running.startWith(testing.allocator, .{ .path = log_path, .io = io });
    defer running.deinit();
    const client = try running.connect();
    defer client.close(io);
    const info: Info = try .ask(client, arena, "everything");
    var place: usize = 0;
    var names = std.mem.tokenizeAny(u8, lines_in_redis, " \n");
    while (names.next()) |name| {
        const is_title = name[0] == '#';
        const start = if (is_title)
            try std.fmt.allocPrint(arena, "# {s}\r\n", .{names.next().?})
        else
            try std.fmt.allocPrint(arena, "\r\n{s}:", .{name});
        place = std.mem.findPos(u8, info.text, place, start) orelse {
            std.debug.print("no {s} where it has to be, in\n{s}\n", .{ start, info.text });
            return error.NoSuchLine;
        };
        // The next line needs the end of this one
        if (!is_title) place += start.len;
    }
}

test "INFO says where and how the server runs" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(io);
    const info: Info = try .ask(client, arena, "server");
    try testing.expectEqual(running.port, try info.numberOf("tcp_port"));
    try testing.expect(try info.numberOf("uptime_in_seconds") < 100);
    try testing.expectEqual(40, (try info.valueOf("run_id")).len);
    // It runs within the tests
    try testing.expectEqualStrings(
        try std.process.executablePathAlloc(io, arena),
        try info.valueOf("executable"),
    );
    try info.expectLines(&.{ .{ "redis_mode", "standalone" }, .{ "config_file", "" } });
}

test "CONFIG RESETSTAT begins anew to count" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(io);
    const requests = [_][]const u8{
        "SET text value", "GET text", "GET none", "HSET text a b", "SET a b PX 1", "NOPE",
    };
    for (requests) |request| _ = try stored_data.send(client, arena, request);
    try io.sleep(.fromMilliseconds(2), .awake);
    _ = try stored_data.send(client, arena, "GET a");
    const before: Info = try .ask(client, arena, "stats commandstats errorstats");
    try before.expectLines(&.{
        .{ "total_connections_received", "1" },
        // One was no command
        .{ "total_commands_processed", "6" },
        .{ "expired_keys", "1" },
        .{ "keyspace_hits", "1" },
        .{ "keyspace_misses", "2" },
        .{ "total_error_replies", "2" },
        .{ "errorstat_ERR", "count=1" },
        .{ "errorstat_WRONGTYPE", "count=1" },
    });
    _ = try stored_data.send(client, arena, "CONFIG RESETSTAT");
    const after: Info = try .ask(client, arena, "stats commandstats errorstats");
    try after.expectLines(&.{
        .{ "total_connections_received", "0" },
        .{ "total_commands_processed", "1" },
        .{ "expired_keys", "0" },
        .{ "keyspace_hits", "0" },
        .{ "keyspace_misses", "0" },
        .{ "total_error_replies", "0" },
    });
    // What has not run since is not there
    try testing.expect(std.mem.find(u8, after.text, "cmdstat_get") == null);
    try testing.expect(std.mem.find(u8, after.text, "cmdstat_config|resetstat:calls=1") != null);
    try testing.expect(std.mem.endsWith(u8, after.text, "# Errorstats\r\n"));
}

test "INFO counts each error once, also in a transaction or a script" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(io);
    const steps = [_]struct { []const []const u8, []const u8, []const u8 }{
        .{ &.{ "SET", "text", "value" }, "total_error_replies", "0" },
        .{ &.{"MULTI"}, "total_commands_processed", "3" },
        .{ &.{ "INCR", "text" }, "total_commands_processed", "4" },
        .{ &.{ "GET", "text" }, "total_commands_processed", "5" },
        .{ &.{"EXEC"}, "total_commands_processed", "9" },
        .{ &.{"PING"}, "errorstat_ERR", "count=1" },
        .{ &.{ "EVAL", "return redis.call('incr', 'text')", "0" }, "errorstat_ERR", "count=2" },
        .{ &.{ "EVAL", "return redis.pcall('incr', 'text')", "0" }, "errorstat_ERR", "count=3" },
        .{ &.{ "EVAL", "redis.pcall('incr', 'text')", "0" }, "errorstat_ERR", "count=4" },
        .{ &.{ "EVAL", "redis.pcall('multi')", "0" }, "errorstat_ERR", "count=5" },
        .{ &.{ "EVAL", "redis.pcall('nope')", "0" }, "errorstat_ERR", "count=6" },
        .{ &.{ "EVAL", "return {err = 'MINE a'}", "0" }, "errorstat_MINE", "count=1" },
        .{ &.{"PING"}, "total_error_replies", "7" },
    };
    const other = try running.connect();
    defer other.close(io);
    for (steps) |step| {
        _ = try stored_data.sendWords(client, arena, step[0]);
        const info: Info = try .ask(other, arena, "stats errorstats");
        errdefer std.debug.print("after {s}\n", .{step[0][0]});
        try info.expectLines(&.{.{ step[1], step[2] }});
    }
    const info: Info = try .ask(other, arena, "commandstats");
    const refused = "cmdstat_multi:calls=1,usec=";
    const place = std.mem.find(u8, info.text, refused) orelse return error.NoSuchLine;
    const line = info.text[place..][0..std.mem.findScalar(u8, info.text[place..], '\r').?];
    try testing.expect(std.mem.endsWith(u8, line, ",rejected_calls=1,failed_calls=0"));
}

test "INFO says of every command that changes something that it has" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(io);
    for ([_]struct { []const u8, u64 }{
        .{ "SET a 1", 1 },
        .{ "GET a", 0 },
        .{ "DEL none", 0 },
        .{ "SWAPDB 0 1", 1 },
        .{ "FLUSHDB", 1 },
        .{ "FLUSHALL", 1 },
        .{ "FUNCTION FLUSH", 1 },
    }) |case| {
        const name = "rdb_changes_since_last_save";
        const before = try (try Info.ask(client, arena, "persistence")).numberOf(name);
        _ = try stored_data.send(client, arena, case[0]);
        const after = try (try Info.ask(client, arena, "persistence")).numberOf(name);
        testing.expectEqual(case[1], after - before) catch |err| {
            std.debug.print("{s}\n", .{case[0]});
            return err;
        };
    }
}

/// Asks for `# Stats` in a way of which the length is known. Returns that of the reply too.
fn askStats(client: Io.net.Stream, arena: std.mem.Allocator) !struct { Info, u64 } {
    const info: Info = .{ .text = (try stored_data.sendWords(client, arena, &.{ "INFO", "stats" })).text };
    return .{ info, std.fmt.count("${d}\r\n{s}\r\n", .{ info.text.len, info.text }) };
}

const stats_request = "*2\r\n$4\r\nINFO\r\n$5\r\nstats\r\n";

test "INFO counts what goes over the connections of clients" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(io);
    const first, const first_len = try askStats(client, arena);
    try first.expectLines(&.{
        .{ "total_net_input_bytes", std.fmt.comptimePrint("{d}", .{stats_request.len}) },
        .{ "total_net_output_bytes", "0" },
        .{ "total_reads_processed", "1" },
        .{ "total_writes_processed", "0" },
    });
    // Mostly longer than what a socket takes at once
    const value = try arena.alloc(u8, 8 << 20);
    @memset(value, 'x');
    _ = try stored_data.sendWords(client, arena, &.{ "SET", "key", value });
    _ = try stored_data.sendWords(client, arena, &.{ "GET", "key" });
    const second, _ = try askStats(client, arena);
    const set_len = "*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$8388608\r\n\r\n".len + value.len;
    const get_len = "*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n".len;
    try testing.expectEqual(
        2 * stats_request.len + set_len + get_len,
        try second.numberOf("total_net_input_bytes"),
    );
    const got_len = "$8388608\r\n\r\n".len + value.len;
    try testing.expectEqual(
        first_len + "+OK\r\n".len + got_len,
        try second.numberOf("total_net_output_bytes"),
    );
    try testing.expect(try second.numberOf("total_reads_processed") >= 4);
    // One for each answer before this one. That to GET can take more, if the client reads slowly.
    try testing.expect(try second.numberOf("total_writes_processed") >= 3);
    try second.expectLines(&.{
        .{ "total_net_repl_input_bytes", "0" },
        .{ "total_net_repl_output_bytes", "0" },
    });

    _ = try stored_data.send(client, arena, "CONFIG RESETSTAT");
    const third, _ = try askStats(client, arena);
    try third.expectLines(&.{
        .{ "total_net_input_bytes", std.fmt.comptimePrint("{d}", .{stats_request.len}) },
        .{ "total_net_output_bytes", "5" },
        .{ "total_reads_processed", "1" },
        .{ "total_writes_processed", "1" },
        .{ "instantaneous_ops_per_sec", "0" },
    });
}

test "INFO counts what goes between a primary and its replica" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var primary: replicas.Node = undefined;
    try primary.start(null);
    defer primary.stop();
    const writer = try primary.connect();
    defer writer.close(io);
    const value = try arena.alloc(u8, 100_000);
    @memset(value, 'x');
    // This one is in the data that a replica gets first
    _ = try stored_data.sendWords(writer, arena, &.{ "SET", "first", value });
    var replica: replicas.Node = undefined;
    try replica.start(primary.port);
    defer replica.stop();
    const reader = try replica.connect();
    defer reader.close(io);
    const linked, _ = try askStats(reader, arena);
    const linked_len = try linked.numberOf("total_net_repl_input_bytes");
    try testing.expect(linked_len >= value.len);

    const before, _ = try askStats(writer, arena);
    try testing.expect(try before.numberOf("total_net_repl_output_bytes") >= value.len);
    _ = try stored_data.sendWords(writer, arena, &.{ "SET", "last", value });
    _ = try stored_data.sendWords(writer, arena, &.{ "WAIT", "1", "0" });
    const after, _ = try askStats(writer, arena);
    const name = "total_net_repl_output_bytes";
    try testing.expect(try after.numberOf(name) - try before.numberOf(name) >= value.len);
    try testing.expect(try after.numberOf("total_net_output_bytes") < value.len);
    const follower, _ = try askStats(reader, arena);
    const followed_len = try follower.numberOf("total_net_repl_input_bytes");
    try testing.expect(followed_len - linked_len >= value.len);
    try testing.expect(try follower.numberOf("total_net_input_bytes") < value.len);
}

test "INFO says how much there is to do now" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(io);
    const value: [2000]u8 = @splat('x');
    for (0..500) |_| {
        for (0..100) |_| _ = try stored_data.sendWords(client, arena, &.{ "ECHO", &value });
        const info, _ = try askStats(client, arena);
        const commands_count = try info.numberOf("instantaneous_ops_per_sec");
        const received = try std.fmt.parseFloat(f64, try info.valueOf("instantaneous_input_kbps"));
        const sent = try std.fmt.parseFloat(f64, try info.valueOf("instantaneous_output_kbps"));
        if (commands_count > 100 and received > 100 and sent > 100) break;
        _ = arena_state.reset(.retain_capacity);
    } else return error.NothingToDo;
}

test "INFO counts the clients that the server has refused" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(io);
    _ = try stored_data.send(client, arena, "CONFIG SET maxclients 1");
    for (0..2) |_| {
        const other = try running.connect();
        defer other.close(io);
        var buffer: [128]u8 = undefined;
        var reader = other.reader(io, &buffer);
        const refusal = try reader.interface.takeDelimiterInclusive('\n');
        try testing.expectEqualStrings("-ERR max number of clients reached\r\n", refusal);
    }
    const info, _ = try askStats(client, arena);
    try info.expectLines(&.{
        .{ "rejected_connections", "2" },
        .{ "total_connections_received", "3" },
    });
}

test "INFO of a replica says how far it is" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var primary: replicas.Node = undefined;
    try primary.start(null);
    var primary_runs = true;
    defer if (primary_runs) primary.stop();
    var replica: replicas.Node = undefined;
    try replica.start(primary.port);
    defer replica.stop();
    try primary.run(&.{.{ "SET key value", "+OK\r\n" }});
    try replica.wait_for(&.{"GET key"}, "$5\r\nvalue\r\n");
    const client = try replica.connect();
    defer client.close(io);
    const linked: Info = try .ask(client, arena, "replication");
    const offset = try linked.valueOf("master_repl_offset");
    var port_buffer: [8]u8 = undefined;
    try linked.expectLines(&.{
        .{ "role", "slave" },
        .{ "master_host", "127.0.0.1" },
        .{ "master_port", try std.fmt.bufPrint(&port_buffer, "{d}", .{primary.port}) },
        .{ "master_link_status", "up" },
        .{ "master_last_io_seconds_ago", "0" },
        .{ "master_sync_in_progress", "0" },
        .{ "slave_read_repl_offset", offset },
        .{ "slave_repl_offset", offset },
        .{ "slave_priority", "100" },
        .{ "slave_read_only", "1" },
        .{ "replica_announced", "1" },
        .{ "connected_slaves", "0" },
    });
    try testing.expect(std.mem.find(u8, linked.text, "master_link_down_since_seconds") == null);
    primary.stop();
    primary_runs = false;
    try replica.wait_for_link(false);
    const alone: Info = try .ask(client, arena, "replication");
    try alone.expectLines(&.{
        .{ "master_link_status", "down" },
        .{ "master_last_io_seconds_ago", "-1" },
        .{ "master_link_down_since_seconds", "0" },
    });
}
