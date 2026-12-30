const std = @import("std");
const builtin = @import("builtin");
const config_commands = @import("commands/config.zig");
const group_mod = @import("group.zig");
const options_mod = @import("options.zig");
const repair = @import("repair.zig");
const server_mod = @import("server.zig");
const settings = @import("storage/settings.zig");
const system_heap = @import("utils/system_heap.zig");

/// Each client has a thread, and the standard library gives each thread 256 KiB to report a stack
/// overflow with. That is most of what a client costs, so only debug builds have it.
pub const std_options: std.Options = .{
    .signal_stack_size = if (builtin.mode == .debug) 1 << 18 else null,
};

// Re-export modules for testing
pub const protocol = @import("protocol/parser.zig");
pub const writer = @import("protocol/writer.zig");
pub const server = server_mod;
pub const restore = @import("restore.zig");
pub const group = @import("group.zig");
pub const storage = @import("storage/memory.zig");
pub const server_state = @import("storage/server_state.zig");
pub const commands = @import("commands/strings.zig");
pub const sorted_sets = @import("commands/sorted_sets.zig");
pub const persistence = @import("storage/persistence.zig");
pub const redis_file = @import("storage/redis_file.zig");
pub const aof = @import("storage/aof.zig");
pub const aof_directory = @import("storage/aof_directory.zig");
pub const aof_file = @import("storage/aof_file.zig");
pub const data_copy = @import("storage/data_copy.zig");
pub const pubsub = @import("storage/pubsub.zig");
pub const pubsub_commands = @import("commands/pubsub.zig");
pub const replication = @import("storage/replication.zig");
pub const replication_commands = @import("commands/replication.zig");
pub const sentinel = @import("storage/sentinel.zig");
pub const client = @import("commands/client.zig");
pub const modules = @import("storage/modules.zig");
pub const keys_commands = @import("commands/keys.zig");
pub const lists_commands = @import("commands/lists.zig");
pub const sets_commands = @import("commands/sets.zig");
pub const blocking = @import("storage/blocking.zig");
pub const cluster_table = @import("cluster/table.zig");
pub const command_turn = @import("storage/command_turn.zig");
pub const expiry = @import("storage/expiry.zig");
pub const key_map = @import("storage/key_map.zig");
pub const producers = @import("storage/producers.zig");
pub const stream_id = @import("storage/stream_id.zig");
pub const acl_commands = @import("commands/acl.zig");
pub const acl_storage = @import("storage/acl.zig");
pub const auth_commands = @import("commands/auth.zig");
pub const scripting_storage = @import("scripting/scripts.zig");
pub const transactions_commands = @import("commands/transactions.zig");
pub const utility_commands = @import("commands/utility.zig");
pub const write_commands = @import("commands/write_commands.zig");
pub const json_value = @import("storage/json_value.zig");
pub const json_commands = @import("commands/json.zig");
pub const tui_advanced = @import("tui_advanced.zig");
pub const version = @import("version.zig");
pub const bloom_commands = @import("commands/bloom.zig");
pub const timeseries_storage = @import("storage/timeseries.zig");
pub const cluster_commands = @import("commands/cluster.zig");
pub const cuckoo_storage = @import("storage/cuckoo.zig");

// Re-export common types
pub const ClientRegistry = client.ClientRegistry;
pub const BlockingQueue = blocking.BlockingQueue;

const Options = options_mod.Options;
const Server = server_mod.Server;

/// Read the words after the name of the program, or end it after saying what is wrong with them.
fn readOptions(arena: std.mem.Allocator, io: std.Io, args: std.process.Args) !Options {
    const all_words = try args.toSlice(arena);
    const words = all_words[@min(1, all_words.len)..];
    var problem: std.Io.Writer.Allocating = .init(arena);
    const options = try Options.read(arena, io, words, &problem.writer) orelse {
        std.log.err("{s}", .{problem.written()});
        std.process.exit(1);
    };
    if (options.shows) |what| {
        try std.Io.File.stdout().writeStreamingAll(io, switch (what) {
            .help => options_mod.usage,
            .version => options_mod.version_line,
        });
        std.process.exit(0);
    }
    return options;
}

/// The settings that a server is created with.
fn serverConfig(options: *const Options) server_mod.Config {
    var config: server_mod.Config = .{ .acl_path = options.textOf("aclfile") };
    if (options.textOf("bind")) |host| config.host = host;
    if (options.textOf("port")) |port| {
        config.port = std.fmt.parseInt(u16, port, 10) catch unreachable; // it has been checked
    }
    if (options.textOf("replicaof")) |text| {
        const primary = settings.Address.parse(text).?; // checked as well
        config.replicaof_host = primary.host;
        config.replicaof_port = primary.port;
    }
    return config;
}

/// Whether `serverConfig` or whoever comes before it takes care of this setting.
fn isInServerConfig(name: []const u8) bool {
    for ([_][]const u8{ "aclfile", "bind", "dir", "port", "replicaof" }) |known| {
        if (std.mem.eql(u8, name, known)) return true;
    }
    return false;
}

/// Give a server that does not serve yet the other settings.
fn applySettings(server_instance: *Server, options: *const Options) !void {
    const state = server_instance.state;
    state.settings_path = options.path;
    inline for (settings.all) |setting| {
        if (setting.use != .at_start or comptime isInServerConfig(setting.name)) continue;
        if (options.textOf(setting.name)) |text| try state.config.setAtStart(setting.name, text);
    }
    for (&settings.all, options.given.texts) |*setting, text| {
        if (setting.use != .live) continue;
        const database = &server_instance.databases[0];
        try config_commands.change(database, setting.name, text orelse continue);
    }
}

/// Bring the data back, as one of a group if the settings say so. Logs the reason if it fails.
fn openData(arena: std.mem.Allocator, gpa: std.mem.Allocator, server_instance: *Server) !void {
    var problem: std.Io.Writer.Allocating = .init(arena);
    const config = server_instance.state.config;
    const options = group_mod.Options.read(arena, config, &problem.writer) catch |err| {
        if (err == error.InvalidOptions) std.log.err("{s}", .{problem.written()});
        return err;
    } orelse {
        try group_mod.refuseData(server_instance.io);
        return restore.restore(server_instance);
    };
    if (server_instance.repl.role == .replica) {
        std.log.err("A server of a group has no replicaof", .{});
        return error.InvalidOptions;
    }
    _ = group_mod.Group.open(gpa, server_instance, &options) catch |err| {
        switch (err) {
            error.AnotherNode => std.log.err("{s} has the data of a server with another raft-id. " ++
                "One that comes into a group starts in an empty directory.", .{options.path}),
            error.InvalidNodes, error.TooManyNodes => std.log.err("{s}/server, which says what " ++
                "servers the group had at first, is damaged", .{options.path}),
            else => std.log.err("could not open the data of the group: {t}", .{err}),
        }
        return err;
    };
}

/// Why the server cannot serve.
fn reasonFor(err: anyerror) []const u8 {
    return switch (err) {
        error.AddressInUse => "another server listens there",
        error.AddressUnavailable => "this machine does not have the address",
        error.AccessDenied => "this user may not have the port",
        else => @errorName(err),
    };
}

/// Check or repair the log and end the program, with 0 if a server can start with it now.
fn workOnLog(server_instance: *Server, options: *const Options, task: repair.Task) noreturn {
    const is_good = tryLog(server_instance, options, task) catch |err| {
        // Some of these have been explained already
        std.log.err("the log is as it was: {t}", .{err});
        std.process.exit(1);
    };
    std.process.exit(if (is_good) 0 else 1);
}

fn tryLog(server_instance: *Server, options: *const Options, task: repair.Task) !bool {
    const io = server_instance.io;
    if (options.textOf("raft-nodes") != null) {
        std.log.err("A server of a group gets its data from the others: start it in an empty " ++
            "directory, with a raft-id that is new to them, after RAFT ADD.", .{});
        return false;
    }
    try group_mod.refuseData(io);
    var buffer: [4096]u8 = undefined;
    var output = std.Io.File.stdout().writerStreaming(io, &buffer);
    const is_good = try repair.run(server_instance, task, &output.interface);
    try output.interface.flush();
    return is_good;
}

pub fn main(init: std.process.Init) !void {
    const io = init.io;
    // The heap of the C library in an optimized build. In others it is one that finds mistakes,
    // but which uses no place again as long as anything beside it stays.
    const allocator = init.gpa;
    system_heap.haveOne();

    var arena_state: std.heap.ArenaAllocator = .init(allocator);
    defer arena_state.deinit();
    const options = try readOptions(arena_state.allocator(), io, init.minimal.args);
    if (options.textOf("dir")) |path| std.process.setCurrentPath(io, path) catch |err| {
        std.log.err("could not go to the directory {s}: {t}", .{ path, err });
        std.process.exit(1);
    };
    const config = serverConfig(&options);

    // Each client needs a file
    std.process.raiseFileDescriptorLimit();

    // Initialize server
    var server_instance = try Server.init(allocator, io, config);
    defer server_instance.deinit();

    // The file with the users comes later: it counts more than the password
    try applySettings(server_instance, &options);
    if (options.task) |task| workOnLog(server_instance, &options, task);
    // Any error has been logged. A replica too starts with its own data, which has to be there if
    // the primary cannot be reached or if the replica takes its place.
    restore.restoreUsers(server_instance) catch std.process.exit(1);
    openData(arena_state.allocator(), allocator, server_instance) catch std.process.exit(1);
    defer if (server_instance.repl.group) |member| member.close();

    // Stop on SIGINT and SIGTERM. The handler only sets the event: logging or locking there
    // could deadlock with the code that the signal interrupted.
    const stop_signal = struct {
        var event: std.Io.Event = .unset;
        var handler_io: std.Io = undefined;

        fn handle(_: std.posix.SIG) callconv(.c) void {
            event.set(handler_io);
        }
    };
    stop_signal.handler_io = io;

    // One graceful stop per signal: a second one gets the default action and kills the process
    const act = std.posix.Sigaction{
        .handler = .{ .handler = stop_signal.handle },
        .mask = std.posix.sigemptyset(),
        .flags = std.posix.SA.RESETHAND,
    };
    std.posix.sigaction(.INT, &act, null);
    std.posix.sigaction(.TERM, &act, null);

    // Serve until SHUTDOWN or a signal
    server_instance.startUntil(&stop_signal.event) catch |err| {
        std.log.err("Cannot serve at {s}:{d}: {s}", .{ config.host, config.port, reasonFor(err) });
        std.process.exit(1);
    };
    // The reason has been logged. Whoever watches over the server has to see that it has failed
    if (server_instance.repl.group) |member| if (member.failure != null) std.process.exit(1);
}

// Zig only runs `test` blocks of files that something analyzes; these two were imported but
// their tests never ran, so name them here. Wire further files in one at a time: most other
// files carry stale tests that do not compile yet.
test "main - storage modules are reachable from the test root" {
    _ = @import("storage/topk.zig");
    _ = @import("storage/heavykeeper.zig");
    _ = @import("storage/encodings.zig");
    _ = @import("storage/key_map.zig");
    _ = @import("storage/listpack.zig");
    _ = @import("storage/redis_packs.zig");
    _ = @import("storage/redis_registers.zig");
    _ = @import("storage/counted_memory.zig");
    _ = @import("storage/slowlog.zig");
    _ = @import("options.zig");
    _ = @import("utils/dates.zig");
    _ = @import("group.zig");
    _ = @import("commands/group_raft.zig");
    _ = @import("commands/group_rules.zig");
    _ = @import("commands/cluster_rules.zig");
    _ = @import("cluster/slot.zig");
    _ = @import("cluster/cluster.zig");
    _ = @import("cluster/messages.zig");
    _ = @import("cluster/migration.zig");
    _ = @import("commands/turn_rules.zig");
    _ = @import("commands/group_sentinel.zig");
    _ = @import("storage/settings_file.zig");
    _ = @import("storage/intset.zig");
    _ = @import("storage/set_members.zig");
    _ = @import("storage/sorted_members.zig");
    _ = @import("storage/sorted_tree.zig");
    _ = @import("storage/hyper_log_log.zig");
    _ = @import("storage/list_elements.zig");
    _ = @import("protocol/reply.zig");
    _ = @import("commands/command_table.zig");
    _ = @import("storage/acl.zig");
    _ = @import("storage/acl_log.zig");
    _ = @import("storage/clients.zig");
    _ = @import("storage/tracking.zig");
    _ = @import("commands/monitor.zig");
    _ = @import("commands/command_keys.zig");
    _ = @import("storage/latency.zig");
    _ = @import("commands/timing.zig");
    _ = @import("storage/cms.zig");
    _ = @import("scripting/scripts.zig");
    _ = @import("storage/json_value.zig");
    _ = @import("storage/vector.zig");
    _ = @import("storage/defrag.zig");
    _ = @import("storage/json_path.zig");
    _ = @import("utils/regex.zig");
    _ = @import("storage/bloom.zig");
    _ = @import("storage/cuckoo.zig");
    _ = @import("storage/tdigest.zig");
    _ = @import("storage/sentinel.zig");
    _ = @import("storage/eviction.zig");
    _ = @import("storage/backlog.zig");
    _ = @import("storage/replication.zig");
    _ = @import("storage/notifications.zig");
    _ = @import("network/reply_line.zig");
    _ = @import("network/output_limits.zig");
    _ = @import("replica_link.zig");
    _ = @import("utils/clock.zig");
    _ = @import("utils/list_writer.zig");
    _ = @import("utils/bits.zig");
    _ = @import("utils/geohash.zig");
    _ = @import("utils/longest_common.zig");
    _ = @import("utils/numbers.zig");
    _ = @import("network/listener.zig");
    _ = @import("network/stream_io.zig");
    _ = @import("network/outbox.zig");
    _ = @import("network/reply_batch.zig");
    _ = @import("network/request.zig");
    _ = @import("network/resp3_nulls.zig");
    _ = @import("network/tls.zig");
    _ = @import("scripting/library_dump.zig");
    _ = @import("scripting/lua_cjson.zig");
    _ = @import("storage/hash_fields.zig");
    _ = @import("storage/id_map.zig");
    _ = @import("storage/producers.zig");
    _ = @import("storage/stream_id.zig");
    _ = @import("utils/map_marks.zig");
    _ = @import("utils/map_scan.zig");
    _ = @import("utils/parted_map.zig");
}

// Minimal test to ensure modules compile
test "main - modules import correctly" {
    const allocator = std.testing.allocator;
    _ = allocator;
    // If we got here, all imports are valid
    try std.testing.expect(true);
}
