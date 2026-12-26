const std = @import("std");
const builtin = @import("builtin");
const sailor = @import("sailor");
const server_mod = @import("server.zig");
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
pub const storage = @import("storage/memory.zig");
pub const server_state = @import("storage/server_state.zig");
pub const commands = @import("commands/strings.zig");
pub const sorted_sets = @import("commands/sorted_sets.zig");
pub const persistence = @import("storage/persistence.zig");
pub const aof = @import("storage/aof.zig");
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
pub const bloom_commands = @import("commands/bloom.zig");
pub const timeseries_storage = @import("storage/timeseries.zig");
pub const cluster_commands = @import("commands/cluster.zig");
pub const cuckoo_storage = @import("storage/cuckoo.zig");

// Re-export common types
pub const ClientRegistry = client.ClientRegistry;
pub const BlockingQueue = blocking.BlockingQueue;

const Server = server_mod.Server;
const Config = server_mod.Config;

/// Usage text buffer size; the rendered text is well under 1 KiB for any sane program name.
const usage_size_max = 1024;

/// Render usage information into `buf`. Returns `error.NoSpaceLeft` when `buf` is too small.
fn usageText(buf: []u8, program_name: []const u8) std.fmt.BufPrintError![]const u8 {
    return std.fmt.bufPrint(buf,
        \\Usage: {[name]s} [OPTIONS]
        \\
        \\Options:
        \\  --host HOST                Bind address (default: 127.0.0.1)
        \\  -p, --port PORT            Listen port (default: 6379)
        \\  --replicaof HOST:PORT      Replicate from primary at HOST:PORT
        \\  --aclfile PATH             File with the users, see ACL SAVE
        \\  -h, --help                 Show this help message
        \\
        \\Examples:
        \\  {[name]s} --host 0.0.0.0 --port 6380
        \\  {[name]s} --port 6380 --replicaof 127.0.0.1:6379
        \\
    , .{ .name = program_name });
}

/// Print usage information to stderr. Help output is the program's own product, not a
/// diagnostic, so it bypasses `std.log` (which would prefix every line with a level).
fn printUsage(io: std.Io, program_name: []const u8) void {
    var buf: [usage_size_max]u8 = undefined;
    const text = usageText(&buf, program_name) catch |err| switch (err) {
        error.NoSpaceLeft => {
            std.log.err("usage text exceeds {d} bytes", .{usage_size_max});
            return;
        },
    };
    std.Io.File.stderr().writeStreamingAll(io, text) catch |err| {
        std.log.err("could not write usage text: {s}", .{@errorName(err)});
    };
}

/// Parsed command-line arguments, including owned strings that must be freed.
const ParsedArgs = struct {
    config: Config,
    /// Owned copy of --host value (or null if default was used)
    host_owned: ?[]u8,
    /// Owned copy of --replicaof host (or null if not provided)
    replicaof_host_owned: ?[]u8,
    /// Owned copy of --aclfile (or null if not provided)
    acl_path_owned: ?[]u8,

    fn deinit(self: *ParsedArgs, allocator: std.mem.Allocator) void {
        if (self.host_owned) |h| allocator.free(h);
        if (self.replicaof_host_owned) |h| allocator.free(h);
        if (self.acl_path_owned) |path| allocator.free(path);
    }
};

/// Parse command-line arguments into a Config.
fn parseArgs(
    allocator: std.mem.Allocator,
    io: std.Io,
    process_args: std.process.Args,
) !ParsedArgs {
    // Define flags using sailor
    const flags = [_]sailor.arg.FlagDef{
        .{ .name = "help", .short = 'h', .type = .bool, .help = "Show this help message" },
        .{ .name = "host", .type = .string, .default = "127.0.0.1", .help = "Bind address (default: 127.0.0.1)" },
        .{ .name = "port", .short = 'p', .type = .int, .default = "6379", .help = "Listen port (default: 6379)" },
        .{ .name = "replicaof", .type = .string, .help = "Replicate from primary at HOST:PORT (format: HOST:PORT)" },
        .{ .name = "aclfile", .type = .string, .help = "File with the users, see ACL SAVE" },
    };

    // Initialize parser
    var parser = sailor.arg.Parser(&flags).init(allocator);
    defer parser.deinit();

    // Get args (skip program name)
    var args = try process_args.iterateAllocator(allocator);
    defer args.deinit();
    _ = args.next(); // Skip program name

    // Collect args into slice
    var arg_list = std.ArrayList([]const u8).empty;
    defer arg_list.deinit(allocator);
    while (args.next()) |arg| {
        try arg_list.append(allocator, arg);
    }

    // Parse with sailor
    parser.parse(arg_list.items) catch |err| {
        if (err == error.UnknownFlag) {
            std.log.err("unknown option", .{});
            std.log.info("use --help for usage information", .{});
            return error.InvalidArgument;
        }
        std.log.err("invalid options: {t}", .{err});
        return error.InvalidArgument;
    };

    // Check for --help
    if (parser.getBool("help", false)) {
        printUsage(io, "zoltraak");
        std.process.exit(0);
    }

    var parsed = ParsedArgs{
        .config = Config{},
        .host_owned = null,
        .replicaof_host_owned = null,
        .acl_path_owned = null,
    };

    // Get host
    const host = parser.getString("host", "127.0.0.1");
    parsed.host_owned = try allocator.dupe(u8, host);
    parsed.config.host = parsed.host_owned.?;

    // Get port
    parsed.config.port = std.math.cast(u16, parser.getInt("port", 6379)) orelse {
        std.log.err("--port must be between 0 and 65535", .{});
        return error.InvalidArgument;
    };

    if (parser.get("aclfile")) |path| {
        const text = try path.asString();
        parsed.acl_path_owned = try allocator.dupe(u8, text);
        if (text.len > 0) parsed.config.acl_path = parsed.acl_path_owned;
    }

    // Handle --replicaof if provided
    if (parser.get("replicaof")) |replica_val| {
        const replica_str = try replica_val.asString();

        // Parse HOST:PORT format
        if (std.mem.find(u8, replica_str, ":")) |colon_pos| {
            const host_part = replica_str[0..colon_pos];
            const port_part = replica_str[colon_pos + 1 ..];

            const port = std.fmt.parseInt(u16, port_part, 10) catch {
                std.log.err("invalid port in --replicaof '{s}'", .{replica_str});
                return error.InvalidArgument;
            };

            parsed.replicaof_host_owned = try allocator.dupe(u8, host_part);
            parsed.config.replicaof_host = parsed.replicaof_host_owned.?;
            parsed.config.replicaof_port = port;
        } else {
            std.log.err("--replicaof requires HOST:PORT format (e.g., 127.0.0.1:6379)", .{});
            return error.InvalidArgument;
        }
    }

    return parsed;
}

pub fn main(init: std.process.Init) !void {
    const io = init.io;
    // The heap of the C library in an optimized build. In others it is one that finds mistakes,
    // but which uses no place again as long as anything beside it stays.
    const allocator = init.gpa;
    system_heap.haveOne();

    // Parse command-line arguments
    var parsed = parseArgs(allocator, io, init.minimal.args) catch |err| {
        if (err == error.InvalidArgument) {
            std.process.exit(1);
        }
        return err;
    };
    defer parsed.deinit(allocator);

    const config = parsed.config;

    // Each client needs a file
    std.process.raiseFileDescriptorLimit();

    // Initialize server
    var server_instance = try Server.init(allocator, io, config);
    defer server_instance.deinit();

    // Any error has been logged. A replica too starts with its own data, which has to be there if
    // the primary cannot be reached or if the replica takes its place.
    restore.restoreUsers(server_instance) catch std.process.exit(1);
    restore.restore(server_instance) catch std.process.exit(1);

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
        const why = switch (err) {
            error.AddressInUse => "another server listens there",
            error.AddressUnavailable => "this machine does not have the address",
            error.AccessDenied => "this user may not have the port",
            else => @errorName(err),
        };
        std.log.err("Cannot serve at {s}:{d}: {s}", .{ config.host, config.port, why });
        std.process.exit(1);
    };
}

test "usageText - names every option and substitutes the program name" {
    var buf: [1024]u8 = undefined;
    const text = try usageText(&buf, "zoltraak-test");
    try std.testing.expect(std.mem.startsWith(u8, text, "Usage: zoltraak-test [OPTIONS]\n"));
    for ([_][]const u8{ "--host HOST", "-p, --port PORT", "--replicaof HOST:PORT", "--aclfile PATH", "-h, --help" }) |opt| {
        try std.testing.expect(std.mem.find(u8, text, opt) != null);
    }
    try std.testing.expect(std.mem.find(u8, text, "{s}") == null);
    try std.testing.expect(std.mem.endsWith(u8, text, "--replicaof 127.0.0.1:6379\n"));
}

test "usageText - buffer too small returns NoSpaceLeft" {
    var buf: [16]u8 = undefined;
    try std.testing.expectError(error.NoSpaceLeft, usageText(&buf, "zoltraak"));
}

// Zig only runs `test` blocks of files that something analyzes; these two were imported but
// their tests never ran, so name them here. Wire further files in one at a time: most other
// files carry stale tests that do not compile yet.
test "main - storage modules are reachable from the test root" {
    _ = @import("storage/topk.zig");
    _ = @import("storage/heavykeeper.zig");
    _ = @import("storage/encodings.zig");
    _ = @import("storage/listpack.zig");
    _ = @import("storage/counted_memory.zig");
    _ = @import("storage/slowlog.zig");
    _ = @import("storage/intset.zig");
    _ = @import("storage/set_members.zig");
    _ = @import("storage/sorted_members.zig");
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
    _ = @import("storage/jsonpath.zig");
    _ = @import("storage/bloom.zig");
    _ = @import("storage/cuckoo.zig");
    _ = @import("storage/tdigest.zig");
    _ = @import("storage/sentinel.zig");
    _ = @import("storage/eviction.zig");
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
    _ = @import("network/request.zig");
    _ = @import("network/resp3_nulls.zig");
    _ = @import("network/tls.zig");
    _ = @import("scripting/library_dump.zig");
    _ = @import("scripting/lua_cjson.zig");
    _ = @import("storage/hash_fields.zig");
    _ = @import("storage/id_map.zig");
    _ = @import("storage/producers.zig");
    _ = @import("storage/stream_id.zig");
    _ = @import("utils/map_scan.zig");
}

// Minimal test to ensure modules compile
test "main - modules import correctly" {
    const allocator = std.testing.allocator;
    _ = allocator;
    // If we got here, all imports are valid
    try std.testing.expect(true);
}
