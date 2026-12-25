const std = @import("std");
const assert = std.debug.assert;
const sailor = @import("sailor");
const protocol = @import("protocol/parser.zig");
const commands = @import("commands/strings.zig");
const storage_mod = @import("storage/memory.zig");
const aof_mod = @import("storage/aof.zig");
const pubsub_mod = @import("storage/pubsub.zig");
const repl_mod = @import("storage/replication.zig");
const client_mod = @import("commands/client.zig");
const scripting_mod = @import("storage/scripting.zig");
const cluster_mod = @import("storage/cluster.zig");
const command_mod = @import("commands/command.zig");
const command_registry = @import("commands/command_registry.zig");
const resp3_nulls = @import("network/resp3_nulls.zig");
const stream_io = @import("network/stream_io.zig");
const clock = @import("utils/clock.zig");

const RequestReader = @import("network/request.zig").RequestReader;
const Storage = storage_mod.Storage;
const Aof = aof_mod.Aof;
const PubSub = pubsub_mod.PubSub;
const ReplicationState = repl_mod.ReplicationState;
const ClientRegistry = client_mod.ClientRegistry;
const ScriptStore = scripting_mod.ScriptStore;
const ClusterState = cluster_mod.ClusterState;

/// Longest command name that `getCategoriesForCommand` accepts. No command is as long as that.
const command_name_len_max = 64;

/// Server configuration
pub const Config = struct {
    host: []const u8 = "127.0.0.1",
    port: u16 = 6379,
    max_connections: u32 = 10000,
    /// If non-null, this server starts as a replica of the given primary.
    replicaof_host: ?[]const u8 = null,
    replicaof_port: u16 = 0,
};

/// Server statistics tracking
pub const ServerStats = struct {
    /// Total number of commands processed since server start
    total_commands_processed: std.atomic.Value(u64),
    /// Total number of connections received since server start
    total_connections_received: std.atomic.Value(u64),
    /// Server start time (Unix timestamp in seconds)
    start_time_seconds: i64,
    io: std.Io,

    pub fn init(io: std.Io) ServerStats {
        const stats = ServerStats{
            .total_commands_processed = std.atomic.Value(u64).init(0),
            .total_connections_received = std.atomic.Value(u64).init(0),
            .start_time_seconds = clock.unix_s(io),
            .io = io,
        };
        assert(stats.getCommandsProcessed() == 0);
        assert(stats.getConnectionsReceived() == 0);
        return stats;
    }

    pub fn recordCommand(self: *ServerStats) void {
        const before = self.total_commands_processed.load(.acquire);
        _ = self.total_commands_processed.fetchAdd(1, .release);
        assert(self.getCommandsProcessed() == before + 1);
    }

    pub fn recordConnection(self: *ServerStats) void {
        const before = self.total_connections_received.load(.acquire);
        _ = self.total_connections_received.fetchAdd(1, .release);
        assert(self.getConnectionsReceived() == before + 1);
    }

    pub fn getCommandsProcessed(self: *const ServerStats) u64 {
        return self.total_commands_processed.load(.acquire);
    }

    pub fn getConnectionsReceived(self: *const ServerStats) u64 {
        return self.total_connections_received.load(.acquire);
    }

    pub fn getUptimeSeconds(self: *const ServerStats) i64 {
        const uptime = clock.unix_s(self.io) - self.start_time_seconds;
        assert(uptime >= 0);
        return uptime;
    }
};

test "ServerStats starts at zero and getters mirror recorders" {
    var stats = ServerStats.init(std.testing.io);
    try std.testing.expectEqual(@as(u64, 0), stats.getCommandsProcessed());
    try std.testing.expectEqual(@as(u64, 0), stats.getConnectionsReceived());
    try std.testing.expect(stats.getUptimeSeconds() >= 0);

    stats.recordCommand();
    stats.recordCommand();
    try std.testing.expectEqual(@as(u64, 2), stats.getCommandsProcessed());
    try std.testing.expectEqual(@as(u64, 0), stats.getConnectionsReceived());

    stats.recordConnection();
    try std.testing.expectEqual(@as(u64, 1), stats.getConnectionsReceived());
    try std.testing.expectEqual(@as(u64, 2), stats.getCommandsProcessed());
}

/// Shutdown request state
pub const ShutdownRequest = struct {
    save: bool, // true = save RDB before shutdown, false = don't save
    now: bool, // true = immediate shutdown, false = wait for clients
    force: bool, // true = skip save errors, false = abort on save errors
};

/// Shutdown state for the server
pub const ShutdownState = struct {
    requested: std.atomic.Value(bool),
    request: ?ShutdownRequest,
    mutex: std.Io.Mutex,
    io: std.Io,

    pub fn init(io: std.Io) ShutdownState {
        const state = ShutdownState{
            .requested = std.atomic.Value(bool).init(false),
            .request = null,
            .mutex = .init,
            .io = io,
        };
        assert(!state.requested.load(.acquire));
        assert(state.request == null);
        return state;
    }

    pub fn requestShutdown(self: *ShutdownState, req: ShutdownRequest) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.request = req;
        self.requested.store(true, .release);
        assert(self.requested.load(.acquire));
        assert(self.request != null);
    }

    pub fn isRequested(self: *ShutdownState) bool {
        return self.requested.load(.acquire);
    }

    pub fn getRequest(self: *ShutdownState) ?ShutdownRequest {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        // Positive space: a requested shutdown always carries a request.
        if (self.requested.load(.acquire)) assert(self.request != null);
        return self.request;
    }
};

test "ShutdownState starts idle and records a requested shutdown" {
    var state = ShutdownState.init(std.testing.io);
    try std.testing.expect(!state.isRequested());
    try std.testing.expectEqual(@as(?ShutdownRequest, null), state.getRequest());

    state.requestShutdown(.{ .save = true, .now = false, .force = true });
    try std.testing.expect(state.isRequested());
    const req = state.getRequest() orelse return error.TestExpectedRequest;
    try std.testing.expect(req.save);
    try std.testing.expect(!req.now);
    try std.testing.expect(req.force);
}

/// Background task for cluster gossip protocol
/// Periodically sends PING messages to random nodes and updates health status
pub const GossipTask = struct {
    allocator: std.mem.Allocator,
    io: std.Io,
    /// Pointer to the primary database's cluster state
    cluster: *ClusterState,
    /// Thread handle for the background task
    thread: ?std.Thread,
    /// Flag to signal shutdown
    running: std.atomic.Value(bool),
    /// Interval between gossip cycles (milliseconds)
    interval_ms: u64,

    /// Initialize a new gossip task
    pub fn init(
        allocator: std.mem.Allocator,
        io: std.Io,
        cluster: *ClusterState,
        interval_ms: u64,
    ) GossipTask {
        assert(interval_ms > 0);
        const task = GossipTask{
            .allocator = allocator,
            .io = io,
            .cluster = cluster,
            .thread = null,
            .running = std.atomic.Value(bool).init(false),
            .interval_ms = interval_ms,
        };
        assert(!task.running.load(.acquire));
        assert(task.thread == null);
        return task;
    }

    /// Start the background gossip task
    /// Uses acquire/release ordering to ensure proper synchronization:
    /// - .acquire on load: ensures we see any prior stores before proceeding
    /// - .release on store: ensures running=true is visible to gossipLoop before thread starts
    pub fn start(self: *GossipTask) !void {
        if (self.running.load(.acquire)) {
            return error.AlreadyRunning;
        }
        assert(self.thread == null);

        // Release: ensure running=true is visible to spawned thread
        self.running.store(true, .release);
        self.thread = try std.Thread.spawn(.{}, gossipLoop, .{self});
        assert(self.thread != null);
        assert(self.running.load(.acquire));
    }

    /// Stop the background gossip task
    /// Uses acquire/release ordering for graceful shutdown:
    /// - .acquire on load: check if already stopped
    /// - .release on store: ensure running=false is visible to gossipLoop
    pub fn stop(self: *GossipTask) void {
        if (!self.running.load(.acquire)) {
            return;
        }

        // Release: ensure running=false is visible to gossipLoop thread
        self.running.store(false, .release);

        if (self.thread) |thread| {
            thread.join();
            self.thread = null;
        }
        assert(self.thread == null);
        assert(!self.running.load(.acquire));
    }

    /// Main loop for the gossip task.
    /// Runs until the running flag is cleared by stop().
    /// Performs a gossip cycle every interval_ms milliseconds.
    /// Errors during gossip cycles are logged but do not terminate the loop.
    fn gossipLoop(self: *GossipTask) void {
        while (self.running.load(.acquire)) {
            self.performGossipCycle() catch |err| {
                // Log error but continue running
                std.log.err("Cluster gossip cycle failed: {}", .{err});
            };

            // Sleep for the specified interval
            const interval: std.Io.Duration = .fromMilliseconds(@intCast(self.interval_ms));
            self.io.sleep(interval, .awake) catch |err| switch (err) {
                error.Canceled => return,
            };
        }
    }

    /// Perform one gossip cycle: select random node, send PING, update health
    fn performGossipCycle(self: *GossipTask) !void {
        // Skip if cluster has no other nodes
        if (self.cluster.nodes.count() <= 1) {
            return;
        }

        // Select random nodes for gossip
        const gossip_nodes = try self.cluster.selectRandomNodesForGossip(self.allocator, 1);
        defer self.allocator.free(gossip_nodes);

        if (gossip_nodes.len == 0) {
            return;
        }

        // Send PING to the first selected node
        self.cluster.sendPingToNode(gossip_nodes[0].node_id);

        // Update health status for all nodes
        self.cluster.updateNodeHealth();

        // Promote pfail nodes to fail if majority agrees
        self.cluster.promoteFailures();

        // Check if we should start election (we're a replica of a failed master)
        if (self.cluster.shouldStartElection()) {
            // Start election process
            const won = self.cluster.startElection(self.allocator) catch |err| {
                std.log.err("Failed to start election: {}", .{err});
                return;
            };

            if (won) {
                // We won the election, promote to master
                self.cluster.promoteToMaster(self.allocator) catch |err| {
                    std.log.err("Failed to promote to master: {}", .{err});
                };
            }
        }
    }
};

/// TCP server for handling Redis-compatible connections
pub const Server = struct {
    allocator: std.mem.Allocator,
    io: std.Io,
    config: Config,
    databases: []Storage,
    num_databases: u16,
    aof: ?*Aof,
    pubsub: PubSub,
    /// Replication state (always initialised; role depends on config)
    repl: ReplicationState,
    /// Client registry for tracking active connections
    client_registry: ClientRegistry,
    /// Script storage for Lua scripts
    script_store: ScriptStore,
    /// Monotonically increasing connection ID used as subscriber_id.
    next_subscriber_id: u64,
    running: std.atomic.Value(bool),
    /// Shutdown state tracking
    shutdown_state: ShutdownState,
    /// Background gossip task for cluster protocol
    gossip_task: ?GossipTask,
    /// Server statistics tracking (commands processed, connections, uptime)
    stats: ServerStats,
    /// Held by whoever runs a command: the connection loop, or on a replica the task that applies
    /// the commands of the primary.
    command_mutex: std.Io.Mutex = .init,
    /// What time it is for the command that runs. Whoever holds `command_mutex` may use it.
    command_clock: clock.CommandClock = .{},

    /// Initialize a new server instance.
    /// If `config.replicaof_host` is set, the server starts as a replica.
    pub fn init(allocator: std.mem.Allocator, io: std.Io, config: Config) !*Server {
        assert(config.host.len > 0);

        const server = try allocator.create(Server);
        errdefer allocator.destroy(server);

        // Initialize databases array (default 16 databases)
        const num_databases: u16 = 16;
        const databases = try allocator.alloc(Storage, num_databases);
        errdefer allocator.free(databases);
        assert(databases.len == num_databases);

        var db_idx: usize = 0;
        errdefer for (databases[0..db_idx]) |*db| db.deinitInPlace();

        // Initialize each database where it will live: its background threads keep its address
        for (databases) |*db| {
            try db.initInPlace(allocator, io, config.port, config.host);
            db_idx += 1;
        }

        // Initialise replication state based on config
        const repl = if (config.replicaof_host != null)
            try ReplicationState.initReplica(allocator, io, config.replicaof_host.?, config.replicaof_port)
        else
            try ReplicationState.initPrimary(allocator, io);

        server.* = Server{
            .allocator = allocator,
            .io = io,
            .config = config,
            .databases = databases,
            .num_databases = num_databases,
            .aof = null,
            .pubsub = PubSub.init(allocator),
            .repl = repl,
            .client_registry = ClientRegistry.init(allocator, io),
            .script_store = ScriptStore.init(allocator),
            .next_subscriber_id = 1,
            .running = std.atomic.Value(bool).init(false),
            .shutdown_state = ShutdownState.init(io),
            .gossip_task = null,
            .stats = ServerStats.init(io),
        };

        // Connect storage instances to pubsub for notifications
        for (server.databases) |*db| {
            db.pubsub_state = &server.pubsub;
            db.command_mutex = &server.command_mutex;
            db.command_clock = &server.command_clock;
        }

        // Initialize gossip task if cluster mode is enabled
        // For now, cluster mode is disabled by default, but we set up the task
        // The task will be started in start() if cluster is enabled
        const GOSSIP_INTERVAL_MS = 100;
        if (databases.len > 0) {
            server.gossip_task = GossipTask.init(allocator, io, &databases[0].cluster, GOSSIP_INTERVAL_MS);
        }

        assert(server.num_databases == num_databases);
        assert(server.databases.len == server.num_databases);
        return server;
    }

    /// Deinitialize the server and free resources
    pub fn deinit(self: *Server) void {
        assert(self.databases.len == self.num_databases);

        // Stop gossip task if running
        if (self.gossip_task) |*task| {
            task.stop();
        }

        if (self.aof) |a| a.close();
        for (self.databases) |*db| {
            db.deinitInPlace();
        }
        self.allocator.free(self.databases);
        self.pubsub.deinit();
        self.repl.deinit();
        self.client_registry.deinit();
        self.script_store.deinit();
        const allocator = self.allocator;
        allocator.destroy(self);
    }

    /// Start the server and listen for connections.
    /// If this is a replica, the handshake is performed before accepting clients.
    pub fn start(self: *Server) !void {
        // If we are a replica, connect to the primary first
        if (self.repl.role == .replica) {
            std.log.info("Replication: initiating handshake with primary {s}:{d}", .{
                self.repl.primary_host orelse "?",
                self.repl.primary_port,
            });
            self.repl.connectToPrimary(self.databases, self.config.port) catch |err| {
                std.log.warn("Replication: handshake failed: {any} — continuing as standalone", .{err});
                // Demote to primary on failure so clients can still connect
                self.repl.role = .primary;
                if (err == error.Canceled) return err;
            };
        }

        const address = try std.Io.net.IpAddress.parse(self.config.host, self.config.port);

        var listener = try address.listen(self.io, .{
            .reuse_address = true,
        });
        defer listener.deinit(self.io);

        self.running.store(true, .monotonic);
        self.followPrimary();
        defer self.repl.stopFollowing();

        // Start gossip task if cluster mode is enabled
        if (self.gossip_task) |*task| {
            if (self.databases.len > 0 and self.databases[0].cluster.enabled) {
                task.start() catch |err| {
                    std.log.warn("Warning: Failed to start gossip task: {any}", .{err});
                };
            }
        }

        std.log.info("Zoltraak server starting...", .{});
        std.log.info("Listening on {s}:{d}", .{ self.config.host, self.config.port });
        const role_str: []const u8 = switch (self.repl.role) {
            .primary => "primary",
            .replica => "replica",
        };
        std.log.info("Role: {s}", .{role_str});

        // Show cluster status if enabled
        if (self.databases.len > 0 and self.databases[0].cluster.enabled) {
            std.log.info("Cluster: enabled (gossip task running)", .{});
        }

        std.log.info("Ready to accept connections.", .{});

        // Accept connections (single-threaded)
        while (self.running.load(.monotonic)) {
            // Check for shutdown request
            if (self.shutdown_state.isRequested()) {
                try self.performShutdown();
                break;
            }

            const stream = listener.accept(self.io) catch |err| {
                switch (err) {
                    error.WouldBlock => {},
                    error.Canceled => return error.Canceled,
                    else => std.log.warn("Error accepting connection: {any}", .{err}),
                }
                continue;
            };

            // Record connection statistics
            self.stats.recordConnection();
            self.databases[0].incrementConnectionsReceived();

            // Handle connection
            self.handleConnection(stream) catch |err| switch (err) {
                error.Canceled => return error.Canceled,
                else => std.log.warn("Error handling connection: {any}", .{err}),
            };
        }
    }

    /// Perform graceful shutdown based on shutdown request
    fn performShutdown(self: *Server) !void {
        assert(self.shutdown_state.isRequested());
        const req = self.shutdown_state.getRequest() orelse return;
        self.repl.stopFollowing();

        std.log.info("Shutdown requested (save={}, now={}, force={})", .{ req.save, req.now, req.force });

        // Save RDB if requested. A signal must not cancel it halfway.
        if (req.save) {
            const protection = self.io.swapCancelProtection(.blocked);
            defer _ = self.io.swapCancelProtection(protection);
            std.log.info("Saving RDB snapshot before shutdown...", .{});
            const Persistence = @import("storage/persistence.zig").Persistence;
            Persistence.save(self.databases, "dump.rdb", self.allocator) catch |err| {
                if (!req.force) {
                    std.log.warn("Error saving RDB: {any}", .{err});
                    std.log.info("Shutdown aborted (use FORCE to override)", .{});
                    // Clear shutdown request
                    self.shutdown_state.mutex.lockUncancelable(self.shutdown_state.io);
                    self.shutdown_state.request = null;
                    self.shutdown_state.requested.store(false, .release);
                    self.shutdown_state.mutex.unlock(self.shutdown_state.io);
                    return err;
                }
                std.log.warn("Warning: RDB save failed: {any} (continuing due to FORCE)", .{err});
            };
        }

        // Stop accepting new connections
        self.running.store(false, .monotonic);
        assert(!self.running.load(.monotonic));
        std.log.info("Shutdown complete", .{});
    }

    /// Run the server until `stop_event` is set or until it ends by itself (SHUTDOWN, an error).
    /// Setting the event wakes the server from whatever it waits for: a connection, the next
    /// command of an idle client, or data for a blocking command. Setting an `Io.Event` is an
    /// atomic store and a wake-up call to the kernel, so a signal handler may do it.
    pub fn startUntil(self: *Server, stop_event: *std.Io.Event) !void {
        var serving = try self.io.concurrent(startThenSet, .{ self, stop_event });
        stop_event.waitUncancelable(self.io);

        // The flag ends the loops even where a command has absorbed the cancelation.
        self.running.store(false, .monotonic);
        serving.cancel(self.io) catch |err| switch (err) {
            error.Canceled => {},
            else => return err,
        };
    }

    fn startThenSet(self: *Server, stop_event: *std.Io.Event) !void {
        defer stop_event.set(self.io);
        return self.start();
    }

    /// What the server keeps for one client while it is connected.
    const Connection = struct {
        stream: std.Io.net.Stream,
        id: u64,
        subscriber_id: u64,
        /// Transaction state (MULTI/EXEC/DISCARD/WATCH)
        tx: commands.TxState,
        /// What the client has sent and the server has not run yet
        requests: RequestReader,
        /// Replies that have not been sent yet
        replies: std.ArrayList(u8) = .empty,
        /// For one command at a time
        arena: std.heap.ArenaAllocator,

        fn deinit(self: *Connection, gpa: std.mem.Allocator) void {
            self.tx.deinit();
            self.requests.deinit();
            self.replies.deinit(gpa);
            self.arena.deinit();
        }
    };

    /// Replies wait until the client has no further command on the way, or until there are this
    /// many bytes of them.
    const replies_len_max = 64 * 1024;

    /// Memory that a client keeps from one command to the next.
    const arena_kept_max = 64 * 1024;

    /// Serve one client until it disconnects or the server stops.
    fn handleConnection(self: *Server, stream: std.Io.net.Stream) !void {
        const io = self.io;
        defer if (!self.repl.keepsReplica(stream)) stream.close(io);

        // Format address for client registry and logging
        var addr_buf: [256]u8 = undefined;
        const peer = stream.socket.address;
        const addr_str = std.fmt.bufPrint(&addr_buf, "{f}", .{peer}) catch "unknown";
        std.log.info("Client connected from {s}", .{addr_str});

        // Build local address string (the server address this client connected to)
        var laddr_buf: [256]u8 = undefined;
        const laddr_str = std.fmt.bufPrint(&laddr_buf, "{s}:{d}", .{ self.config.host, self.config.port }) catch "unknown";

        const client_id = try self.client_registry.registerClient(addr_str, stream.socket.handle, laddr_str);
        defer self.client_registry.unregisterClient(client_id);

        // Assign a unique subscriber ID for this connection
        const subscriber_id = self.next_subscriber_id;
        self.next_subscriber_id += 1;
        // Ensure subscriber state is cleaned up when client disconnects
        defer self.dropSubscriptions(subscriber_id);

        var connection: Connection = .{
            .stream = stream,
            .id = client_id,
            .subscriber_id = subscriber_id,
            .tx = .init(self.allocator),
            .requests = .init(self.allocator),
            .arena = .init(self.allocator),
        };
        defer connection.deinit(self.allocator);

        while (self.running.load(.monotonic)) {
            const buffer = try connection.requests.space();
            const len = stream_io.read_some(io, stream, buffer) catch |err| {
                if (err == error.Canceled) return err;
                // A closed peer is reported as a zero-length read, never as an error.
                std.log.warn("Read error: {any}", .{err});
                break;
            };
            if (len == 0) break;
            connection.requests.advance(len);
            if (try self.runRequests(&connection) == .disconnect) break;
        }
        std.log.info("Client disconnected", .{});
    }

    const Next = enum { read_on, disconnect };

    /// Run every command of `connection` that has arrived as a whole.
    fn runRequests(self: *Server, connection: *Connection) !Next {
        const arena = connection.arena.allocator();
        while (true) {
            const words = connection.requests.next(arena) catch |err| switch (err) {
                error.OutOfMemory => return err,
                error.ProtocolError => {
                    const problem = connection.requests.problem;
                    std.log.warn("Protocol error: {s}", .{problem});
                    try connection.replies.print(
                        self.allocator,
                        "-ERR Protocol error: {s}\r\n",
                        .{problem},
                    );
                    _ = try self.sendReplies(connection);
                    return .disconnect;
                },
            } orelse return self.sendReplies(connection);

            if (try self.runRequest(connection, words) == .disconnect) return .disconnect;
            if (connection.replies.items.len >= replies_len_max) {
                if (try self.sendReplies(connection) == .disconnect) return .disconnect;
            }
            _ = connection.arena.reset(.{ .retain_with_limit = arena_kept_max });
        }
    }

    /// Send what is ready for the client. Returns whether it is still there.
    fn sendReplies(self: *Server, connection: *Connection) !Next {
        const replies = &connection.replies;
        if (replies.items.len == 0) return .read_on;
        stream_io.write_all(self.io, connection.stream, replies.items) catch |err| {
            if (err == error.Canceled) return err;
            std.log.warn("Write error: {any}", .{err});
            return .disconnect;
        };
        if (replies.capacity > replies_len_max) {
            replies.clearAndFree(self.allocator);
        } else {
            replies.clearRetainingCapacity();
        }
        return .read_on;
    }

    /// Run one command of a client and put its reply after those that wait to be sent.
    fn runRequest(
        self: *Server,
        connection: *Connection,
        words: []const protocol.RespValue,
    ) !Next {
        const io = self.io;
        const arena = connection.arena.allocator();
        try self.command_mutex.lock(io);
        defer self.command_mutex.unlock(io);

        const name = words[0].bulk_string;
        const is_psync = std.ascii.eqlIgnoreCase(name, "PSYNC");
        var replica_index: ?usize = null;
        if (is_psync) {
            // From here on the connection is the link to a replica, once what came before is sent
            if (try self.sendReplies(connection) == .disconnect) return .disconnect;
            try self.repl.addReplica(connection.stream, 0);
            replica_index = self.repl.replicas.items.len - 1;
        }

        const database = self.client_registry.getSelectedDb(connection.id);
        const storage = &self.databases[database];
        const start_us = clock.awake_us(io);
        var reply = self.runCommand(arena, storage, .{ .array = words }, .{
            .name = name,
            .subscriber_id = connection.subscriber_id,
            .tx = &connection.tx,
            .stream = connection.stream,
            .replica_index = replica_index,
            .id = connection.id,
        }) catch |err| {
            if (err == error.Canceled) return err;
            std.log.warn("Command execution error: {any}", .{err});
            if (is_psync) return .disconnect;
            try connection.replies.appendSlice(self.allocator, "-ERR Internal server error\r\n");
            return .read_on;
        };
        const elapsed_us: u64 = @intCast(@max(0, clock.awake_us(io) - start_us));
        self.recordStats(connection.id, storage, words, reply, elapsed_us);
        // HELLO has changed it before its own reply
        if (self.client_registry.getProtocol(connection.id) == .RESP3) {
            reply = try resp3_nulls.convert(arena, reply);
        }
        try connection.replies.appendSlice(self.allocator, reply);

        // After PSYNC the replica gets the commands of others and sends none itself. It keeps the
        // stream (see `keepsReplica`), so the handler can end here. SHUTDOWN does not wait for
        // its client to hang up.
        const is_quit = std.ascii.eqlIgnoreCase(name, "QUIT");
        if (is_psync or is_quit or self.shutdown_state.isRequested()) {
            _ = try self.sendReplies(connection);
            return .disconnect;
        }
        // REPLICAOF has connected to a primary
        self.followPrimary();
        try self.takePending(connection);
        return .read_on;
    }

    /// Record a command that has run, for INFO, CLIENT LIST and CLUSTER SLOT-STATS.
    fn recordStats(
        self: *Server,
        client_id: u64,
        storage: *Storage,
        words: []const protocol.RespValue,
        reply: []const u8,
        elapsed_us: u64,
    ) void {
        const name = words[0].bulk_string;
        if (name.len > 0) storage.recordCommandStat(name, elapsed_us);
        // Only tracked in cluster mode: skipped on the (default) single-node hot path
        if (storage.cluster.enabled and name.len > 0) {
            recordSlotStats(storage, name, words, elapsed_us, reply.len);
        }
        // The first word of an error says of which type it is
        if (reply.len > 1 and reply[0] == '-') {
            const text = reply[1..];
            const end = std.mem.findAny(u8, text, " \r\n") orelse text.len;
            if (end > 0) storage.recordErrorStat(text[0..end]);
        }
        self.stats.recordCommand();
        self.databases[0].incrementCommandsProcessed();
        self.client_registry.updateLastCommand(client_id, name);
    }

    /// The connection that a command came from, and the name of that command.
    const CommandSource = struct {
        name: []const u8,
        subscriber_id: u64,
        tx: *commands.TxState,
        stream: std.Io.net.Stream,
        replica_index: ?usize,
        id: u64,
    };

    /// Run a command of a client. What it has changed is in the append-only file when this
    /// returns, so a client never gets a reply for a change that would not survive a restart.
    fn runCommand(
        self: *Server,
        arena: std.mem.Allocator,
        storage: *Storage,
        cmd: protocol.RespValue,
        source: CommandSource,
    ) ![]const u8 {
        // A stopping server may interrupt a wait, but no other command: a file write that is
        // cut short would lose data
        const protection_new: std.Io.CancelProtection =
            if (mayWait(source.name)) .unblocked else .blocked;
        const protection = self.io.swapCancelProtection(protection_new);
        defer _ = self.io.swapCancelProtection(protection);
        // If the file could not be written before, it may be possible now
        if (self.aof) |aof| if (aof.failing) aof.commit(self.databases) catch {};

        self.command_clock.stop(self.io);
        defer self.command_clock.go();
        const result = commands.executeCommand(
            arena,
            storage,
            cmd,
            self.aof,
            &self.pubsub,
            source.subscriber_id,
            source.tx,
            &self.repl,
            self.config.port,
            source.stream,
            source.replica_index,
            &self.client_registry,
            source.id,
            &self.script_store,
            &self.shutdown_state,
            self.databases,
            self.num_databases,
        );
        // Also after an error: a script may have changed data before it failed
        if (self.aof) |aof| if (aof.dirty) aof.commit(self.databases) catch {
            return "-" ++ commands.aof_failing_message ++ "\r\n";
        };
        return result;
    }

    /// Attribute a command's CPU time and byte counts to its key's hash slot for
    /// CLUSTER SLOT-STATS. Commands without a key are not counted.
    fn recordSlotStats(
        storage: *Storage,
        cmd_name: []const u8,
        array: []const protocol.RespValue,
        elapsed_us: u64,
        bytes_out: u64,
    ) void {
        const key_index_signed = command_mod.firstKeyIndexForCommand(cmd_name) orelse return;
        const key_index: usize = @intCast(key_index_signed);
        if (key_index >= array.len) return;
        const key = switch (array[key_index]) {
            .bulk_string => |s| s,
            else => return,
        };
        var bytes_in: u64 = 0;
        for (array) |elem| {
            if (elem == .bulk_string) bytes_in += elem.bulk_string.len;
        }
        storage.cluster.recordSlotActivity(key, elapsed_us, bytes_in, bytes_out);
    }

    /// Whether `cmd_name` can wait, without a bound, for data or for replicas.
    fn mayWait(cmd_name: []const u8) bool {
        for ([_][]const u8{ "WAIT", "WAITAOF" }) |name| {
            if (std.ascii.eqlIgnoreCase(cmd_name, name)) return true;
        }
        if (cmd_name.len > command_name_len_max) return false;
        const categories = command_registry.getCategoriesForCommand(cmd_name) catch return false;
        return std.mem.findScalar(command_registry.CommandCategory, categories, .blocking) != null;
    }

    /// Put what other connections have queued for a client since its last command after its
    /// replies. In our single-threaded model, these messages accumulate until the client sends a
    /// command.
    fn takePending(self: *Server, connection: *Connection) !void {
        // RESP3 push invalidations: another connection has changed a key that this client tracks
        if (self.client_registry.takePendingInvalidations(connection.id)) |messages| {
            const gpa = self.client_registry.allocator;
            defer gpa.free(messages);
            defer for (messages) |message| gpa.free(message);
            for (messages) |message| try connection.replies.appendSlice(self.allocator, message);
        }

        for (self.pubsub.pendingMessages(connection.subscriber_id)) |message| {
            try connection.replies.appendSlice(self.allocator, message);
        }
        self.pubsub.drainMessages(connection.subscriber_id);
    }

    fn dropSubscriptions(self: *Server, subscriber_id: u64) void {
        self.command_mutex.lockUncancelable(self.io);
        defer self.command_mutex.unlock(self.io);
        self.pubsub.unsubscribeAll(subscriber_id) catch {};
    }

    /// Subscriber ID of the link to the primary, which never subscribes. Clients count from 1.
    const primary_subscriber_id = 0;

    /// If a handshake has connected this server to a primary, start to apply its commands.
    fn followPrimary(self: *Server) void {
        if (self.repl.follower != null) return;
        const stream = self.repl.primary_stream orelse return;
        self.repl.follower = self.io.concurrent(applyPrimaryStream, .{ self, stream }) catch |err| {
            std.log.warn("Replication: could not start to follow the primary: {any}", .{err});
            self.repl.disconnectPrimary();
            return;
        };
    }

    /// Apply the commands of the primary until the link ends. Runs beside the connection loop.
    fn applyPrimaryStream(self: *Server, stream: std.Io.net.Stream) void {
        self.applyPrimaryCommands(stream) catch |err| {
            if (err == error.Canceled) return;
            std.log.warn("Replication: lost the link to the primary: {any}", .{err});
        };
        self.command_mutex.lock(self.io) catch return;
        defer self.command_mutex.unlock(self.io);
        self.repl.primary_link_up = false;
    }

    fn applyPrimaryCommands(self: *Server, stream: std.Io.net.Stream) !void {
        const gpa = self.allocator;
        var addr_buf: [64]u8 = undefined;
        const addr = try std.fmt.bufPrint(&addr_buf, "{f}", .{stream.socket.address});
        const handle = stream.socket.handle;
        const client_id = try self.client_registry.registerPrimaryLink(addr, handle, "");
        defer self.client_registry.unregisterClient(client_id);
        var tx = commands.TxState.init(gpa);
        defer tx.deinit();
        var arena = std.heap.ArenaAllocator.init(gpa);
        defer arena.deinit();

        var requests = RequestReader.init(gpa);
        defer requests.deinit();
        var time_ms: ?i64 = null;
        while (true) {
            const buffer = try requests.space();
            const len = try stream_io.read_some(self.io, stream, buffer);
            if (len == 0) return error.PrimaryClosedConnection;
            const len_before = requests.unreadLen() + len;
            requests.advance(len);

            while (try requests.next(arena.allocator())) |words| {
                defer _ = arena.reset(.{ .retain_with_limit = arena_kept_max });
                if (primaryTime(words)) |time| {
                    time_ms = time;
                    continue;
                }
                const command: protocol.RespValue = .{ .array = words };
                const memory = arena.allocator();
                const reply = try self.applyCommand(memory, command, &tx, client_id, time_ms);
                if (std.mem.startsWith(u8, reply, "-")) {
                    std.log.warn("Replication: a command of the primary failed: {s}", .{reply});
                }
            }
            try self.command_mutex.lock(self.io);
            defer self.command_mutex.unlock(self.io);
            self.repl.repl_offset += @intCast(len_before - requests.unreadLen());
        }
    }

    /// When the commands that follow ran on the primary: REPLCONF TIME <Unix ms>.
    fn primaryTime(words: []const protocol.RespValue) ?i64 {
        if (words.len != 3) return null;
        if (!std.ascii.eqlIgnoreCase(words[0].bulk_string, "REPLCONF")) return null;
        if (!std.ascii.eqlIgnoreCase(words[1].bulk_string, "TIME")) return null;
        return std.fmt.parseInt(i64, words[2].bulk_string, 10) catch null;
    }

    /// Run a command that has already run once, on the primary or before a restart, at `time_ms`
    /// if that is known. The link has a client ID from `registerPrimaryLink`.
    pub fn applyCommand(
        self: *Server,
        arena: std.mem.Allocator,
        cmd: protocol.RespValue,
        tx: *commands.TxState,
        client_id: u64,
        time_ms: ?i64,
    ) ![]const u8 {
        try self.command_mutex.lock(self.io);
        defer self.command_mutex.unlock(self.io);
        // A command that has started is applied as a whole
        const protection = self.io.swapCancelProtection(.blocked);
        defer _ = self.io.swapCancelProtection(protection);

        self.command_clock.stop(self.io);
        if (time_ms) |time| self.command_clock.stopped_ms = time;
        defer self.command_clock.go();
        const result = commands.executeCommand(
            arena,
            &self.databases[self.client_registry.getSelectedDb(client_id)],
            try withoutWait(arena, cmd),
            self.aof,
            &self.pubsub,
            primary_subscriber_id,
            tx,
            null, // Neither read-only nor passed on
            self.config.port,
            null,
            null,
            &self.client_registry,
            client_id,
            &self.script_store,
            null,
            self.databases,
            self.num_databases,
        );
        // It logs a failure, and the next call tries again
        if (self.aof) |aof| aof.commit(self.databases) catch {};
        return result;
    }

    /// A blocking command is passed on once it has ended. By then the data that it took is here as
    /// well, so give it a timeout that ends after the first try.
    fn withoutWait(arena: std.mem.Allocator, cmd: protocol.RespValue) !protocol.RespValue {
        const words = switch (cmd) {
            .array => |array| array,
            else => return cmd,
        };
        if (words.len < 3 or words[0] != .bulk_string) return cmd;
        const names = [_][]const u8{
            "BLMPOP", "BZMPOP", "BLPOP", "BRPOP", "BLMOVE", "BRPOPLPUSH", "BZPOPMIN", "BZPOPMAX",
        };
        const index = for (names, 0..) |name, i| {
            if (std.ascii.eqlIgnoreCase(words[0].bulk_string, name)) break i;
        } else return cmd;
        // BLMPOP and BZMPOP start with the timeout, the others end with it
        const timeout_index = if (index < 2) 1 else words.len - 1;

        const words_new = try arena.dupe(protocol.RespValue, words);
        words_new[timeout_index] = .{ .bulk_string = "0.01" };
        return .{ .array = words_new };
    }
};

test "Server.init allocates the configured database count and deinit frees it" {
    const server = try Server.init(std.testing.allocator, std.testing.io, .{});
    defer server.deinit();

    try std.testing.expectEqual(@as(u16, 16), server.num_databases);
    try std.testing.expectEqual(@as(usize, 16), server.databases.len);
}

// Note: connection-handling tests (start/handleConnection) would require integration
// testing with actual TCP connections. Unit tests are provided for the individual
// components (parser, writer, storage, commands) and the pure/testable pieces above.
