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
const cluster_mod = @import("storage/cluster.zig");
const command_table = @import("commands/command_table.zig");
const memory_limit = @import("commands/memory_limit.zig");
const timing = @import("commands/timing.zig");
const write_commands = @import("commands/write_commands.zig");
const replica_link = @import("replica_link.zig");
const resp3_nulls = @import("network/resp3_nulls.zig");
const listener_mod = @import("network/listener.zig");
const stream_io = @import("network/stream_io.zig");
const clock = @import("utils/clock.zig");

const CommandTurn = @import("storage/command_turn.zig").CommandTurn;
const persistence = @import("storage/persistence.zig");
const TurnRule = @import("commands/turn_rules.zig").TurnRule;
const ReplyBatch = @import("network/reply_batch.zig").ReplyBatch;
const keySlot = @import("cluster/slot.zig").keySlot;
const Slots = @import("cluster/cluster.zig").Slots;
const SlotSet = @import("cluster/table.zig").SlotSet;
const Cleaner = @import("storage/expiry.zig").Cleaner;
const Outbox = @import("network/outbox.zig").Outbox;
const RequestReader = @import("network/request.zig").RequestReader;
const Storage = storage_mod.Storage;
const ServerState = @import("storage/server_state.zig").ServerState;
const Aof = aof_mod.Aof;
const Awaited = @import("group.zig").Awaited;
const GroupUse = @import("commands/group_rules.zig").Use;
const PubSub = pubsub_mod.PubSub;
const ReplicationState = repl_mod.ReplicationState;
const ClientRegistry = client_mod.ClientRegistry;
const ClusterState = cluster_mod.ClusterState;

/// Server configuration
pub const Config = struct {
    host: []const u8 = "127.0.0.1",
    port: u16 = 6379,
    /// If non-null, this server starts as a replica of the given primary.
    replicaof_host: ?[]const u8 = null,
    replicaof_port: u16 = 0,
    /// The file with the users, which has to be there if this is not null.
    acl_path: ?[]const u8 = null,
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
    /// What the databases share.
    state: *ServerState,
    databases: []Storage,
    num_databases: u16,
    aof: ?*Aof,
    pubsub: PubSub,
    /// Replication state (always initialised; role depends on config)
    repl: ReplicationState,
    /// Client registry for tracking active connections
    client_registry: ClientRegistry,
    /// Everyone who runs a command, or uses what the clients share, takes the turn first.
    turn: CommandTurn,
    /// The clients that are connected, by ID. For whoever has the turn.
    connections: std.AutoHashMapUnmanaged(u64, *Connection) = .empty,
    /// Set when SHUTDOWN has ended the server. `startUntil` waits for it.
    stop_event: ?*std.Io.Event = null,
    running: std.atomic.Value(bool),
    /// Shutdown state tracking
    shutdown_state: ShutdownState,
    /// Background gossip task for cluster protocol
    gossip_task: ?GossipTask,
    /// Server statistics tracking (commands processed, connections, uptime)
    stats: ServerStats,
    /// How many keys had expired when the replicas were last told what time it is.
    expired_told_count: u64 = 0,

    /// Initialize a new server instance.
    /// If `config.replicaof_host` is set, the server starts as a replica.
    pub fn init(gpa: std.mem.Allocator, io: std.Io, config: Config) !*Server {
        assert(config.host.len > 0);

        const state = try ServerState.create(gpa, io, config.port, config.host);
        errdefer state.destroy();
        // All that the server needs counts as its memory
        const allocator = state.gpa;
        const server = try allocator.create(Server);
        errdefer allocator.destroy(server);
        const num_databases: u16 = 16;
        const databases = try allocator.alloc(Storage, num_databases);
        errdefer allocator.free(databases);
        var databases_ready: u16 = 0;
        errdefer for (databases[0..databases_ready]) |*db| db.deinitInPlace();
        for (databases) |*db| {
            try db.initInPlace(state, databases_ready);
            databases_ready += 1;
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
            .state = state,
            .databases = databases,
            .num_databases = num_databases,
            .aof = null,
            .pubsub = PubSub.init(allocator),
            .repl = repl,
            .client_registry = ClientRegistry.init(allocator, io),
            .turn = .{ .io = io },
            .running = std.atomic.Value(bool).init(false),
            .shutdown_state = ShutdownState.init(io),
            .gossip_task = null,
            .stats = ServerStats.init(io),
        };

        // Connect storage instances to pubsub for notifications
        for (server.databases) |*db| {
            db.pubsub_state = &server.pubsub;
            db.turn = &server.turn;
        }
        server.client_registry.turn = &server.turn;
        server.repl.turn = &server.turn;

        // Initialize gossip task if cluster mode is enabled
        // For now, cluster mode is disabled by default, but we set up the task
        // The task will be started in start() if cluster is enabled
        const GOSSIP_INTERVAL_MS = 100;
        server.gossip_task = GossipTask.init(allocator, io, &state.cluster, GOSSIP_INTERVAL_MS);

        assert(server.num_databases == num_databases);
        assert(server.databases.len == server.num_databases);
        state.start_bytes = state.memory.used();
        return server;
    }

    /// Deinitialize the server and free resources
    pub fn deinit(self: *Server) void {
        assert(self.databases.len == self.num_databases);
        assert(self.connections.count() == 0);
        self.connections.deinit(self.allocator);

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
        const state = self.state;
        self.allocator.destroy(self);
        state.destroy(); // The allocator ends with it
    }

    /// Listen for connections and serve each client on a task of its own.
    /// If this is a replica, the handshake is performed before accepting clients.
    fn start(self: *Server) !void {
        var listener = try self.listen();
        defer listener.deinit(self.io);
        if (self.config.port == 0) try self.keepPort(listener.socket.address.getPort());
        if (self.repl.group) |group| try group.start();
        defer if (self.repl.group) |group| group.stop();

        self.running.store(true, .monotonic);
        replica_link.start(self);
        defer self.repl.stopFollowing();

        // Start gossip task if cluster mode is enabled
        if (self.gossip_task) |*task| {
            if (self.state.cluster.enabled) {
                task.start() catch |err| {
                    std.log.warn("Warning: Failed to start gossip task: {any}", .{err});
                };
            }
        }

        std.log.info("Zoltraak server starting...", .{});
        std.log.info("Listening on {s}:{d}", .{ self.config.host, self.config.port });
        if (!stream_io.is_this_machine(listener.socket.address) and
            self.state.users.default.isOpen() and self.state.config.isOn("protected-mode"))
        {
            std.log.warn("There is no password, so only clients of this machine get in. " ++
                "See requirepass and protected-mode", .{});
        }
        const role_str: []const u8 = switch (self.repl.role) {
            .primary => "primary",
            .replica => "replica",
        };
        std.log.info("Role: {s}", .{role_str});

        // Show cluster status if enabled
        if (self.state.cluster.enabled) {
            std.log.info("Cluster: enabled (gossip task running)", .{});
        }

        std.log.info("Ready to accept connections.", .{});

        var cleaning = try self.io.concurrent(removeExpired, .{self});
        defer cleaning.cancel(self.io);
        var syncing = try self.io.concurrent(syncEverySecond, .{self});
        defer syncing.cancel(self.io);
        var rewriting = try self.io.concurrent(rewriteLog, .{self});
        defer rewriting.cancel(self.io);
        self.state.saving.has_task = true;
        var saving = try self.io.concurrent(saveFiles, .{self});
        defer saving.cancel(self.io);
        var clients: std.Io.Group = .init;
        defer clients.cancel(self.io);
        while (self.running.load(.monotonic)) {
            const stream = listener.accept(self.io) catch |err| switch (err) {
                error.Canceled => return error.Canceled,
                error.WouldBlock, error.ConnectionAborted => continue,
                else => {
                    std.log.warn("Error accepting connection: {any}", .{err});
                    // Such as too many open files, which does not change at once
                    try self.io.sleep(.fromMilliseconds(accept_pause_ms), .awake);
                    continue;
                },
            };
            clients.concurrent(self.io, serveStream, .{ self, stream }) catch |err| switch (err) {
                error.ConcurrencyUnavailable => {
                    std.log.warn("Refused a client: no task for it", .{});
                    _ = stream_io.write_ready(stream, too_many_clients) catch 0;
                    stream.close(self.io);
                },
            };
        }
    }

    /// How long to wait before the next connection when one could not be accepted.
    const accept_pause_ms = 100;

    const too_many_clients = "-ERR max number of clients reached\r\n";

    /// For a client on another machine, while the server has no password.
    const no_password = "-DENIED Zoltraak is in protected mode: it has no password, so it only " ++
        "takes clients of its own machine. Set a password with requirepass, or if nobody else " ++
        "can reach the server, protected-mode to no.\r\n";

    /// Do what SHUTDOWN has requested. If that includes a snapshot that cannot be written, the
    /// server goes on. Whoever calls this has the turn, so no command can run after the snapshot.
    fn performShutdown(self: *Server) !void {
        assert(self.shutdown_state.isRequested());
        const req = self.shutdown_state.getRequest() orelse return;

        std.log.info("Shutdown requested (save={}, now={}, force={})", .{ req.save, req.now, req.force });

        // Save RDB if requested. A signal must not cancel it halfway.
        if (req.save) {
            const protection = self.io.swapCancelProtection(.blocked);
            defer _ = self.io.swapCancelProtection(protection);
            std.log.info("Saving RDB snapshot before shutdown...", .{});
            self.state.saving.drop();
            const path = persistence.default_path;
            persistence.Persistence.save(self.databases, path, self.allocator) catch |err| {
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
        self.repl.stopFollowing();

        // Whoever gets the turn from now on runs no command any more
        self.running.store(false, .monotonic);
        if (self.stop_event) |event| event.set(self.io);
        std.log.info("Shutdown complete", .{});
    }

    /// Run the server until `stop_event` is set or until it ends by itself (SHUTDOWN, an error).
    /// Setting the event wakes the server from whatever it waits for: a connection, the next
    /// command of an idle client, or data for a blocking command. Setting an `Io.Event` is an
    /// atomic store and a wake-up call to the kernel, so a signal handler may do it.
    pub fn startUntil(self: *Server, stop_event: *std.Io.Event) !void {
        self.stop_event = stop_event;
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

    /// What the server keeps for one client while it is connected. Its task owns it, and must not
    /// move it. The task alone uses what the client has sent. The rest is for whoever has the turn.
    const Connection = struct {
        /// ID in the client registry, and the same one as a subscriber
        id: u64 = 0,
        /// What goes to the client
        outbox: *Outbox,
        /// PSYNC has made a replica of it. It gets what others write, and no reply to anything.
        is_replica: bool = false,
        /// Where a replica listens for clients. It says so before PSYNC.
        replica_port: u16 = 0,
        /// CLIENT KILL has ended it, so nothing that the client has sent runs any more.
        killed: bool = false,
        /// Transaction state (MULTI/EXEC/DISCARD/WATCH)
        tx: commands.TxState,
        /// What the client has sent and the server has not run yet
        requests: RequestReader,
        /// When the client has sent something last, or a command of it has ended. In milliseconds
        /// of the awake clock.
        active_ms: std.atomic.Value(i64),
        /// Whether it has kept the turn since its last command
        has_turn: bool = false,
        /// The replies that wait for the end of the turn, or for `settle`
        batch: ReplyBatch,
        /// Bytes of replies since the last time that they were sent
        unsent_len: usize = 0,
        /// What has to be on the disk before these replies go, see `Aof.end`
        sync_end: u64 = 0,
        /// The same if this server is one of a group
        awaited: ?Awaited = null,
        /// What the last command of this turn has done with the data of a group, if one has done
        /// anything. The end of the turn makes `awaited` of it.
        group_use: ?enum { read, change } = null,
        /// For one command at a time
        arena: std.heap.ArenaAllocator,

        fn deinit(self: *Connection) void {
            assert(!self.has_turn);
            self.batch.deinit();
            self.requests.deinit();
            self.arena.deinit();
            // The server may be stopping. What can go without waiting still goes.
            self.outbox.flush();
            self.outbox.destroy();
        }
    };

    /// Replies wait until the client has no further command on the way, or until there are this
    /// many bytes of them.
    const replies_len_max = 64 * 1024;

    /// The longest reply that waits together with others for the end of a turn.
    const batched_len_max = 16 * 1024;

    /// Memory that a client keeps from one command to the next.
    const arena_kept_max = 64 * 1024;

    /// Serve one client until it disconnects or the server stops.
    fn serveStream(self: *Server, stream: std.Io.net.Stream) std.Io.Cancelable!void {
        const silence_max_s = std.math.lossyCast(u32, self.state.config.integer("tcp-keepalive"));
        stream_io.set_client_options(stream, silence_max_s);
        const outbox = Outbox.create(self.allocator, self.io, stream) catch {
            std.log.warn("Refused a client: out of memory", .{});
            return stream.close(self.io);
        };
        var connection: Connection = .{
            .outbox = outbox,
            .tx = .init(self.allocator),
            .requests = .init(self.allocator),
            .active_ms = .init(clock.awake_ms(self.io)),
            .batch = .init(self.allocator),
            .arena = .init(self.allocator),
        };
        defer connection.deinit();

        const admitted = self.admit(&connection, stream) catch |err| switch (err) {
            error.Canceled => return error.Canceled,
            error.OutOfMemory => return std.log.warn("Refused a client: out of memory", .{}),
        };
        if (admitted) {
            defer self.dismiss(&connection);
            self.serveClient(&connection, stream) catch |err| switch (err) {
                error.Canceled => return error.Canceled,
                else => std.log.warn("Error handling connection: {any}", .{err}),
            };
        }
        // The client may still have to get replies, even if it sends nothing more
        self.sendReplies(&connection);
        if (!connection.is_replica) try outbox.finish();
        std.log.info("Client disconnected", .{});
    }

    /// Make a new client known to all others, unless there are too many already.
    fn admit(self: *Server, connection: *Connection, stream: std.Io.net.Stream) !bool {
        // Format address for client registry and logging
        var addr_buf: [256]u8 = undefined;
        const peer = stream.socket.address;
        const addr_str = std.fmt.bufPrint(&addr_buf, "{f}", .{peer}) catch "unknown";
        std.log.info("Client connected from {s}", .{addr_str});

        // Build local address string (the server address this client connected to)
        var laddr_buf: [256]u8 = undefined;
        const laddr_str = std.fmt.bufPrint(&laddr_buf, "{s}:{d}", .{ self.config.host, self.config.port }) catch "unknown";

        try self.turn.takeOrBorrow();
        defer self.turn.pass();
        self.stats.recordConnection();
        self.databases[0].incrementConnectionsReceived();

        const clients_max = self.state.config.count("maxclients");
        if (self.connections.count() >= clients_max) {
            std.log.warn("Refused a client: there are {d} already", .{self.connections.count()});
            connection.outbox.append(too_many_clients, .none);
            return false;
        }
        const is_open = self.state.users.default.isOpen();
        const is_local = stream_io.is_this_machine(peer);
        if (is_open and !is_local and self.state.config.isOn("protected-mode")) {
            std.log.warn("Refused {s}: there is no password, see protected-mode", .{addr_str});
            connection.outbox.append(no_password, .none);
            return false;
        }
        try self.connections.ensureUnusedCapacity(self.allocator, 1);
        const handle = stream.socket.handle;
        connection.id = try self.client_registry.registerClient(addr_str, handle, laddr_str);
        self.client_registry.noteLocal(connection.id, is_local);
        self.client_registry.logOut(connection.id, !is_open);
        self.connections.putAssumeCapacity(connection.id, connection);
        return true;
    }

    fn listen(self: *Server) !std.Io.net.Server {
        const address = try std.Io.net.IpAddress.parse(self.config.host, self.config.port);
        const backlog = @min(self.state.config.count("tcp-backlog"), 1 << 16);
        return listener_mod.listen(self.io, address, @intCast(backlog));
    }

    /// The system has chosen the port, so tell everybody that asks.
    fn keepPort(self: *Server, port: u16) !void {
        var buffer: [8]u8 = undefined;
        const text = std.fmt.bufPrint(&buffer, "{d}", .{port}) catch unreachable; // 5 digits
        try self.state.config.setAtStart("port", text);
        self.config.port = port;
    }

    /// End the server, as it cannot go on. Any task may call this.
    pub fn endNow(self: *Server) void {
        self.running.store(false, .monotonic);
        if (self.stop_event) |event| event.set(self.io);
    }

    /// Disconnect all clients. Whoever calls this has the turn.
    pub fn dropClients(self: *Server) void {
        self.turn.becomeReplica();
        var connections = self.connections.valueIterator();
        while (connections.next()) |entry| {
            entry.*.killed = true;
            entry.*.outbox.disconnect();
        }
    }

    /// Forget a client that is gone.
    fn dismiss(self: *Server, connection: *Connection) void {
        self.turn.takeUncancelable();
        defer self.turn.pass();
        _ = self.connections.remove(connection.id);
        connection.tx.deinit();
        self.repl.removeReplica(connection.outbox);
        self.pubsub.remove(connection.id);
        self.client_registry.unregisterClient(connection.id);
        self.state.tracking.disable(connection.id);
        self.state.cluster.clearReadonly(connection.id);
    }

    /// Run the commands of a client as they arrive.
    fn serveClient(self: *Server, connection: *Connection, stream: std.Io.net.Stream) !void {
        while (self.running.load(.monotonic)) {
            const buffer = try connection.requests.space();
            const len = stream_io.read_some(self.io, stream, buffer) catch |err| {
                if (err == error.Canceled) return err;
                // The client is gone and has not read all replies: its business
                if (err == error.ConnectionResetByPeer) return;
                return std.log.warn("Read error: {any}", .{err});
            };
            if (len == 0) return;
            connection.active_ms.store(clock.awake_ms(self.io), .monotonic);
            connection.requests.advance(len);
            if (try self.runRequests(connection) == .disconnect) return;
        }
    }

    const Next = enum { read_on, disconnect, begin_again };

    /// Run every command of `connection` that has arrived as a whole.
    fn runRequests(self: *Server, connection: *Connection) !Next {
        defer self.endTurn(connection);
        while (true) {
            const arena = connection.arena.allocator();
            const word_len_max = self.state.config.word_len_max.load(.monotonic);
            connection.requests.word_len_max = word_len_max;
            const words = connection.requests.next(arena) catch |err| switch (err) {
                error.OutOfMemory => return err,
                error.ProtocolError => {
                    const problem = connection.requests.problem;
                    std.log.warn("Protocol error: {s}", .{problem});
                    const reply = try std.fmt.allocPrint(
                        arena,
                        "-ERR Protocol error: {s}\r\n",
                        .{problem},
                    );
                    self.endTurn(connection);
                    connection.outbox.append(reply, .none);
                    return .disconnect;
                },
            } orelse {
                self.endTurn(connection);
                self.sendReplies(connection);
                return .read_on;
            };

            if (connection.is_replica) {
                try self.hearReplica(connection, words);
            } else while (true) switch (try self.runRequest(connection, words)) {
                .read_on => break,
                .disconnect => return .disconnect,
                .begin_again => {},
            };
            if (connection.unsent_len + connection.batch.bytes.items.len >= replies_len_max) {
                self.endTurn(connection);
                self.sendReplies(connection);
            }
            _ = connection.arena.reset(.{ .retain_with_limit = arena_kept_max });
        }
    }

    /// Let others have the turn if `connection` has kept it. When this returns, everything is in
    /// the log that its replies can tell of. Others go on while it is written.
    fn endTurn(self: *Server, connection: *Connection) void {
        if (!connection.has_turn) return;
        if (connection.group_use) |last| {
            connection.group_use = null;
            connection.awaited = self.repl.group.?.awaited(last == .change);
            if (connection.awaited == null) connection.outbox.disconnect();
        }
        const late = self.settleLater(connection);
        connection.has_turn = false;
        self.turn.pass();
        if (late) |replies| self.awaitLog(connection, replies);
    }

    /// Replies that may go to the client when something is in the log.
    const LateReplies = struct {
        /// See `Aof.commitLater`
        number: u64,
        /// Where they begin in the outbox
        start: usize,
        /// Whether `appendfsync` wants all of it to be on the disk too
        is_synced: bool,
    };

    /// `settle` for the end of a turn. If there is something for the log, `awaitLog` has to follow
    /// without the turn. The replies are in their place then, before all that others send.
    fn settleLater(self: *Server, connection: *Connection) ?LateReplies {
        const batch = &connection.batch;
        if (batch.count == 0) return null;
        const number = number: {
            // What has changed belongs to a script that is not done yet
            if (self.turn.isLent()) break :number null;
            const aof = self.aof orelse break :number null;
            break :number aof.commitLater() catch |err| switch (err) {
                error.NeedsTurn => null,
            };
        };
        if (number == null) {
            self.settle(connection);
            return null;
        }
        connection.unsent_len += batch.bytes.items.len;
        return .{
            .number = number.?,
            .start = connection.outbox.appendHeld(batch.bytes.items),
            .is_synced = self.state.config.sync_mode == .always,
        };
    }

    /// Whoever calls this must not have the turn.
    fn awaitLog(self: *Server, connection: *Connection, replies: LateReplies) void {
        const batch = &connection.batch;
        defer batch.clear();
        const aof = self.aof.?;
        aof.writeQueued(replies.number) catch |err| switch (err) {
            error.NeedsTurn => self.repairLog(connection, replies),
        };
        if (replies.is_synced) {
            const end = aof.end();
            if (!aof.isSynced(end)) connection.sync_end = end;
        }
        if (connection.sync_end == 0) connection.outbox.release();
    }

    /// Bring everything into the log with the turn. If that fails, the client hears it instead of
    /// the replies to what it has changed.
    fn repairLog(self: *Server, connection: *Connection, replies: LateReplies) void {
        self.turn.takeUncancelable();
        defer self.turn.pass();
        const aof = self.aof.?;
        if (aof.isWritten(replies.number)) return;
        aof.commit(self.databases) catch {
            const batch = &connection.batch;
            const len = batch.bytes.items.len;
            batch.refuseChanges(aof_failing_reply) catch return connection.outbox.disconnect();
            connection.outbox.replaceHeld(replies.start, len, batch.bytes.items);
        };
    }

    /// Bring into the log what `connection` has changed in this turn, and what others have changed
    /// before. Then the client may get the replies: they say what has become of a change only if it
    /// cannot be lost with this process.
    fn settle(self: *Server, connection: *Connection) void {
        assert(connection.has_turn);
        const batch = &connection.batch;
        defer batch.clear();
        // A script that lends the turn has not come to its end, and must not be in the log before.
        // Nor may one that SHUTDOWN has ended: then something is noted, but there is no reply.
        const aof = if (self.turn.isLent()) null else self.aof;
        if (aof) |log| if (if (log.dirty) batch.count > 0 else log.hasQueued()) {
            log.commit(self.databases) catch {
                batch.refuseChanges(aof_failing_reply) catch return connection.outbox.disconnect();
            };
        };
        if (batch.count == 0) return;
        self.holdForSync(connection);
        connection.outbox.append(batch.bytes.items, .none);
        connection.unsent_len += batch.bytes.items.len;
    }

    const aof_failing_reply = "-" ++ commands.aof_failing_message ++ "\r\n";

    /// Send what is ready for the client. This does not wait for a client that reads slowly.
    /// Whoever calls this must not have the turn.
    fn sendReplies(self: *Server, connection: *Connection) void {
        assert(!connection.has_turn);
        const outbox = connection.outbox;
        if (connection.awaited) |*awaited| {
            const is_settled = self.repl.group.?.settle(awaited) catch |err| switch (err) {
                error.Canceled => blk: {
                    // Whoever waits next has to hear of it too
                    self.io.recancel();
                    break :blk false;
                },
            };
            connection.awaited = null;
            if (!is_settled) return outbox.disconnect();
            outbox.release();
        }
        if (connection.sync_end > 0) {
            const is_synced = self.syncChanges(connection.sync_end);
            connection.sync_end = 0;
            // The client must not take for safe what is not
            if (!is_synced) return outbox.disconnect();
            outbox.release();
        }
        outbox.flush();
        connection.unsent_len = 0;
        // Replicas have a limit of their own, see `ReplicationState.addReplica`
        if (!connection.is_replica) outbox.enforce(self.state.config.output_limits.normal);
    }

    /// Bring changes to the disk. Returns whether they are there. Whoever calls this must not have
    /// the turn: others go on meanwhile.
    fn syncChanges(self: *Server, end: u64) bool {
        const aof = self.aof orelse return true;
        aof.syncTo(end) catch {
            // The databases still have what the log has lost, so a snapshot can have it as well
            self.turn.takeUncancelable();
            defer self.turn.pass();
            if (aof.isSynced(end)) return true;
            aof.invalidate();
            aof.commit(self.databases) catch return false;
        };
        return true;
    }

    /// Bring changes to the disk that nobody waits for. Has a task of its own.
    fn syncEverySecond(self: *Server) void {
        if (self.repl.group != null) return;
        const aof = self.aof orelse return;
        while (true) {
            self.io.sleep(.fromSeconds(1), .awake) catch return;
            if (self.state.config.sync_mode == .no) continue;
            _ = self.syncChanges(aof.end()); // It logs a failure, and nothing more is changed then
        }
    }

    /// Let a new snapshot take the place of the log once that has grown too long, or when
    /// BGREWRITEAOF wants it. Has a task of its own.
    fn rewriteLog(self: *Server) void {
        if (self.repl.group != null) return;
        const aof = self.aof orelse return;
        var next_us: i64 = 0;
        while (true) {
            aof.wanted.waitTimeout(self.io, .{ .duration = .{
                .raw = .fromSeconds(1),
                .clock = .awake,
            } }) catch |err| switch (err) {
                error.Timeout => {},
                error.Canceled => return,
            };
            const is_time = clock.awake_us(self.io) >= next_us;
            self.rewriteLogOnce(aof, is_time) catch |err| {
                if (err == error.Canceled) return;
                std.log.warn("could not make a new snapshot for the log: {t}", .{err});
                // Such as a full disk, which does not change at once
                next_us = clock.awake_us(self.io) + rewrite_pause_us;
            };
        }
    }

    /// Whoever calls this must not have the turn: others go on while the snapshot is written.
    fn rewriteLogOnce(self: *Server, aof: *Aof, may_be_unasked: bool) !void {
        var begun = try self.beginRewrite(aof, may_be_unasked) orelse return;
        defer begun.deinit();
        const result = aof.writeRewrite(&begun);
        // Most of what the end has to bring to the disk, so that the others wait less for it
        const is_synced = self.syncChanges(aof.end());

        self.turn.takeUncancelable();
        defer self.turn.pass();
        const progress = &aof.progress;
        progress.last_us = clock.awake_us(self.io) - progress.since_us.?;
        progress.since_us = null;
        errdefer progress.has_failed = true;
        try result;
        if (!is_synced) return error.SyncFailed;
        const is_used = try aof.finishRewrite(&begun);
        progress.has_failed = false;
        if (!is_used) return;
        std.log.info("the log starts again with a snapshot of {d} bytes, made in {d} ms", .{
            begun.snapshot.len, @divFloor(progress.last_us.?, 1000),
        });
    }

    /// Write the files that SAVE and BGSAVE have begun. Has a task of its own.
    fn saveFiles(self: *Server) void {
        const saving = &self.state.saving;
        const storage = &self.databases[0];
        while (saving.wanted.wait(self.io)) |_| {
            saving.wanted.reset();
            const result = self.saveFile();
            self.turn.takeUncancelable();
            defer self.turn.pass();
            saving.end(storage, result);
            if (result == error.Canceled) break;
        } else |_| if (saving.under_way != null) saving.end(storage, error.Canceled);
        saving.has_task = false;
    }

    /// Whoever calls this must not have the turn: others go on while the file is written.
    fn saveFile(self: *Server) !void {
        const saving = &self.state.saving;
        try saving.write(self.io);
        {
            try self.turn.take();
            defer self.turn.pass();
            try saving.putInPlace(self.io);
        }
        try persistence.syncDirectoryOf(self.io, persistence.default_path);
    }

    /// Returns null if there is nothing to do.
    fn beginRewrite(self: *Server, aof: *Aof, may_be_unasked: bool) !?aof_mod.Rewrite {
        try self.turn.take();
        defer self.turn.pass();
        const progress = &aof.progress;
        const is_wanted = progress.is_wanted;
        progress.is_wanted = false;
        aof.wanted.reset();
        // Each command tries to repair such a log, with a snapshot if need be
        if (aof.failing or aof.stale) return null;
        const is_over = may_be_unasked and aof.isOver(self.state.config.rewrite_limits);
        if (!is_wanted and !is_over) return null;
        errdefer progress.has_failed = true;
        const begun = try aof.beginRewrite(self.databases);
        progress.since_us = clock.awake_us(self.io);
        return begun;
    }

    /// Keep replies back until what they tell of is on the disk, if `appendfsync` says so. That
    /// holds for what others have changed too: a client may have read it. In a group most of the
    /// servers need to have it. Returns false if nobody can say whether they will.
    fn holdReplies(self: *Server, connection: *Connection, words: []const []const u8) bool {
        if (self.repl.group) |group| {
            const has_recorded = self.turn.has_recorded;
            if (!has_recorded and GroupUse.of(words) != .data) return true;
            // Then the client has asked for what may be old
            if (self.repl.role == .replica) return true;
            if (!group.isPrimary()) return false;
            connection.group_use = if (has_recorded) .change else .read;
            connection.outbox.hold();
            return true;
        }
        self.holdForSync(connection);
        return true;
    }

    /// `holdReplies` for a server that is alone.
    fn holdForSync(self: *Server, connection: *Connection) void {
        if (self.state.config.sync_mode != .always) return;
        const aof = self.aof orelse return;
        const end = aof.end();
        if (aof.isSynced(end)) return;
        connection.sync_end = end;
        connection.outbox.hold();
    }

    /// A replica only says how much of the stream it has, and how much of that is on its disk:
    /// REPLCONF ACK <offset> [FACK <offset>].
    fn hearReplica(
        self: *Server,
        connection: *Connection,
        words: []const protocol.RespValue,
    ) !void {
        const texts = try protocol.texts(connection.arena.allocator(), words);
        if (texts.len < 3 or !std.ascii.eqlIgnoreCase(texts[1], "ACK")) return;
        const offset = std.fmt.parseInt(i64, texts[2], 10) catch return;
        const has_synced = texts.len >= 5 and std.ascii.eqlIgnoreCase(texts[3], "FACK");
        const synced_offset =
            if (has_synced) std.fmt.parseInt(i64, texts[4], 10) catch return else null;
        try self.turn.take();
        defer self.turn.pass();
        self.repl.noteAcknowledged(connection.outbox, offset, synced_offset);
    }

    /// Before PSYNC a replica says where it listens: REPLCONF listening-port <port>.
    fn notePort(connection: *Connection, words: []const []const u8) void {
        if (words.len < 3 or !std.ascii.eqlIgnoreCase(words[0], "REPLCONF")) return;
        if (!std.ascii.eqlIgnoreCase(words[1], "listening-port")) return;
        connection.replica_port = std.fmt.parseInt(u16, words[2], 10) catch 0;
    }

    /// Run one command of a client and put its reply after those that wait to be sent.
    fn runRequest(
        self: *Server,
        connection: *Connection,
        words: []const protocol.RespValue,
    ) !Next {
        const io = self.io;
        const arena = connection.arena.allocator();
        const outbox = connection.outbox;
        const texts = try protocol.texts(arena, words);
        const info = command_table.findCalled(texts);
        const rule: TurnRule = .of(texts, info);
        // A group has to have room for each command
        if (self.repl.group) |group| {
            if (connection.has_turn and !group.admitsNext()) self.endTurn(connection);
        }
        switch (rule) {
            .shared => {},
            .settled => if (connection.has_turn) self.settle(connection),
            .alone => self.endTurn(connection),
        }
        // The client may only send what the command waits for once it has the replies before
        const may_wait = info != null and info.?.mayWait();
        if (may_wait and connection.unsent_len > 0) self.sendReplies(connection);
        while (true) {
            if (!connection.has_turn) try self.takeTurn();
            connection.has_turn = true;
            // Whoever wants a pause needs the turn for that
            const is_paused = self.isPaused(connection, texts);
            if (!is_paused and !try self.isMoving(connection, texts)) break;
            self.endTurn(connection);
            self.sendReplies(connection);
            if (is_paused) {
                try self.client_registry.awaitPause(changesData(connection, texts));
            } else try self.repl.group.?.awaitMove();
        }
        if (connection.killed or !self.running.load(.monotonic)) return .disconnect;

        const name = texts[0];
        if (info) |command| self.client_registry.noteCommand(connection.id, command.name);
        const is_psync = std.ascii.eqlIgnoreCase(name, "PSYNC");
        var replica_index: ?usize = null;
        if (is_psync) {
            const limit = self.state.config.output_limits.slave;
            try self.repl.addReplica(outbox, connection.replica_port, limit);
            replica_index = self.repl.replicas.items.len - 1;
        }
        notePort(connection, texts);

        const database = self.client_registry.getSelectedDb(connection.id);
        const storage = &self.databases[database];
        self.turn.started_us = clock.awake_us(io);
        // What a group has to say of a change comes with each command, see `holdReplies`
        const is_batched = rule == .shared and self.repl.group == null;
        var is_logged = true;
        var reply = self.runCommand(arena, storage, .{ .array = words }, .{
            .tx = &connection.tx,
            .stream = outbox.stream,
            .replica_index = replica_index,
            .id = connection.id,
        }, if (is_batched) &is_logged else null) catch |err| switch (err) {
            error.Canceled => return error.Canceled,
            error.ClientGone => return .disconnect,
            // It has waited for a key that another group has now
            error.SlotMoved => {
                self.endTurn(connection);
                return .begin_again;
            },
            else => blk: {
                std.log.warn("Command execution error: {any}", .{err});
                break :blk "-ERR Internal server error\r\n";
            },
        };
        if (is_psync and self.repl.keepsReplica(outbox)) {
            connection.is_replica = true;
            self.client_registry.setReplica(connection.id);
        }
        const now_us = clock.awake_us(io);
        connection.active_ms.store(@divFloor(now_us, 1000), .monotonic);
        const elapsed_us: u64 = @intCast(@max(0, now_us - self.turn.started_us));
        const source: timing.Source = .{
            .registry = &self.client_registry,
            .client_id = connection.id,
        };
        const outcome: timing.Outcome = .init(connection.tx.has_run, reply, @intCast(elapsed_us));
        timing.note(storage, source, texts, outcome);
        self.recordStats(storage, words, reply, elapsed_us);
        const has_to_stop = self.shutdown_state.isRequested() and self.running.load(.monotonic);
        if (has_to_stop) self.performShutdown() catch {
            reply = "-ERR Errors trying to SHUTDOWN. Check logs.\r\n";
        };
        // HELLO has changed it before its own reply
        if (self.client_registry.getProtocol(connection.id) == .RESP3) {
            reply = try resp3_nulls.convert(arena, reply);
        }
        // What a client listens to is told with a message and not with a reply
        const is_message = std.ascii.endsWithIgnoreCase(name, "subscribe") and reply[0] != '-';
        if (self.client_registry.endReply(connection.id) and !is_message) reply = "";
        // A long one is not copied once more
        if (is_batched and (!is_logged or reply.len <= batched_len_max)) {
            try connection.batch.add(reply, !is_logged);
        } else {
            self.settle(connection);
            if (!is_psync and !self.holdReplies(connection, texts)) return .disconnect;
            outbox.append(reply, .none);
            connection.unsent_len += reply.len;
        }
        const goes_on = connection.tx.active or std.ascii.eqlIgnoreCase(name, "client");
        if (!goes_on) self.state.tracking.endCommand(connection.id);

        // REPLICAOF may have named a primary
        replica_link.start(self);
        if (self.hasMessages()) {
            self.settle(connection);
            self.deliver(connection);
        }
        var first_data: ?repl_mod.FirstData = null;
        if (is_psync) std.mem.swap(?repl_mod.FirstData, &first_data, &self.repl.first_data);
        if (rule == .alone or !self.turn.keep(now_us)) self.endTurn(connection);
        if (first_data) |*data| {
            defer data.deinit();
            self.sendFirstData(connection, data) catch |err| {
                if (err == error.Canceled) return error.Canceled;
                std.log.warn("Replication: a replica did not get its data: {t}", .{err});
                return .disconnect;
            };
        }
        const is_quit = std.ascii.eqlIgnoreCase(name, "QUIT");
        const is_last = is_quit or connection.killed;
        return if (is_last or !self.running.load(.monotonic)) .disconnect else .read_on;
    }

    /// Whoever calls this must not have the turn: others go on while the data is read.
    fn sendFirstData(self: *Server, connection: *Connection, data: *repl_mod.FirstData) !void {
        assert(!connection.has_turn and data.outbox == connection.outbox);
        try data.read();
        // Among the data there may be replies from before that wait for the disk
        const sync_end = connection.sync_end;
        connection.sync_end = 0;
        if (sync_end > 0 and !self.syncChanges(sync_end)) return error.SyncFailed;
        try self.turn.take();
        defer self.turn.pass();
        try self.repl.finishSync(data);
        std.log.info("Replication: {d} bytes of data on their way to a replica", .{data.copy.len});
    }

    /// Take the turn for a command of a client.
    fn takeTurn(self: *Server) std.Io.Cancelable!void {
        while (true) {
            try self.turn.takeOrBorrow();
            const group = self.repl.group orelse return;
            if (group.admits()) return;
            self.turn.pass();
            try group.awaitRoom();
        }
    }

    /// Whether CLIENT PAUSE holds a command back.
    fn isPaused(self: *Server, connection: *Connection, words: []const []const u8) bool {
        if (!self.client_registry.isPaused(true)) return false;
        return self.client_registry.isPaused(changesData(connection, words));
    }

    /// Whether the slot of a command is about to move to another group of the cluster. A script can
    /// name keys that nobody knows before, so all of them wait.
    fn isMoving(self: *Server, connection: *Connection, words: []const []const u8) !bool {
        const group = self.repl.group orelse return false;
        const migration = group.migration orelse return false;
        if (!migration.holds) return false;
        const eql = std.ascii.eqlIgnoreCase;
        if (connection.tx.active) {
            return eql(words[0], "EXEC") and migration.holdsBack(connection.tx.slots);
        }
        if (std.ascii.startsWithIgnoreCase(words[0], "eval")) return true;
        if (std.ascii.startsWithIgnoreCase(words[0], "fcall")) return true;
        return migration.holdsBack(try Slots.of(connection.arena.allocator(), words));
    }

    /// Whoever listens to a shard channel in these slots has to go to another group for that.
    pub fn endShardChannels(self: *Server, slots: *const SlotSet) void {
        const names = self.pubsub.allNames(.shard);
        var index = names.len;
        while (index > 0) {
            index -= 1;
            const name = self.pubsub.allNames(.shard)[index];
            if (!slots.isSet(keySlot(name))) continue;
            self.pubsub.endShardChannel(name) catch {
                std.log.warn("no memory to say that shard channels have moved", .{});
            };
        }
    }

    fn changesData(connection: *const Connection, words: []const []const u8) bool {
        if (std.ascii.eqlIgnoreCase(words[0], "exec")) return connection.tx.may_write;
        return write_commands.mayReplicate(words);
    }

    /// Whether there is anything to `deliver`.
    fn hasMessages(self: *Server) bool {
        return self.pubsub.receivers.items.len > 0 or self.pubsub.outgoing.count > 0 or
            self.client_registry.hasMessages() or self.state.tracking.hasNews();
    }

    /// Send what a command has caused for other clients than the one that it came from: published
    /// messages, keys that they have to forget, and commands that they monitor. `source` may get
    /// some as well. They follow the reply to its command, and go with that.
    pub fn deliver(self: *Server, source: ?*Connection) void {
        const outgoing = &self.pubsub.outgoing;
        if (outgoing.count > 0) if (self.repl.group) |group| group.messages.send(group, outgoing);
        while (self.pubsub.takeReceiver()) |id| {
            defer self.pubsub.drain(id);
            const target = self.connections.get(id) orelse continue;
            self.push(source, target, &.{self.pubsub.messages(id)});
        }
        while (self.client_registry.takePushTarget()) |id| {
            const messages = self.client_registry.takePushes(id) orelse continue;
            const gpa = self.client_registry.allocator;
            defer gpa.free(messages);
            defer for (messages) |message| gpa.free(message);
            const target = self.connections.get(id) orelse continue;
            self.push(source, target, messages);
        }
        if (self.state.tracking.hasNews()) self.deliverNews(source) catch |err| {
            std.log.warn("Could not tell clients which keys have changed yet: {t}", .{err});
        };
        while (self.client_registry.takeKilledClient()) |id| {
            const target = self.connections.get(id) orelse continue;
            target.killed = true;
            // Whoever ends itself still gets the reply
            if (target == source) continue;
            target.outbox.disconnect();
            self.turn.checkClient(id);
        }
    }

    /// Tell clients which of the keys that they have copies of have changed.
    fn deliverNews(self: *Server, source: ?*Connection) !void {
        var arena_state = std.heap.ArenaAllocator.init(self.allocator);
        defer arena_state.deinit();
        const arena = arena_state.allocator();
        for (try client_mod.takeNews(arena, self.state, &self.client_registry)) |news| {
            const target = self.connections.get(news.to) orelse continue;
            self.push(source, target, &.{news.bytes});
        }
    }

    fn push(
        self: *Server,
        source: ?*Connection,
        target: *Connection,
        messages: []const []const u8,
    ) void {
        // It would take this for a command of its primary
        if (target.is_replica) return;
        const outbox = target.outbox;
        // A client that does not read what others send it must not use up the memory
        const limit = self.state.config.output_limits.pubsub;
        for (messages) |message| outbox.append(message, limit);
        if (target != source) outbox.flush();
    }

    /// Count a command that has come, for INFO and CLUSTER SLOT-STATS.
    fn recordStats(
        self: *Server,
        storage: *Storage,
        words: []const protocol.RespValue,
        reply: []const u8,
        elapsed_us: u64,
    ) void {
        const name = words[0].bulk_string;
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
    }

    /// The connection that a command came from.
    const CommandSource = struct {
        tx: *commands.TxState,
        stream: std.Io.net.Stream,
        replica_index: ?usize,
        id: u64,
    };

    /// Run a command of a client. What it has changed is in the append-only file when this
    /// returns, so a client never gets a reply for a change that would not survive a restart.
    /// With `is_logged` this only says there whether it is, and `settle` has to follow.
    fn runCommand(
        self: *Server,
        arena: std.mem.Allocator,
        storage: *Storage,
        cmd: protocol.RespValue,
        source: CommandSource,
        is_logged: ?*bool,
    ) ![]const u8 {
        // A stopping server may interrupt a command that waits (see `CommandTurn`), but no other:
        // a file write that is cut short would lose data
        const protection = self.io.swapCancelProtection(.blocked);
        defer _ = self.io.swapCancelProtection(protection);
        // A script that lends the turn is not done yet: all that concerns the data waits for it
        const is_lent = self.turn.isLent();
        if (!is_lent) {
            // If the log could not be written before, it may be possible now
            if (self.aof) |aof| if (aof.failing) aof.commit(self.databases) catch {};
            self.turn.startCommand(.{ .id = source.id, .stream = source.stream });
            const is_replica = self.repl.role == .replica;
            self.turn.keeps_expired = is_replica or self.client_registry.isPaused(true);
        }
        const change_count = if (self.aof) |aof| aof.change_count else 0;
        const result = commands.executeCommand(
            arena,
            storage,
            cmd,
            self.aof,
            &self.pubsub,
            source.id,
            source.tx,
            &self.repl,
            self.config.port,
            source.stream,
            source.replica_index,
            &self.client_registry,
            source.id,
            &self.state.scripts,
            &self.shutdown_state,
            self.databases,
            self.num_databases,
        );
        // SHUTDOWN NOSAVE has ended a script halfway, which must not count
        if (is_lent or !self.running.load(.monotonic)) return result;
        // Also after an error: a script may have changed data before it failed
        if (self.repl.group) |group| {
            group.recordTurn() catch return error.ClientGone;
            return result;
        }
        const aof = self.aof orelse return result;
        if (is_logged) |place| {
            place.* = aof.change_count == change_count;
            return result;
        }
        const has_changed = aof.dirty;
        if (has_changed or aof.hasQueued()) aof.commit(self.databases) catch {
            if (has_changed) return aof_failing_reply;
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
        const info = command_table.find(cmd_name) orelse return;
        const key_index: usize = @intCast(@max(info.first_key, 0));
        if (key_index == 0 or key_index >= array.len) return;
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

    /// How often to look for keys that have expired.
    const clean_interval_ms = 100;
    /// How long to wait after a snapshot for the log has failed, unless a client asks for one.
    const rewrite_pause_us = 60_000_000;

    /// How long to look for them before clients get the turn, and how often then to take it again
    /// if there are many.
    const clean_turn_us = 1000;
    const clean_turns_max = 25;

    /// End the connections of clients that have done nothing for so long that `timeout` is over.
    /// Those who wait or listen stay.
    fn dropIdleClients(self: *Server) void {
        const idle_max_s = self.state.config.idle_max_s;
        // A client whose command CLIENT PAUSE holds back is not idle either
        if (idle_max_s == 0 or self.client_registry.isPaused(true)) return;
        const now_ms = clock.awake_ms(self.io);
        var connections = self.connections.valueIterator();
        while (connections.next()) |entry| {
            const connection = entry.*;
            const idle_ms = now_ms - connection.active_ms.load(.monotonic);
            if (@divFloor(idle_ms, 1000) <= idle_max_s) continue;
            if (connection.is_replica or connection.killed) continue;
            if (self.turn.isWaiting(connection.id) or connection.outbox.backlogLen() > 0) continue;
            if (self.client_registry.onlyReceives(connection.id)) continue;
            std.log.info("Disconnected a client that did nothing for {d} ms", .{idle_ms});
            connection.killed = true;
            connection.outbox.disconnect();
        }
    }

    fn tendReplicas(self: *Server) void {
        const now_ms = clock.awake_ms(self.io);
        const config = self.state.config;
        const alone_max_ms = config.count("repl-backlog-ttl") *| 1000;
        self.repl.tendBacklog(config.count("repl-backlog-size"), now_ms, alone_max_ms);
        if (self.repl.replicas.items.len == 0) return;
        const timeout_s = self.state.config.count("repl-timeout");
        self.repl.dropSilentReplicas(now_ms, timeout_s *| 1000);
        const period_s = self.state.config.count("repl-ping-replica-period");
        self.repl.pingReplicas(now_ms, period_s *| 1000);
    }

    /// Remove keys that have expired, and keys for which there is no room, as long as the server
    /// runs. Has a task of its own.
    fn removeExpired(self: *Server) void {
        var cleaner: Cleaner = .{};
        while (true) {
            self.io.sleep(.fromMilliseconds(clean_interval_ms), .awake) catch return;
            {
                self.turn.take() catch return;
                defer self.turn.pass();
                self.tendReplicas();
                self.dropIdleClients();
            }
            for (0..clean_turns_max) |_| {
                self.turn.take() catch return;
                defer self.turn.pass();
                if (!self.removeSomeExpired(&cleaner)) break;
            }
        }
    }

    /// Returns whether there are probably more. Whoever calls this has the turn.
    fn removeSomeExpired(self: *Server, cleaner: *Cleaner) bool {
        self.state.memory.notePeak();
        // Nothing may change while CLIENT PAUSE holds back what writes
        if (self.client_registry.isPaused(true) or !self.state.active_expire_enabled) return false;
        if (self.repl.group) |group| if (!group.admits()) return false;
        self.turn.startCommand(null);
        const is_primary = self.repl.role == .primary;
        // What the primary did to a key before it expired may be still on the way to a replica
        const until_ms =
            if (is_primary) self.turn.clock.stopped_ms.? else self.repl.applied_until_ms;
        self.turn.clock.stopped_ms = until_ms orelse return false;

        const start_us = clock.awake_us(self.io);
        var removed_count: u32 = 0;
        const is_end = while (clock.awake_us(self.io) - start_us < clean_turn_us) {
            const step = cleaner.step(self.databases);
            removed_count += step.removed_count;
            if (step.is_end) break true;
        } else false;
        if (removed_count > 0) self.state.latency_monitor.note(
            .@"expire-cycle",
            clock.unix_s(self.io),
            @intCast(@max(0, clock.awake_us(self.io) - start_us)),
            self.state.config.time_limits.latency_ms,
        );
        if (is_primary) self.tellOfExpired();
        const room = memory_limit.makeRoom(self.databases, self.aof, &self.repl);
        // It has logged the reason, and will undo this
        if (self.repl.group) |group| group.recordTurn() catch {};
        self.deliver(null);
        return room == .shrinking or (removed_count > 0 and !is_end);
    }

    /// Tell replicas until when they have all commands, so that they remove keys that have expired
    /// as well. They need not know of it if none has.
    fn tellOfExpired(self: *Server) void {
        const count = self.state.expired_keys.load(.monotonic);
        if (count == self.expired_told_count or !self.repl.passesOn()) return;
        self.expired_told_count = count;
        self.repl.propagateTime(self.turn.clock.stopped_ms.?);
    }

    /// Subscriber ID of the link to the primary, which never subscribes. Clients count from 1.
    const primary_subscriber_id = 0;

    /// Run a command that has already run once, on the primary or before a restart. The link has a
    /// client ID from `registerPrimaryLink`.
    pub fn applyCommand(
        self: *Server,
        arena: std.mem.Allocator,
        cmd: protocol.RespValue,
        tx: *commands.TxState,
        client_id: u64,
        time: RunTime,
    ) ![]const u8 {
        try self.turn.take();
        defer self.turn.pass();
        return self.applyInTurn(arena, cmd, tx, client_id, time);
    }

    /// When a command ran that is applied.
    pub const RunTime = union(enum) {
        now,
        ms: i64,
        /// Nobody says so. What has expired meanwhile may have been there for the command.
        unknown,
    };

    /// `applyCommand` for whoever has the turn.
    pub fn applyInTurn(
        self: *Server,
        arena: std.mem.Allocator,
        cmd: protocol.RespValue,
        tx: *commands.TxState,
        client_id: u64,
        time: RunTime,
    ) ![]const u8 {
        defer self.endApplied();
        return self.applyOne(arena, cmd, tx, client_id, time);
    }

    /// Bring what `applyOne` has done to the log and to whoever listens.
    pub fn endApplied(self: *Server) void {
        const protection = self.io.swapCancelProtection(.blocked);
        defer _ = self.io.swapCancelProtection(protection);
        // It logs a failure, and the next call tries again
        if (self.repl.group == null) if (self.aof) |log| log.commit(self.databases) catch {};
        self.deliver(null);
    }

    /// `applyInTurn` for one of several commands. `endApplied` has to follow the last one, before
    /// the turn ends.
    pub fn applyOne(
        self: *Server,
        arena: std.mem.Allocator,
        cmd: protocol.RespValue,
        tx: *commands.TxState,
        client_id: u64,
        time: RunTime,
    ) ![]const u8 {
        // The log of a group is where it comes from
        const aof = if (self.repl.group == null) self.aof else null;
        // A command that has started is applied as a whole
        const protection = self.io.swapCancelProtection(.blocked);
        defer _ = self.io.swapCancelProtection(protection);

        // If it is one that waits, it does not here: it was recorded when it had ended
        self.turn.startCommand(null);
        switch (time) {
            .now => {},
            .ms => |time_ms| self.turn.clock.stopped_ms = time_ms,
            .unknown => self.turn.clock.keeps_expired = true,
        }
        return commands.executeCommand(
            arena,
            &self.databases[self.client_registry.getSelectedDb(client_id)],
            cmd,
            aof,
            &self.pubsub,
            primary_subscriber_id,
            tx,
            null, // Neither read-only nor passed on
            self.config.port,
            null,
            null,
            &self.client_registry,
            client_id,
            &self.state.scripts,
            null,
            self.databases,
            self.num_databases,
        );
    }
};

test "Server.init allocates the configured database count and deinit frees it" {
    const server = try Server.init(std.testing.allocator, std.testing.io, .{});
    defer server.deinit();

    try std.testing.expectEqual(@as(u16, 16), server.num_databases);
    try std.testing.expectEqual(@as(usize, 16), server.databases.len);
}

// Note: connection-handling tests (startUntil/serveStream) require integration testing with actual
// TCP connections: see tests/test_connections.zig. Unit tests are provided for the individual
// components (parser, writer, storage, commands) and the pure/testable pieces above.
