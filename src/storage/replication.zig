const std = @import("std");
const assert = std.debug.assert;
const persistence_mod = @import("persistence.zig");
const memory_mod = @import("memory.zig");
const stream_io = @import("../network/stream_io.zig");
const CommandTurn = @import("command_turn.zig").CommandTurn;
const Outbox = @import("../network/outbox.zig").Outbox;

const Persistence = persistence_mod.Persistence;
const Storage = memory_mod.Storage;

// ── Constants ────────────────────────────────────────────────────────────────

/// Length of a Redis replication ID (40 hex characters)
pub const REPLID_LEN: usize = 40;

/// Bytes used for initial "empty" RDB sent to replicas (Zoltraak custom magic)
const RDB_MAGIC = "ZOLTRAAK";
const RDB_VERSION: u8 = 1;
const RDB_TYPE_EOF: u8 = 0xFF;

// ── Types ────────────────────────────────────────────────────────────────────

/// Server role in a replication topology.
pub const Role = enum {
    primary,
    replica,
};

/// Connection state of a connected replica.
const ReplicaState = enum {
    /// Performing PING / REPLCONF / PSYNC handshake
    handshake,
    /// Receiving full RDB data
    rdb_transfer,
    /// Fully synchronised; receiving command stream
    online,
};

/// Coordinated failover state (master-side).
pub const FailoverState = enum {
    /// No ongoing coordinated failover
    no_failover,
    /// Master waiting for replica to catch up
    waiting_for_sync,
    /// Master has demoted itself, attempting to hand off ownership
    failover_in_progress,

    pub fn toString(self: FailoverState) []const u8 {
        return switch (self) {
            .no_failover => "no-failover",
            .waiting_for_sync => "waiting-for-sync",
            .failover_in_progress => "failover-in-progress",
        };
    }
};

/// Information about a connected replica (primary-side view).
pub const ReplicaInfo = struct {
    /// TCP stream to the replica
    stream: std.Io.net.Stream,
    /// What goes to the replica. It owns `stream`. Null only in tests that send nothing.
    outbox: ?*Outbox = null,
    /// How many bytes may wait to be sent, the snapshot not counted. Null for any number.
    backlog_max: ?u64 = null,
    /// How long the snapshot was that the replica got when it connected
    snapshot_len: u64 = 0,
    /// Port the replica told us via REPLCONF listening-port
    port: u16,
    /// Bytes the replica has acknowledged
    repl_offset: i64,
    /// Current handshake / sync state
    state: ReplicaState,
};

/// Central replication state shared across all connections.
///
/// On the primary: tracks connected replicas and the current offset.
/// On the replica: holds the connection back to the primary.
pub const ReplicationState = struct {
    allocator: std.mem.Allocator,
    io: std.Io,

    /// This instance's role (primary or replica)
    role: Role,

    /// 40-character hex replication ID (primary generates it; replica stores primary's)
    replid: [REPLID_LEN]u8,

    /// Bytes propagated to replicas so far (primary) or received (replica)
    repl_offset: i64,

    /// List of connected replica connections (primary-side only)
    replicas: std.ArrayList(ReplicaInfo),

    /// Primary host string (owned slice, null when role == .primary)
    primary_host: ?[]u8,

    /// Primary port (0 when role == .primary)
    primary_port: u16,

    /// TCP stream to primary (replica-side only)
    primary_stream: ?std.Io.net.Stream,

    /// Task that applies what arrives on `primary_stream` (replica-side only)
    follower: ?std.Io.Future(void) = null,

    /// Database that the replicas have selected; null when they still have to be told
    /// (primary-side only)
    propagated_db: ?u16 = null,

    /// Time of the last command that the replicas have got; null when they still have to be told
    /// (primary-side only)
    propagated_time_ms: ?i64 = null,

    /// All commands that the primary ran before this time have run here too. Null until it has
    /// told one (replica-side only)
    applied_until_ms: ?i64 = null,

    /// Whether the replica-to-primary link is healthy
    primary_link_up: bool,

    /// Where WAIT lets other clients run their commands. Null outside a server.
    turn: ?*CommandTurn = null,

    /// Current failover state (primary-side only)
    failover_state: FailoverState,

    /// Target replica for failover (host:port), null if none
    failover_target_host: ?[]u8,
    failover_target_port: u16,

    /// Timeout for failover operation in milliseconds
    failover_timeout_ms: u64,

    /// Start time of failover operation (for timeout tracking)
    failover_start_ms: i64,

    // ── Initialisation ────────────────────────────────────────────────────

    /// Create a new ReplicationState as a primary (generates a random replid).
    pub fn initPrimary(allocator: std.mem.Allocator, io: std.Io) !ReplicationState {
        var state = ReplicationState{
            .allocator = allocator,
            .io = io,
            .role = .primary,
            .replid = undefined,
            .repl_offset = 0,
            .replicas = std.ArrayList(ReplicaInfo).empty,
            .primary_host = null,
            .primary_port = 0,
            .primary_stream = null,
            .primary_link_up = false,
            .failover_state = .no_failover,
            .failover_target_host = null,
            .failover_target_port = 0,
            .failover_timeout_ms = 0,
            .failover_start_ms = 0,
        };
        generateReplid(io, &state.replid);
        return state;
    }

    /// Create a new ReplicationState as a replica targeting the given primary.
    /// `host` is duplicated into the allocator; caller need not keep the original alive.
    pub fn initReplica(
        allocator: std.mem.Allocator,
        io: std.Io,
        host: []const u8,
        port: u16,
    ) !ReplicationState {
        var state = ReplicationState{
            .allocator = allocator,
            .io = io,
            .role = .replica,
            .replid = undefined,
            .repl_offset = -1,
            .replicas = std.ArrayList(ReplicaInfo).empty,
            .primary_host = try allocator.dupe(u8, host),
            .primary_port = port,
            .primary_stream = null,
            .primary_link_up = false,
            .failover_state = .no_failover,
            .failover_target_host = null,
            .failover_target_port = 0,
            .failover_timeout_ms = 0,
            .failover_start_ms = 0,
        };
        // replid will be set from the primary's FULLRESYNC response
        @memset(&state.replid, '0');
        return state;
    }

    /// Free all owned memory.
    pub fn deinit(self: *ReplicationState) void {
        for (self.replicas.items) |replica| if (replica.outbox) |outbox| outbox.destroy();
        self.replicas.deinit(self.allocator);

        self.disconnectPrimary();

        // Free heap strings
        if (self.primary_host) |h| {
            self.allocator.free(h);
        }
        if (self.failover_target_host) |h| {
            self.allocator.free(h);
        }
    }

    // ── Primary helpers ───────────────────────────────────────────────────

    /// Register a newly connected replica. Once it has synced, `outbox` belongs to this, which
    /// destroys it when the replica is gone (see `keepsReplica`).
    pub fn addReplica(self: *ReplicationState, outbox: *Outbox, backlog_max: ?u64) !void {
        try self.replicas.append(self.allocator, ReplicaInfo{
            .stream = outbox.stream,
            .outbox = outbox,
            .backlog_max = backlog_max,
            .port = 0,
            .repl_offset = 0,
            .state = .handshake,
        });
    }

    /// Decide who owns `outbox` after PSYNC: this if the replica has synced, and then it returns
    /// true. Otherwise the caller still does, and the replica is forgotten.
    pub fn keepsReplica(self: *ReplicationState, outbox: *Outbox) bool {
        for (self.replicas.items, 0..) |replica, i| {
            if (replica.outbox != outbox) continue;
            if (replica.state == .online) return true;
            _ = self.replicas.swapRemove(i);
            return false;
        }
        return false;
    }

    /// Mark a replica as fully synced: from now on it gets every write command. Its own link
    /// starts at database 0, so the next command has to say which database it is for, and when it
    /// ran.
    pub fn setReplicaOnline(self: *ReplicationState, replica_idx: usize) void {
        self.replicas.items[replica_idx].state = .online;
        self.propagated_db = null;
        self.propagated_time_ms = null;
    }

    /// Force a new random replication ID, discarding the current one.
    /// Used by DEBUG CHANGE-REPL-ID to simulate what happens after a failover:
    /// any replica still offering the old replid must perform a full resync.
    pub fn regenerateReplid(self: *ReplicationState) void {
        generateReplid(self.io, &self.replid);
    }

    /// Propagate a write command for database `db`, as raw RESP bytes, to all online replicas.
    /// It ran at `time_ms`, and has to run at that time there as well to have the same result.
    /// A replica that is gone, or does not keep up at all, is dropped with a warning.
    /// Also increments `repl_offset` by the bytes sent.
    pub fn propagate(self: *ReplicationState, db: u16, time_ms: i64, data: []const u8) void {
        if (self.role != .primary) return;
        self.propagateTime(time_ms);

        if (self.propagated_db != db) {
            var select_buf: [64]u8 = undefined;
            const select = std.fmt.bufPrint(
                &select_buf,
                "*2\r\n$6\r\nSELECT\r\n${d}\r\n{d}\r\n",
                .{ digitCount(db), db },
            ) catch |err| switch (err) {
                error.NoSpaceLeft => @panic("select_buf holds any database number"),
            };
            self.sendToReplicas(select);
            self.propagated_db = db;
        }
        self.sendToReplicas(data);
    }

    /// Tell the replicas what time it is for the commands that follow. They have had all commands
    /// before that time then, so what has expired by it is of no use to them any more.
    pub fn propagateTime(self: *ReplicationState, time_ms: i64) void {
        assert(self.role == .primary);
        if (self.propagated_time_ms != time_ms) {
            var time_buf: [96]u8 = undefined;
            const time = std.fmt.bufPrint(
                &time_buf,
                "*3\r\n$8\r\nREPLCONF\r\n$4\r\nTIME\r\n${d}\r\n{d}\r\n",
                .{ std.fmt.count("{d}", .{time_ms}), time_ms },
            ) catch |err| switch (err) {
                error.NoSpaceLeft => @panic("time_buf holds any time"),
            };
            self.sendToReplicas(time);
            self.propagated_time_ms = time_ms;
        }
    }

    /// How much there is that the replicas have yet to get.
    pub fn waitingBytes(self: *const ReplicationState) u64 {
        var sum: u64 = 0;
        for (self.replicas.items) |replica| if (replica.outbox) |outbox| {
            sum += outbox.backlogLen();
        };
        return sum;
    }

    fn sendToReplicas(self: *ReplicationState, data: []const u8) void {
        self.repl_offset += @intCast(data.len);

        var i: usize = 0;
        while (i < self.replicas.items.len) {
            const replica = &self.replicas.items[i];
            if (replica.state != .online) {
                i += 1;
                continue;
            }
            const outbox = replica.outbox.?;
            const max = replica.backlog_max;
            outbox.append(data, if (max) |len| len +| replica.snapshot_len else null);
            outbox.flush();
            if (outbox.isBroken()) {
                std.log.warn("Replication: lost a replica", .{});
                outbox.destroy();
                _ = self.replicas.swapRemove(i);
                continue;
            }
            i += 1;
        }
    }

    /// Send a snapshot of all databases to a replica. The commands that `propagate` gets from now
    /// on follow it.
    ///
    /// Protocol: `+FULLRESYNC <replid> <offset>\r\n$<len>\r\n<rdb_bytes>` (no trailing \r\n
    /// after RDB body).
    pub fn sendSnapshot(
        self: *ReplicationState,
        replica_idx: usize,
        databases: []Storage,
    ) !void {
        const replica = &self.replicas.items[replica_idx];
        const outbox = replica.outbox.?;
        // Build RDB in memory
        const rdb = try Persistence.saveToBytes(databases, std.heap.page_allocator);
        defer std.heap.page_allocator.free(rdb);

        var header_buf: [128]u8 = undefined;
        const header = try std.fmt.bufPrint(
            &header_buf,
            "+FULLRESYNC {s} {d}\r\n${d}\r\n",
            .{ self.replid, self.repl_offset, rdb.len },
        );
        outbox.append(header, null);
        outbox.append(rdb, null);
        outbox.flush();
        replica.snapshot_len = rdb.len;
    }

    // ── Replica helpers ───────────────────────────────────────────────────

    /// End the task that applies the commands of the primary. It has to be gone before anyone
    /// closes the stream or the databases that it works on.
    pub fn stopFollowing(self: *ReplicationState) void {
        if (self.follower) |*follower| follower.cancel(self.io);
        self.follower = null;
    }

    /// Drop the link to the primary, if there is one.
    pub fn disconnectPrimary(self: *ReplicationState) void {
        self.stopFollowing();
        if (self.primary_stream) |stream| stream.close(self.io);
        self.primary_stream = null;
        self.primary_link_up = false;
    }

    /// Perform the full replica handshake with the primary and load the
    /// initial RDB snapshot, which replaces everything in `databases`.
    ///
    /// Steps:
    ///   1. TCP connect
    ///   2. PING -> +PONG
    ///   3. REPLCONF listening-port <my_port> -> +OK
    ///   4. REPLCONF capa eof capa psync2 -> +OK
    ///   5. PSYNC ? -1 -> +FULLRESYNC <replid> <offset>
    ///   6. Receive $<len>\r\n<rdb_body>
    ///   7. Load RDB into the databases
    pub fn connectToPrimary(
        self: *ReplicationState,
        databases: []Storage,
        my_port: u16,
    ) !void {
        const host = self.primary_host orelse return error.NoPrimaryConfigured;
        const io = self.io;

        // 1. TCP connect
        const address = try std.Io.net.IpAddress.parseIp4(host, self.primary_port);
        const stream = try address.connect(io, .{ .mode = .stream });
        errdefer stream.close(io);

        var read_buf: [4096]u8 = undefined;

        // 2. PING
        try stream_io.write_all(io, stream, "*1\r\n$4\r\nPING\r\n");
        const pong_len = try stream_io.read_some(io, stream, &read_buf);
        if (pong_len == 0) return error.PrimaryClosedConnection;
        const pong = read_buf[0..pong_len];
        if (!std.mem.startsWith(u8, pong, "+PONG")) {
            std.log.warn("Replication: expected +PONG from primary, got: {s}", .{pong});
            return error.HandshakeFailed;
        }

        // 3. REPLCONF listening-port
        var cmd_buf: [256]u8 = undefined;
        const replconf_port = try std.fmt.bufPrint(
            &cmd_buf,
            "*3\r\n$8\r\nREPLCONF\r\n$14\r\nlistening-port\r\n${d}\r\n{d}\r\n",
            .{ digitCount(my_port), my_port },
        );
        try stream_io.write_all(io, stream, replconf_port);
        const ok1_len = try stream_io.read_some(io, stream, &read_buf);
        if (ok1_len == 0) return error.PrimaryClosedConnection;
        if (!std.mem.startsWith(u8, read_buf[0..ok1_len], "+OK")) {
            return error.HandshakeFailed;
        }

        // 4. REPLCONF capa eof capa psync2
        const replconf_capa =
            "*5\r\n$8\r\nREPLCONF\r\n$4\r\ncapa\r\n$3\r\neof\r\n$4\r\ncapa\r\n$6\r\npsync2\r\n";
        try stream_io.write_all(io, stream, replconf_capa);
        const ok2_len = try stream_io.read_some(io, stream, &read_buf);
        if (ok2_len == 0) return error.PrimaryClosedConnection;
        if (!std.mem.startsWith(u8, read_buf[0..ok2_len], "+OK")) {
            return error.HandshakeFailed;
        }

        // 5. PSYNC ? -1  (request full sync)
        try stream_io.write_all(io, stream, "*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n");

        // Read FULLRESYNC response (may be multi-line; read until we find \r\n)
        const fr_len = try readLine(io, stream, &read_buf);
        const fr = read_buf[0..fr_len];
        if (!std.mem.startsWith(u8, fr, "+FULLRESYNC ")) {
            std.log.warn("Replication: expected +FULLRESYNC, got: {s}", .{fr});
            return error.HandshakeFailed;
        }
        // Parse replid from "+FULLRESYNC <replid> <offset>\r\n"
        const after_prefix = fr["+FULLRESYNC ".len..];
        if (after_prefix.len >= REPLID_LEN) {
            @memcpy(&self.replid, after_prefix[0..REPLID_LEN]);
        }
        const offset_start = std.mem.findScalarLast(u8, fr, ' ').? + 1;
        const offset_text = std.mem.trimEnd(u8, fr[offset_start..], "\r\n");
        const offset = try std.fmt.parseInt(i64, offset_text, 10);

        // 6. Receive RDB: $<len>\r\n<body>
        const rdb_header_len = try readLine(io, stream, &read_buf);
        const rdb_header = read_buf[0..rdb_header_len];
        if (rdb_header.len < 2 or rdb_header[0] != '$') {
            return error.HandshakeFailed;
        }
        const rdb_size_str = std.mem.trimEnd(u8, rdb_header[1..], "\r\n");
        const rdb_size = try std.fmt.parseInt(usize, rdb_size_str, 10);

        // Read exactly rdb_size bytes
        const rdb_data = try std.heap.page_allocator.alloc(u8, rdb_size);
        defer std.heap.page_allocator.free(rdb_data);
        var rdb_received: usize = 0;
        while (rdb_received < rdb_size) {
            const n = try stream_io.read_some(io, stream, rdb_data[rdb_received..]);
            if (n == 0) return error.PrimaryClosedConnection;
            rdb_received += n;
        }

        // 7. Load RDB into the databases
        for (databases) |*storage| storage.destroyAll(.now);
        _ = try Persistence.loadFromBytes(databases, rdb_data);
        databases[0].server.tracking.everythingChanged();
        if (databases[0].turn) |turn| turn.everythingChanged();

        self.primary_stream = stream;
        self.primary_link_up = true;
        self.applied_until_ms = null;
        self.repl_offset = offset;

        std.log.info("Replication: connected to primary {s}:{d}, RDB loaded ({d} bytes)", .{
            host, self.primary_port, rdb_size,
        });
    }
};

// ── Internal helpers ──────────────────────────────────────────────────────────

/// Generate a 40-character lowercase hex replication ID using random bytes.
fn generateReplid(io: std.Io, out: *[REPLID_LEN]u8) void {
    var raw: [20]u8 = undefined;
    io.random(&raw);
    const hex_chars = "0123456789abcdef";
    for (raw, 0..) |byte, i| {
        out[i * 2] = hex_chars[byte >> 4];
        out[i * 2 + 1] = hex_chars[byte & 0xF];
    }
}

/// Return the number of decimal digits in `n` (minimum 1).
fn digitCount(n: u16) usize {
    if (n == 0) return 1;
    var count: usize = 0;
    var v = n;
    while (v > 0) : (v /= 10) count += 1;
    return count;
}

/// Read bytes from `stream` until `\n` is found or `buf` is full.
/// Returns the number of bytes read (including the newline).
fn readLine(io: std.Io, stream: std.Io.net.Stream, buf: []u8) !usize {
    var total: usize = 0;
    while (total < buf.len) {
        const n = try stream_io.read_some(io, stream, buf[total .. total + 1]);
        if (n == 0) return error.EndOfStream;
        total += n;
        if (buf[total - 1] == '\n') break;
    }
    return total;
}

// ── Embedded unit tests ───────────────────────────────────────────────────────

test "replication - generateReplid produces 40 hex chars" {
    var replid: [REPLID_LEN]u8 = undefined;
    generateReplid(std.testing.io, &replid);

    try std.testing.expectEqual(@as(usize, 40), replid.len);
    for (replid) |c| {
        const valid = (c >= '0' and c <= '9') or (c >= 'a' and c <= 'f');
        try std.testing.expect(valid);
    }
}

test "replication - two replids are different" {
    var a: [REPLID_LEN]u8 = undefined;
    var b: [REPLID_LEN]u8 = undefined;
    generateReplid(std.testing.io, &a);
    generateReplid(std.testing.io, &b);
    // Extremely unlikely to collide for 40 random hex chars (160 bits)
    try std.testing.expect(!std.mem.eql(u8, &a, &b));
}

test "replication - digitCount" {
    try std.testing.expectEqual(@as(usize, 1), digitCount(0));
    try std.testing.expectEqual(@as(usize, 1), digitCount(9));
    try std.testing.expectEqual(@as(usize, 2), digitCount(10));
    try std.testing.expectEqual(@as(usize, 4), digitCount(6380));
    try std.testing.expectEqual(@as(usize, 5), digitCount(65535));
}

test "replication - initPrimary sets role and valid replid" {
    const allocator = std.testing.allocator;
    var state = try ReplicationState.initPrimary(allocator, std.testing.io);
    defer state.deinit();

    try std.testing.expectEqual(Role.primary, state.role);
    try std.testing.expectEqual(@as(i64, 0), state.repl_offset);
    for (state.replid) |c| {
        const valid = (c >= '0' and c <= '9') or (c >= 'a' and c <= 'f');
        try std.testing.expect(valid);
    }
}

test "replication - initReplica sets role and host" {
    const allocator = std.testing.allocator;
    var state = try ReplicationState.initReplica(allocator, std.testing.io, "127.0.0.1", 6379);
    defer state.deinit();

    try std.testing.expectEqual(Role.replica, state.role);
    try std.testing.expectEqualStrings("127.0.0.1", state.primary_host.?);
    try std.testing.expectEqual(@as(u16, 6379), state.primary_port);
}
