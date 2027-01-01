const std = @import("std");
const assert = std.debug.assert;
const Backlog = @import("backlog.zig").Backlog;
const aof_file = @import("aof_file.zig");
const clock = @import("../utils/clock.zig");
const DataCopy = @import("data_copy.zig").DataCopy;
const memory_mod = @import("memory.zig");
const CommandTurn = @import("command_turn.zig").CommandTurn;
const Group = @import("../group.zig").Group;
const Limit = @import("../network/output_limits.zig").Limit;
const Outbox = @import("../network/outbox.zig").Outbox;

const Storage = memory_mod.Storage;

// ── Constants ────────────────────────────────────────────────────────────────

/// Length of a Redis replication ID (40 hex characters)
pub const REPLID_LEN: usize = 40;

// ── Types ────────────────────────────────────────────────────────────────────

/// Server role in a replication topology.
pub const Role = enum {
    primary,
    replica,
};

/// The link of a replica to its primary (see `replica_link.zig`).
pub const LinkState = enum {
    /// There is none. The replica tries again in a moment.
    down,
    connecting,
    /// The data of the primary is on its way.
    syncing,
    up,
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

/// What a replica says of itself with REPLCONF before PSYNC.
pub const Introduction = struct {
    /// Where others reach it, if that is not where its connection comes from. It belongs to that
    /// connection.
    host: []const u8 = "",
    /// Where it listens for clients.
    port: u16 = 0,
    /// Whether it reads everything that a Zoltraak passes on. A Redis gets it in other words.
    is_zoltraak: bool = false,

    /// As in Redis.
    pub const host_len_max = 255;
};

/// Information about a connected replica (primary-side view).
pub const ReplicaInfo = struct {
    /// TCP stream to the replica
    stream: std.Io.net.Stream,
    /// What goes to the replica. It belongs to the task that serves the connection, which calls
    /// `removeReplica` before it destroys it. Null only in tests that send nothing.
    outbox: ?*Outbox = null,
    /// How many bytes may wait to be sent, the snapshot not counted
    limit: Limit = .none,
    /// How long the snapshot was that the replica got when it connected
    snapshot_len: u64 = 0,
    introduction: Introduction,
    /// Bytes the replica has acknowledged
    repl_offset: i64,
    /// Bytes whose changes are on its disk, or -1 if it has not said that yet
    synced_offset: i64 = -1,
    /// When it has done so last. Null until then: replicas of older versions never do.
    heard_ms: ?i64 = null,
    /// Current handshake / sync state
    state: ReplicaState,

    pub fn isAt(self: *const ReplicaInfo, name: []const u8, port: u16) bool {
        var buffer: [64]u8 = undefined;
        return self.introduction.port == port and std.ascii.eqlIgnoreCase(self.host(&buffer), name);
    }

    /// Where the replica is, without its port.
    pub fn host(self: *const ReplicaInfo, buffer: *[64]u8) []const u8 {
        if (self.introduction.host.len > 0) return self.introduction.host;
        const text = std.fmt.bufPrint(buffer, "{f}", .{self.stream.socket.address}) catch
            return "unknown";
        const address = text[0 .. std.mem.findScalarLast(u8, text, ':') orelse text.len];
        return std.mem.trim(u8, address, "[]");
    }
};

/// What a replica gets first: all data as it is when it comes. It is read while others go on, and
/// what they change waits in the outbox, which holds everything back until then.
///
///   +FULLRESYNC <replid> <offset>\r\n$<len>\r\n<bytes of `Persistence.saveToBytes`>
pub const FirstData = struct {
    outbox: *Outbox,
    copy: DataCopy,
    /// Of `outbox`: replies from before, then all of the above.
    bytes: std.ArrayList(u8),
    header: [header_len_max]u8,
    header_len: u8,

    /// The length comes last, when all is read. Until then there are zeros in its place.
    const len_digits = 20;
    const header_len_max = "+FULLRESYNC  \r\n$\r\n".len + 40 + 20 + len_digits;

    fn init(outbox: *Outbox, copy: DataCopy, replid: *const [40]u8, offset: i64) FirstData {
        var self: FirstData = .{
            .outbox = outbox,
            .copy = copy,
            .bytes = outbox.takeHeld(),
            .header = undefined,
            .header_len = undefined,
        };
        const format = "+FULLRESYNC {s} {d}\r\n${d:0>20}\r\n";
        const header = std.fmt.bufPrint(&self.header, format, .{ replid, offset, 0 }) catch
            unreachable; // proof: `header_len_max` has room for any offset
        self.header_len = @intCast(header.len);
        return self;
    }

    /// Nobody needs the turn for this, which takes the longest.
    pub fn read(self: *FirstData) !void {
        const gpa = self.outbox.gpa;
        try self.bytes.appendSlice(gpa, self.header[0..self.header_len]);
        const start = self.bytes.items.len;
        while (true) {
            try self.bytes.ensureUnusedCapacity(gpa, 256 * 1024);
            const len = try self.copy.read(self.bytes.unusedCapacitySlice());
            if (len == 0) break;
            self.bytes.items.len += len;
        }
        const len_place = self.bytes.items[start - "\r\n".len - len_digits ..][0..len_digits];
        _ = std.fmt.printInt(len_place, self.copy.len, 10, .lower, .{
            .width = len_digits,
            .fill = '0',
        });
    }

    pub fn deinit(self: *FirstData) void {
        self.copy.deinit();
        self.bytes.deinit(self.outbox.gpa);
    }
};

/// The settings `min-replicas-to-write` and `min-replicas-max-lag`.
pub const ReplicasNeeded = struct {
    count: u32 = 0,
    /// A replica that has said nothing for more seconds than this does not count.
    lag_max_s: u32 = 10,

    /// Whether writes need no replica at all.
    pub fn isNone(self: ReplicasNeeded) bool {
        return self.count == 0 or self.lag_max_s == 0;
    }
};

/// How replicas have got their data since the server started.
pub const Syncs = struct {
    /// All of it.
    full: u64 = 0,
    /// Only what they had missed.
    partial: u64 = 0,
    /// All of it, though they asked for what they had missed.
    refused: u64 = 0,
};

/// This server is to change places with one of its replicas, see `failover.zig`.
pub const Failover = struct {
    stage: enum {
        /// Until the replica has everything.
        waiting,
        /// The replica is asked to lead.
        handing_over,
        /// It does not, so this server goes on.
        failed,
    } = .waiting,
    /// Null if any replica will do, until one is chosen.
    target: ?Address = null,
    /// When to give up waiting. Null for never.
    end_ms: ?i64 = null,
    /// Whether to go on then instead.
    is_forced: bool = false,

    /// As the replica has told it. The state of the replication owns the host.
    pub const Address = struct { host: []u8, port: u16 };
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

    /// How far the replica has got (replica-side only)
    link: LinkState = .down,

    /// When the primary has sent something last (replica-side only)
    heard_ms: i64 = 0,

    /// Since when the link is not up any more. Null if it is, or never was (replica-side only)
    lost_ms: ?i64 = null,

    /// Task that links to the primary and applies what it sends (replica-side only)
    follower: ?std.Io.Future(void) = null,

    /// Whether the data is that of the primary up to `repl_offset`, and no command more or less.
    /// Only the follower changes this (replica-side only)
    is_exact: bool = false,

    /// Whether that is in the middle of a transaction (replica-side only)
    is_in_transaction: bool = false,

    /// Another primary, up to where this one has the same data (primary-side only)
    previous: ?Previous = null,

    failover: ?Failover = null,

    /// What replicas have got last, for those that come back. Everything that changes goes in as
    /// long as it is there, also while no replica is (primary-side only)
    backlog: ?Backlog = null,

    /// Whether a Redis has followed this server since there is a backlog. Everybody gets the same
    /// stream, so it has only what a Redis understands then (primary-side only)
    has_redis: bool = false,

    /// Since when there is a backlog and no replica (primary-side only)
    alone_since_ms: ?i64 = null,

    syncs: Syncs = .{},

    /// Database that the replicas have selected; null when they still have to be told
    /// (primary-side only)
    propagated_db: ?u16 = null,

    /// Time of the last command that the replicas have got; null when they still have to be told
    /// (primary-side only)
    propagated_time_ms: ?i64 = null,

    /// Of the replica whose PSYNC runs now. The server takes it when the command is done.
    first_data: ?FirstData = null,

    /// When the replicas have got the last PING (primary-side only)
    pinged_ms: i64 = 0,

    /// All commands that the primary ran before this time have run here too. Null until it has
    /// told one (replica-side only)
    applied_until_ms: ?i64 = null,

    /// Commands of the primary that have failed here, so that this server may have other data
    /// (replica-side only)
    failed_count: u64 = 0,

    /// The group that this server is one of. It decides about the role, and there are no replicas
    /// or primaries beside it.
    group: ?*Group = null,

    /// Where WAIT lets other clients run their commands. Null outside a server.
    turn: ?*CommandTurn = null,

    pub const Previous = struct { replid: [REPLID_LEN]u8, offset: i64 };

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
        };
        // replid will be set from the primary's FULLRESYNC response
        @memset(&state.replid, '0');
        return state;
    }

    /// Free all owned memory.
    pub fn deinit(self: *ReplicationState) void {
        self.dropBacklog();
        self.replicas.deinit(self.allocator);

        self.stopFollowing();
        self.endFailover();

        // Free heap strings
        if (self.primary_host) |h| {
            self.allocator.free(h);
        }
    }

    // ── Primary helpers ───────────────────────────────────────────────────

    /// Register the client that `outbox` leads to as a replica, which it is once it has synced (see
    /// `keepsReplica`). It listens for clients at `port`.
    pub fn addReplica(
        self: *ReplicationState,
        outbox: *Outbox,
        introduction: Introduction,
        limit: Limit,
    ) !void {
        try self.replicas.append(self.allocator, ReplicaInfo{
            .stream = outbox.stream,
            .outbox = outbox,
            .limit = limit,
            .introduction = introduction,
            .repl_offset = 0,
            .state = .handshake,
        });
    }

    /// Whether PSYNC has made a replica of the client. If not, it is forgotten.
    pub fn keepsReplica(self: *ReplicationState, outbox: *Outbox) bool {
        const replica = self.findReplica(outbox) orelse return false;
        if (replica.state == .online) return true;
        self.removeReplica(outbox);
        return false;
    }

    fn findReplica(self: *ReplicationState, outbox: *Outbox) ?*ReplicaInfo {
        for (self.replicas.items) |*replica| if (replica.outbox == outbox) return replica;
        return null;
    }

    /// Forget a replica whose connection ends.
    pub fn removeReplica(self: *ReplicationState, outbox: *Outbox) void {
        for (self.replicas.items, 0..) |replica, i| {
            if (replica.outbox != outbox) continue;
            _ = self.replicas.swapRemove(i);
            return;
        }
    }

    /// End the connections of all replicas.
    pub fn dropReplicas(self: *ReplicationState) void {
        for (self.replicas.items) |replica| if (replica.outbox) |outbox| outbox.disconnect();
        self.replicas.clearRetainingCapacity();
    }

    /// Whether there are replicas, or may be again, so that somebody has to get what changes.
    pub fn passesOn(self: *const ReplicationState) bool {
        return self.role == .primary and (self.replicas.items.len > 0 or self.backlog != null);
    }

    /// From now on a replica that comes back gets all data.
    pub fn dropBacklog(self: *ReplicationState) void {
        if (self.backlog) |*backlog| backlog.deinit(self.allocator);
        self.backlog = null;
        self.alone_since_ms = null;
        // What changes now is not noted
        self.previous = null;
        self.has_redis = for (self.replicas.items) |*replica| {
            if (!replica.introduction.is_zoltraak) break true;
        } else false;
    }

    /// Make sure that there is a backlog of `size` bytes. A new one begins a new history: what has
    /// changed before may have got nowhere, and no replica may go on from there.
    fn needBacklog(self: *ReplicationState, size: usize) !void {
        self.alone_since_ms = null;
        if (self.backlog) |*backlog| return backlog.resize(self.allocator, size);
        self.backlog = try .init(self.allocator, size, self.repl_offset);
        self.regenerateReplid();
    }

    /// Follow the settings: how large the backlog is, and after how long without a replica it is
    /// given up. 0 stands for never.
    pub fn tendBacklog(
        self: *ReplicationState,
        size: usize,
        now_ms: i64,
        alone_max_ms: u64,
    ) void {
        const backlog = if (self.backlog) |*backlog| backlog else return;
        // Without memory for another size it stays as it is
        backlog.resize(self.allocator, size) catch {};
        if (self.replicas.items.len > 0 or alone_max_ms == 0) {
            self.alone_since_ms = null;
            return;
        }
        const since_ms = self.alone_since_ms orelse now_ms;
        self.alone_since_ms = since_ms;
        if (now_ms - since_ms > alone_max_ms) self.dropBacklog();
    }

    /// Whether as many replicas keep up as there have to be for a command that writes. A replica
    /// need not have any itself.
    pub fn hasReplicasToWrite(self: *const ReplicationState, needed: ReplicasNeeded) bool {
        if (needed.isNone() or self.role != .primary) return true;
        return self.countGoodReplicas(needed) >= needed.count;
    }

    /// How many replicas have said lately how much they have.
    pub fn countGoodReplicas(self: *const ReplicationState, needed: ReplicasNeeded) u32 {
        const now_ms = clock.awake_ms(self.io);
        var count: u32 = 0;
        for (self.replicas.items) |replica| {
            if (replica.state != .online) continue;
            const heard_ms = replica.heard_ms orelse continue;
            if (@divFloor(now_ms - heard_ms, 1000) <= needed.lag_max_s) count += 1;
        }
        return count;
    }

    /// A replica has all bytes of the stream up to `offset`, and on its disk those up to
    /// `synced_offset`, if it has said that.
    pub fn noteAcknowledged(
        self: *ReplicationState,
        outbox: *Outbox,
        offset: i64,
        synced_offset: ?i64,
    ) void {
        const replica = self.findReplica(outbox) orelse return;
        replica.repl_offset = @min(offset, self.repl_offset);
        if (synced_offset) |synced| replica.synced_offset = @min(synced, self.repl_offset);
        replica.heard_ms = clock.awake_ms(self.io);
    }

    /// What somebody can wait for.
    pub const Kept = enum { in_memory, on_disk };

    /// Ask all replicas how much they have, for those who wait for it.
    pub fn askReplicas(self: *ReplicationState, kept: Kept) void {
        if (self.replicas.items.len == 0 or self.isHandingOver()) return;
        // Redis has `*` there and does not look at it. A Zoltraak brings to its disk what it has
        // when it is asked for that, instead of waiting for the next time it would do so
        self.sendToReplicas(switch (kept) {
            .in_memory => "*3\r\n$8\r\nREPLCONF\r\n$6\r\nGETACK\r\n$1\r\n*\r\n",
            .on_disk => "*3\r\n$8\r\nREPLCONF\r\n$6\r\nGETACK\r\n$3\r\nAOF\r\n",
        });
    }

    /// How many replicas have all bytes of the stream up to `offset`.
    pub fn countKeeping(self: *const ReplicationState, offset: i64, kept: Kept) u32 {
        var count: u32 = 0;
        for (self.replicas.items) |replica| {
            const has = switch (kept) {
                .in_memory => replica.repl_offset,
                .on_disk => replica.synced_offset,
            };
            if (replica.state == .online and has >= offset) count += 1;
        }
        return count;
    }

    /// Give up replicas that have said nothing for so long. Their machine may be gone.
    pub fn dropSilentReplicas(self: *ReplicationState, now_ms: i64, silence_max_ms: u64) void {
        var i = self.replicas.items.len;
        while (i > 0) {
            i -= 1;
            const replica = self.replicas.items[i];
            const heard_ms = replica.heard_ms orelse continue;
            if (now_ms - heard_ms <= silence_max_ms) continue;
            std.log.warn("Replication: a replica says nothing any more", .{});
            if (replica.outbox) |outbox| outbox.disconnect();
            _ = self.replicas.swapRemove(i);
        }
    }

    /// Show the replicas that the link is there. They give it up when nothing comes for long.
    pub fn pingReplicas(self: *ReplicationState, now_ms: i64, period_ms: u64) void {
        if (self.role != .primary or self.replicas.items.len == 0) return;
        // One that has everything has to keep it
        if (now_ms - self.pinged_ms < period_ms or self.failover != null) return;
        self.pinged_ms = now_ms;
        self.sendToReplicas("*1\r\n$4\r\nPING\r\n");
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

    /// Something has expired. A Zoltraak goes by the time, but a Redis keeps it until it is told,
    /// and would go on with it when a command comes that makes a new one.
    pub fn tellGone(
        self: *ReplicationState,
        storage: *const Storage,
        words: []const []const u8,
    ) void {
        var bytes: std.ArrayList(u8) = .empty;
        defer bytes.deinit(self.allocator);
        aof_file.writeCommand(.init(&bytes, self.allocator), words) catch {
            // Nobody may go on without it
            self.dropReplicas();
            return self.dropBacklog();
        };
        self.propagate(storage.index, storage.expiryMs(), bytes.items);
    }

    /// Tell the replicas what time it is for the commands that follow. They have had all commands
    /// before that time then, so what has expired by it is of no use to them any more. To a Redis
    /// it says only that this server is there.
    pub fn propagateTime(self: *ReplicationState, time_ms: i64) void {
        assert(self.role == .primary);
        if (self.propagated_time_ms != time_ms) {
            var time_buf: [96]u8 = undefined;
            const time = std.fmt.bufPrint(
                &time_buf,
                "*2\r\n$4\r\nPING\r\n${d}\r\n{d}\r\n",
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
        if (self.backlog) |*backlog| backlog.append(data);

        var i: usize = 0;
        while (i < self.replicas.items.len) {
            const replica = &self.replicas.items[i];
            if (replica.state != .online) {
                i += 1;
                continue;
            }
            const outbox = replica.outbox.?;
            outbox.append(data, replica.limit.above(replica.snapshot_len));
            outbox.flush();
            if (outbox.isBroken()) {
                std.log.warn("Replication: lost a replica", .{});
                outbox.disconnect();
                _ = self.replicas.swapRemove(i);
                continue;
            }
            i += 1;
        }
    }

    /// Where a replica says that it is: what it had last from the primary with this ID.
    pub const Position = struct { replid: []const u8, next_offset: i64 };

    /// Go on with a replica that has all but the last bytes of the stream. Returns what to answer:
    /// those bytes, and all that `propagate` gets from now on follows. Null if it needs all data.
    pub fn goOn(
        self: *ReplicationState,
        gpa: std.mem.Allocator,
        index: usize,
        position: Position,
    ) !?[]const u8 {
        // What a Redis does not understand may be among the rest
        const is_readable =
            self.has_redis or self.replicas.items[index].introduction.is_zoltraak;
        const is_known = is_readable and self.knows(position);
        const missed = if (self.backlog) |*backlog|
            if (is_known) backlog.since(position.next_offset - 1) else null
        else
            null;
        const parts = missed orelse {
            self.syncs.refused += 1;
            return null;
        };
        const reply = try std.mem.concat(gpa, u8, &.{
            "+CONTINUE ", &self.replid, "\r\n", parts[0], parts[1],
        });
        const replica = &self.replicas.items[index];
        replica.repl_offset = position.next_offset - 1;
        replica.snapshot_len = reply.len;
        self.setReplicaOnline(index);
        self.alone_since_ms = null;
        self.syncs.partial += 1;
        return reply;
    }

    fn knows(self: *const ReplicationState, position: Position) bool {
        if (std.mem.eql(u8, position.replid, &self.replid)) return true;
        const previous = if (self.previous) |*previous| previous else return false;
        const is_same = std.mem.eql(u8, position.replid, &previous.replid);
        return is_same and position.next_offset - 1 <= previous.offset;
    }

    /// Begin to send all data to a replica. The commands that `propagate` gets from now on follow
    /// it. Whoever calls this has the turn, and gives it away before `FirstData.read`.
    pub fn beginSync(
        self: *ReplicationState,
        index: usize,
        databases: []Storage,
        backlog_size: usize,
    ) !void {
        assert(self.first_data == null);
        self.needBacklog(backlog_size) catch {
            std.log.warn("Replication: no memory for the backlog", .{});
            self.dropBacklog();
        };
        const outbox = self.replicas.items[index].outbox.?;
        const is_zoltraak = self.replicas.items[index].introduction.is_zoltraak;
        if (!is_zoltraak) self.has_redis = true;
        const copy: DataCopy = try .take(databases, if (is_zoltraak) .snapshot else .redis_file);
        self.first_data = .init(outbox, copy, &self.replid, self.repl_offset);
        self.setReplicaOnline(index);
        self.syncs.full += 1;
    }

    /// Let the data go to its replica, if that is still one.
    pub fn finishSync(self: *ReplicationState, data: *FirstData) error{ReplicaGone}!void {
        const replica = self.findReplica(data.outbox) orelse return error.ReplicaGone;
        replica.snapshot_len = data.copy.len;
        data.outbox.giveBack(&data.bytes);
    }

    // ── Replica helpers ───────────────────────────────────────────────────

    pub fn setPrimary(self: *ReplicationState, host: []const u8, port: u16) !void {
        const copy = try self.allocator.dupe(u8, host);
        if (self.primary_host) |old| self.allocator.free(old);
        self.primary_host = copy;
        self.primary_port = port;
    }

    /// Make a replica of this server. Whoever calls this has the turn, and there is no follower but
    /// the caller. `host` belongs to this state from now on.
    pub fn becomeReplica(self: *ReplicationState, host: []u8, port: u16) void {
        if (self.role == .primary) if (self.turn) |turn| turn.becomeReplica();
        // What the replicas of this server get from it would end here without a word
        self.dropReplicas();
        self.dropBacklog();
        if (self.primary_host) |old| self.allocator.free(old);
        self.primary_host = host;
        self.primary_port = port;
        self.role = .replica;
    }

    /// Make a primary of this server, if it is none. Others that have followed the same one can go
    /// on from where they are. Whoever calls this has the turn.
    pub fn becomePrimary(self: *ReplicationState, backlog_size: usize) void {
        self.stopFollowing();
        if (self.primary_host) |host| self.allocator.free(host);
        self.primary_host = null;
        self.primary_port = 0;
        if (self.role == .primary) return;
        self.role = .primary;
        self.repl_offset = @max(0, self.repl_offset);
        self.dropBacklog();
        // Nobody will ever get the rest of a transaction
        if (self.is_exact and !self.is_in_transaction) {
            if (Backlog.init(self.allocator, backlog_size, self.repl_offset)) |backlog| {
                self.backlog = backlog;
                self.previous = .{ .replid = self.replid, .offset = self.repl_offset };
            } else |_| {}
        }
        self.is_exact = false;
        // What clients write from now on is not what the old primary has under its ID
        self.regenerateReplid();
        // And whoever goes on from here has to be told all of this
        self.propagated_db = null;
        self.propagated_time_ms = null;
    }

    pub fn endFailover(self: *ReplicationState) void {
        const failover = self.failover orelse return;
        if (failover.target) |target| self.allocator.free(target.host);
        self.failover = null;
    }

    fn isHandingOver(self: *const ReplicationState) bool {
        const failover = self.failover orelse return false;
        return failover.stage == .handing_over;
    }

    /// The replica that shall lead, or any one, if it has everything.
    pub fn findCaughtUp(
        self: *const ReplicationState,
        target: ?Failover.Address,
    ) ?*const ReplicaInfo {
        for (self.replicas.items) |*replica| {
            if (replica.state != .online or replica.repl_offset != self.repl_offset) continue;
            if (target) |address| if (!replica.isAt(address.host, address.port)) continue;
            return replica;
        }
        return null;
    }

    pub fn setLink(self: *ReplicationState, link: LinkState) void {
        if (link == .up) self.lost_ms = null;
        if (self.link == .up and link != .up) self.lost_ms = clock.awake_ms(self.io);
        self.link = link;
    }

    /// End the task that links to the primary. It has to be gone before anyone changes which
    /// primary that is, or destroys the databases that it works on.
    pub fn stopFollowing(self: *ReplicationState) void {
        if (self.follower) |*follower| follower.cancel(self.io);
        self.follower = null;
        self.setLink(.down);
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

test "a backlog goes when no replica has come for long enough" {
    var state = try ReplicationState.initPrimary(std.testing.allocator, std.testing.io);
    defer state.deinit();
    const replid_first = state.replid;
    state.tendBacklog(100, 0, 1000);
    try std.testing.expect(!state.passesOn());

    try state.needBacklog(100);
    // What came before is in no backlog, so nobody may go on from there
    try std.testing.expect(!std.mem.eql(u8, &replid_first, &state.replid));
    const replid = state.replid;
    state.propagate(0, 1, "*1\r\n$4\r\nPING\r\n");
    state.tendBacklog(200, 5000, 1000);
    state.tendBacklog(200, 6000, 1000);
    try std.testing.expect(state.passesOn());
    try std.testing.expectEqual(200, state.backlog.?.bytes.len);
    // 0 is for ever, and then the time begins anew
    state.tendBacklog(200, 9000, 0);
    state.tendBacklog(200, 9500, 1000);
    try state.needBacklog(200);
    try std.testing.expectEqualStrings(&replid, &state.replid);
    state.tendBacklog(200, 10400, 1000);
    state.tendBacklog(200, 11400, 1000);
    try std.testing.expect(state.passesOn());
    state.tendBacklog(200, 11401, 1000);
    try std.testing.expect(!state.passesOn());
}

test "replication - initReplica sets role and host" {
    const allocator = std.testing.allocator;
    var state = try ReplicationState.initReplica(allocator, std.testing.io, "127.0.0.1", 6379);
    defer state.deinit();

    try std.testing.expectEqual(Role.replica, state.role);
    try std.testing.expectEqualStrings("127.0.0.1", state.primary_host.?);
    try std.testing.expectEqual(@as(u16, 6379), state.primary_port);
}
