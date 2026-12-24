const std = @import("std");
const zuda = @import("zuda");
const clock = @import("../utils/clock.zig");
const ListWriter = @import("../utils/list_writer.zig").ListWriter;

/// Information about another Sentinel instance
pub const SentinelInfo = struct {
    /// Sentinel's unique ID (40-char hex)
    id: []const u8,
    /// IP address of Sentinel
    ip: []const u8,
    /// Port of Sentinel
    port: u16,
    /// Last time we heard from this Sentinel (Unix timestamp ms)
    last_hello_time: i64,
    /// Whether this Sentinel considers the master down
    is_master_down: bool,

    pub fn deinit(self: *SentinelInfo, allocator: std.mem.Allocator) void {
        allocator.free(self.id);
        allocator.free(self.ip);
    }
};

/// Information about a replica of a monitored master
pub const ReplicaInfo = struct {
    /// Replica's unique ID (also used as the HashMap key)
    id: []const u8,
    /// IP address of the replica
    ip: []const u8,
    /// Port of the replica
    port: u16,
    /// Last time this replica's registration was refreshed (Unix timestamp ms)
    last_seen_time: i64,

    pub fn deinit(self: *ReplicaInfo, allocator: std.mem.Allocator) void {
        allocator.free(self.id);
        allocator.free(self.ip);
    }
};

/// Information about a monitored master instance
pub const MasterInfo = struct {
    /// Master name (unique identifier)
    name: []const u8,
    /// IP address of master
    ip: []const u8,
    /// Port of master
    port: u16,
    /// Number of Sentinels that need to agree for failover
    quorum: u8,
    /// Milliseconds before considering master as down
    down_after_milliseconds: u64,
    /// Last time we sent PING to master (Unix timestamp ms)
    last_ping_time: i64,
    /// Last time we received PONG from master (Unix timestamp ms)
    last_pong_time: i64,
    /// Whether master is currently considered down
    is_down: bool,
    /// Other Sentinels monitoring this master: sentinel_id → SentinelInfo
    sentinels: std.StringHashMap(SentinelInfo),
    /// Replicas tracked for this master: replica_id → ReplicaInfo
    replicas: std.StringHashMap(ReplicaInfo),
    /// Run ID of the Sentinel elected as failover leader for this master (owned), or null if none elected yet
    leader: ?[]const u8 = null,
    /// Configuration epoch at which `leader` was elected (0 if never elected)
    leader_epoch: u64 = 0,

    pub fn deinit(self: *MasterInfo, allocator: std.mem.Allocator) void {
        allocator.free(self.name);
        allocator.free(self.ip);
        if (self.leader) |leader| allocator.free(leader);
        // Free all SentinelInfo resources
        var it = self.sentinels.iterator();
        while (it.next()) |entry| {
            var sentinel = entry.value_ptr;
            sentinel.deinit(allocator);
        }
        self.sentinels.deinit();
        // Free all ReplicaInfo resources
        var rit = self.replicas.iterator();
        while (rit.next()) |entry| {
            var replica = entry.value_ptr;
            replica.deinit(allocator);
        }
        self.replicas.deinit();
    }
};

/// Redis Sentinel state
/// Manages monitoring and failover of Redis masters
pub const SentinelState = struct {
    /// Whether Sentinel mode is enabled
    enabled: bool,
    /// Sentinel's unique ID (40-char hex, similar to cluster node ID)
    myid: [40]u8,
    /// Map of monitored masters: name → MasterInfo
    monitored_masters: std.StringHashMap(MasterInfo),
    /// Current configuration epoch
    current_epoch: u64,
    /// Allocator for dynamic memory
    allocator: std.mem.Allocator,
    io: std.Io,

    /// Simulate failure flags for testing (0=none, 1=crash-after-election, 2=crash-after-promotion)
    simulate_failure_flags: u8,

    /// Initialize a new Sentinel state
    pub fn init(allocator: std.mem.Allocator, io: std.Io) SentinelState {
        return SentinelState{
            .enabled = false,
            .myid = generateNodeId(io),
            .monitored_masters = std.StringHashMap(MasterInfo).init(allocator),
            .current_epoch = 0,
            .allocator = allocator,
            .io = io,
            .simulate_failure_flags = 0,
        };
    }

    /// Free all resources
    pub fn deinit(self: *SentinelState) void {
        // Free all MasterInfo resources
        var it = self.monitored_masters.iterator();
        while (it.next()) |entry| {
            var master = entry.value_ptr;
            master.deinit(self.allocator);
        }
        // Free the map itself
        self.monitored_masters.deinit();
    }

    /// Generate a random 40-character hex ID (similar to cluster node ID)
    fn generateNodeId(io: std.Io) [40]u8 {
        var node_id: [40]u8 = undefined;
        var prng = std.Random.DefaultPrng.init(@intCast(clock.unix_us(io)));
        const random = prng.random();
        const hex_chars = "0123456789abcdef";
        for (&node_id) |*c| {
            c.* = hex_chars[random.intRangeLessThan(u8, 0, 16)];
        }
        return node_id;
    }

    /// Add a master to the monitoring list
    /// Returns error if master with same name already exists
    pub fn monitorMaster(
        self: *SentinelState,
        name: []const u8,
        ip: []const u8,
        port: u16,
        quorum: u8,
    ) !void {
        // Check if master already exists
        if (self.monitored_masters.contains(name)) {
            return error.MasterAlreadyExists;
        }

        // Duplicate strings for ownership
        const name_copy = try self.allocator.dupe(u8, name);
        errdefer self.allocator.free(name_copy);
        const ip_copy = try self.allocator.dupe(u8, ip);
        errdefer self.allocator.free(ip_copy);

        const now = clock.unix_ms(self.io);
        const master = MasterInfo{
            .name = name_copy,
            .ip = ip_copy,
            .port = port,
            .quorum = quorum,
            .down_after_milliseconds = 30000, // Default 30 seconds
            .last_ping_time = now,
            .last_pong_time = now,
            .is_down = false,
            .sentinels = std.StringHashMap(SentinelInfo).init(self.allocator),
            .replicas = std.StringHashMap(ReplicaInfo).init(self.allocator),
        };

        try self.monitored_masters.put(name_copy, master);
    }

    /// Remove a master from the monitoring list
    /// Returns error if master doesn't exist
    pub fn removeMaster(self: *SentinelState, name: []const u8) !void {
        // Get the master entry
        const kv = self.monitored_masters.fetchRemove(name) orelse return error.MasterNotFound;

        // Free the master's resources
        var master = kv.value;
        master.deinit(self.allocator);
    }

    /// Get all monitored masters as a slice
    /// Caller is responsible for freeing the returned slice (not the MasterInfo contents)
    pub fn getMasters(self: *SentinelState) ![]const MasterInfo {
        var list = try std.ArrayList(MasterInfo).initCapacity(self.allocator, self.monitored_masters.count());
        errdefer list.deinit(self.allocator);

        var it = self.monitored_masters.valueIterator();
        while (it.next()) |master| {
            try list.append(self.allocator, master.*);
        }

        return try list.toOwnedSlice(self.allocator);
    }

    /// Get a specific master by name
    /// Returns null if master doesn't exist
    pub fn getMaster(self: *SentinelState, name: []const u8) ?*MasterInfo {
        return self.monitored_masters.getPtr(name);
    }

    /// Register or update a Sentinel for a master
    /// Used when receiving HELLO messages from other Sentinels
    pub fn registerSentinel(
        self: *SentinelState,
        master_name: []const u8,
        sentinel_id: []const u8,
        ip: []const u8,
        port: u16,
    ) !void {
        const master = self.monitored_masters.getPtr(master_name) orelse return error.MasterNotFound;

        // Check if Sentinel already exists
        if (master.sentinels.getPtr(sentinel_id)) |existing| {
            // Update existing Sentinel
            existing.last_hello_time = clock.unix_ms(self.io);
            return;
        }

        // Add new Sentinel
        const id_copy = try self.allocator.dupe(u8, sentinel_id);
        errdefer self.allocator.free(id_copy);
        const ip_copy = try self.allocator.dupe(u8, ip);
        errdefer self.allocator.free(ip_copy);

        const sentinel = SentinelInfo{
            .id = id_copy,
            .ip = ip_copy,
            .port = port,
            .last_hello_time = clock.unix_ms(self.io),
            .is_master_down = false,
        };

        try master.sentinels.put(id_copy, sentinel);
    }

    /// Get all Sentinels monitoring a specific master
    /// Returns null if master doesn't exist
    /// Caller is responsible for freeing the returned slice
    pub fn getSentinels(self: *SentinelState, master_name: []const u8) !?[]const SentinelInfo {
        const master = self.monitored_masters.getPtr(master_name) orelse return null;

        var list = try std.ArrayList(SentinelInfo).initCapacity(self.allocator, master.sentinels.count());
        errdefer list.deinit(self.allocator);

        var it = master.sentinels.valueIterator();
        while (it.next()) |sentinel| {
            try list.append(self.allocator, sentinel.*);
        }

        return try list.toOwnedSlice(self.allocator);
    }

    /// Register or update a replica tracked for a master
    /// Used when a replica of a monitored master is discovered (e.g. via INFO replication)
    pub fn registerReplica(
        self: *SentinelState,
        master_name: []const u8,
        replica_id: []const u8,
        ip: []const u8,
        port: u16,
    ) !void {
        const master = self.monitored_masters.getPtr(master_name) orelse return error.MasterNotFound;

        // Check if replica already exists
        if (master.replicas.getPtr(replica_id)) |existing| {
            // Update existing replica
            existing.last_seen_time = clock.unix_ms(self.io);
            existing.port = port;
            return;
        }

        // Add new replica
        const id_copy = try self.allocator.dupe(u8, replica_id);
        errdefer self.allocator.free(id_copy);
        const ip_copy = try self.allocator.dupe(u8, ip);
        errdefer self.allocator.free(ip_copy);

        const replica = ReplicaInfo{
            .id = id_copy,
            .ip = ip_copy,
            .port = port,
            .last_seen_time = clock.unix_ms(self.io),
        };

        try master.replicas.put(id_copy, replica);
    }

    /// Remove a tracked replica from a master (e.g. it disconnected)
    /// Returns error.MasterNotFound or error.ReplicaNotFound if either doesn't exist
    pub fn removeReplica(self: *SentinelState, master_name: []const u8, replica_id: []const u8) !void {
        const master = self.monitored_masters.getPtr(master_name) orelse return error.MasterNotFound;
        const kv = master.replicas.fetchRemove(replica_id) orelse return error.ReplicaNotFound;
        var replica = kv.value;
        replica.deinit(self.allocator);
    }

    /// Get all replicas tracked for a specific master
    /// Returns null if master doesn't exist
    /// Caller is responsible for freeing the returned slice
    pub fn getReplicas(self: *SentinelState, master_name: []const u8) !?[]const ReplicaInfo {
        const master = self.monitored_masters.getPtr(master_name) orelse return null;

        var list = try std.ArrayList(ReplicaInfo).initCapacity(self.allocator, master.replicas.count());
        errdefer list.deinit(self.allocator);

        var it = master.replicas.valueIterator();
        while (it.next()) |replica| {
            try list.append(self.allocator, replica.*);
        }

        return try list.toOwnedSlice(self.allocator);
    }

    /// Check if a master at the given IP:port is down according to this Sentinel,
    /// optionally casting a failover-leader vote (Redis Sentinel's epoch-based
    /// leader election, mirroring `sentinelVoteLeader()` in the reference implementation).
    ///
    /// `req_epoch`/`req_runid` come from `SENTINEL IS-MASTER-DOWN-BY-ADDR <ip> <port> <epoch> <runid>`.
    /// Pass `req_runid = null` (or `"*"`) for a plain down-check with no vote cast.
    ///
    /// Voting rule: if `req_epoch` is newer than anything seen so far, this Sentinel's
    /// `current_epoch` is raised to match, and — the first time a vote lands at that
    /// epoch — the requesting Sentinel's runid is recorded as the master's leader.
    /// Later votes at the *same* epoch never override an already-recorded leader,
    /// which is what makes the election converge instead of flip-flopping.
    ///
    /// Returns a tuple: (is_known: bool, is_down: bool, leader_runid: ?[]const u8)
    /// leader_runid is null if no leader has been elected yet for this master.
    pub fn isMasterDownByAddr(
        self: *SentinelState,
        ip: []const u8,
        port: u16,
        req_epoch: u64,
        req_runid: ?[]const u8,
    ) !struct { is_known: bool, is_down: bool, leader_runid: ?[]const u8 } {
        // Search for a master with matching IP and port
        var it = self.monitored_masters.valueIterator();
        while (it.next()) |master| {
            if (std.mem.eql(u8, master.ip, ip) and master.port == port) {
                // Found the master — cast a vote if the caller supplied a real runid
                if (req_runid) |runid| {
                    if (!std.mem.eql(u8, runid, "*")) {
                        if (req_epoch > self.current_epoch) {
                            self.current_epoch = req_epoch;
                        }
                        if (master.leader_epoch < req_epoch and self.current_epoch <= req_epoch) {
                            const runid_copy = try self.allocator.dupe(u8, runid);
                            if (master.leader) |old| self.allocator.free(old);
                            master.leader = runid_copy;
                            master.leader_epoch = self.current_epoch;
                        }
                    }
                }

                return .{
                    .is_known = true,
                    .is_down = master.is_down,
                    .leader_runid = master.leader,
                };
            }
        }

        // Master not known
        return .{
            .is_known = false,
            .is_down = false,
            .leader_runid = null,
        };
    }

    /// Reset master(s) by glob pattern
    /// Clears all sentinels, resets timestamps to current time, sets is_down = false
    /// Preserves the master entry (does not remove it)
    /// Returns the count of masters reset
    pub fn resetMaster(self: *SentinelState, pattern: []const u8) !usize {
        var count: usize = 0;
        const now = clock.unix_ms(self.io);

        // Iterate through all monitored masters
        var it = self.monitored_masters.iterator();
        while (it.next()) |entry| {
            const master_name = entry.key_ptr.*;
            const master = entry.value_ptr;

            // Check if master name matches glob pattern
            if (zuda.algorithms.string.globMatch(pattern, master_name)) {
                // Clear all sentinels for this master. The HashMap key is the same pointer as
                // sentinel.id and `clearAndFree` releases only the map's own storage, never the
                // key bytes, so `SentinelInfo.deinit` must free both id and ip first.
                var sentinel_it = master.sentinels.iterator();
                while (sentinel_it.next()) |sentinel_entry| {
                    sentinel_entry.value_ptr.deinit(self.allocator);
                }
                master.sentinels.clearAndFree();

                // Reset timestamps to current time
                master.last_ping_time = now;
                master.last_pong_time = now;

                // Clear is_down flag
                master.is_down = false;

                // Clear any elected failover leader for this master
                if (master.leader) |leader| self.allocator.free(leader);
                master.leader = null;
                master.leader_epoch = 0;

                count += 1;
            }
        }

        return count;
    }

    /// Force failover for a specific master.
    ///
    /// Picks the tracked replica (see `registerReplica`) with the
    /// lexicographically smallest id, for deterministic selection, and
    /// promotes it: the master's address is updated to the replica's
    /// address, the promoted replica is removed from the replica set (it is
    /// now the master), any remaining replicas are dropped (they replicated
    /// from the old master and must be rediscovered against the new one),
    /// the elected leader is cleared, and the configuration epoch is bumped
    /// so a subsequent leader election starts fresh.
    ///
    /// If no replica is tracked for the master, this is a no-op that still
    /// succeeds — there is nothing to promote.
    pub fn forceFailover(self: *SentinelState, master_name: []const u8) !void {
        const master = self.monitored_masters.getPtr(master_name) orelse return error.MasterNotFound;

        if (master.replicas.count() == 0) return;

        // Pick the replica with the lexicographically smallest id
        var best_id: ?[]const u8 = null;
        var it = master.replicas.keyIterator();
        while (it.next()) |key| {
            if (best_id == null or std.mem.lessThan(u8, key.*, best_id.?)) {
                best_id = key.*;
            }
        }

        const chosen_kv = master.replicas.fetchRemove(best_id.?).?;
        const chosen = chosen_kv.value;

        // Promote: swap the master's address for the chosen replica's, and
        // discard the replica's id (it was only used as the map key)
        self.allocator.free(master.ip);
        master.ip = chosen.ip;
        master.port = chosen.port;
        self.allocator.free(chosen.id);

        // Remaining replicas replicated from the old master; drop them, they
        // must be rediscovered against the newly promoted master
        var remaining_it = master.replicas.iterator();
        while (remaining_it.next()) |entry| {
            var replica = entry.value_ptr;
            replica.deinit(self.allocator);
        }
        master.replicas.clearAndFree();

        // Clear failover state so a subsequent election starts fresh at a new epoch
        if (master.leader) |leader| self.allocator.free(leader);
        master.leader = null;
        master.leader_epoch = 0;
        master.is_down = false;
        self.current_epoch += 1;
    }

    /// Check if quorum can be reached for a master
    /// Returns a tuple: (can_reach: bool, known_sentinels: usize, quorum: u8)
    /// can_reach is true if: (this Sentinel + known Sentinels) >= quorum
    pub fn checkQuorum(
        self: *SentinelState,
        master_name: []const u8,
    ) !struct { can_reach: bool, known_sentinels: usize, quorum: u8 } {
        const master = self.monitored_masters.getPtr(master_name) orelse return error.MasterNotFound;

        // Count: this Sentinel (1) + other known Sentinels
        const known_sentinels = master.sentinels.count();
        const total_sentinels = 1 + known_sentinels; // Include this Sentinel

        // Can reach quorum if total >= quorum
        const can_reach = total_sentinels >= master.quorum;

        return .{
            .can_reach = can_reach,
            .known_sentinels = known_sentinels,
            .quorum = master.quorum,
        };
    }

    /// Flush Sentinel configuration to disk
    /// Writes monitored masters and their sentinels to sentinel.conf file
    /// Returns error if write fails or path is invalid
    pub fn flushConfig(self: *SentinelState, config_path: []const u8) !void {
        // Validate path (prevent directory traversal)
        if (std.mem.find(u8, config_path, "..") != null) {
            return error.InvalidPath;
        }

        var file = std.Io.Dir.cwd().createFile(self.io, config_path, .{}) catch |err| {
            std.log.err("Failed to create config file at {s}: {}", .{ config_path, err });
            return err;
        };
        defer file.close(self.io);

        var buf = try std.ArrayList(u8).initCapacity(self.allocator, 4096);
        defer buf.deinit(self.allocator);
        const writer = ListWriter.init(&buf, self.allocator);

        // Write Sentinel ID
        try writer.print("# Sentinel ID: {s}\n# Generated by Zoltraak Sentinel\n\n", .{self.myid});

        // Write each monitored master
        var it = self.monitored_masters.iterator();
        while (it.next()) |entry| {
            const master = entry.value_ptr;

            // SENTINEL monitor <name> <ip> <port> <quorum>
            try writer.print("sentinel monitor {s} {s} {d} {d}\n", .{
                master.name,
                master.ip,
                master.port,
                master.quorum,
            });

            // SENTINEL down-after-milliseconds <name> <value>
            try writer.print("sentinel down-after-milliseconds {s} {d}\n", .{
                master.name,
                master.down_after_milliseconds,
            });

            // Write registered Sentinels for this master (for documentation only)
            if (master.sentinels.count() > 0) {
                try writer.print("# Known Sentinels for {s}:\n", .{master.name});

                var sentinel_it = master.sentinels.valueIterator();
                while (sentinel_it.next()) |sentinel_info| {
                    try writer.print("#   {s} {s}:{d}\n", .{
                        sentinel_info.id,
                        sentinel_info.ip,
                        sentinel_info.port,
                    });
                }
            }

            try writer.print("\n", .{});
        }

        // Write buffer to file and sync
        try file.writeStreamingAll(self.io, buf.items);
        try file.sync(self.io);
    }

    /// Set a configuration parameter for a master
    /// Supported parameters: quorum, down-after-milliseconds
    /// Returns error if master doesn't exist or parameter is invalid
    pub fn setMasterOption(
        self: *SentinelState,
        master_name: []const u8,
        option: []const u8,
        value: []const u8,
    ) !void {
        const master = self.monitored_masters.getPtr(master_name) orelse return error.MasterNotFound;

        if (std.mem.eql(u8, option, "quorum")) {
            // Parse quorum value
            const quorum = std.fmt.parseInt(u8, value, 10) catch return error.InvalidValue;
            if (quorum == 0) return error.InvalidValue; // Quorum must be > 0
            master.quorum = quorum;
        } else if (std.mem.eql(u8, option, "down-after-milliseconds")) {
            // Parse down-after-milliseconds value
            const millis = std.fmt.parseInt(u64, value, 10) catch return error.InvalidValue;
            if (millis == 0) return error.InvalidValue; // Must be > 0
            master.down_after_milliseconds = millis;
        } else {
            // Unsupported option
            return error.UnsupportedOption;
        }
    }
};

// ============================================================================
// Unit Tests
// ============================================================================

test "SentinelState.init: creates disabled by default" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    // Sentinel should be disabled by default
    try std.testing.expectEqual(false, sentinel.enabled);
}

test "SentinelState.init: generates unique 40-char hex myid" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    // myid should be 40 characters
    try std.testing.expectEqual(@as(usize, 40), sentinel.myid.len);

    // All characters should be valid hex (0-9, a-f)
    for (sentinel.myid) |char| {
        const is_hex = (char >= '0' and char <= '9') or (char >= 'a' and char <= 'f');
        try std.testing.expect(is_hex);
    }
}

test "SentinelState.init: generates different IDs for different instances" {
    const allocator = std.testing.allocator;

    var sentinel1 = SentinelState.init(allocator, std.testing.io);
    defer sentinel1.deinit();

    var sentinel2 = SentinelState.init(allocator, std.testing.io);
    defer sentinel2.deinit();

    // IDs should be different
    const same = std.mem.eql(u8, &sentinel1.myid, &sentinel2.myid);
    try std.testing.expect(!same);
}

test "SentinelState.init: initializes empty monitored_masters map" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    // monitored_masters should be empty initially
    try std.testing.expectEqual(@as(usize, 0), sentinel.monitored_masters.count());
}

test "SentinelState.init: initializes current_epoch to 0" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    // current_epoch should start at 0
    try std.testing.expectEqual(@as(u64, 0), sentinel.current_epoch);
}

test "SentinelState.monitorMaster: adds a new master" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    try sentinel.monitorMaster("mymaster", "127.0.0.1", 6379, 2);

    // Verify master was added
    try std.testing.expectEqual(@as(usize, 1), sentinel.monitored_masters.count());

    // Verify master details
    const master = sentinel.getMaster("mymaster").?;
    try std.testing.expectEqualStrings("mymaster", master.name);
    try std.testing.expectEqualStrings("127.0.0.1", master.ip);
    try std.testing.expectEqual(@as(u16, 6379), master.port);
    try std.testing.expectEqual(@as(u8, 2), master.quorum);
    try std.testing.expectEqual(@as(u64, 30000), master.down_after_milliseconds);
    try std.testing.expectEqual(false, master.is_down);
}

test "SentinelState.monitorMaster: rejects duplicate master name" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    try sentinel.monitorMaster("mymaster", "127.0.0.1", 6379, 2);

    // Attempt to add duplicate
    const result = sentinel.monitorMaster("mymaster", "127.0.0.2", 6380, 3);
    try std.testing.expectError(error.MasterAlreadyExists, result);

    // Only one master should exist
    try std.testing.expectEqual(@as(usize, 1), sentinel.monitored_masters.count());
}

test "SentinelState.removeMaster: removes existing master" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    try sentinel.monitorMaster("mymaster", "127.0.0.1", 6379, 2);
    try std.testing.expectEqual(@as(usize, 1), sentinel.monitored_masters.count());

    try sentinel.removeMaster("mymaster");

    // Master should be removed
    try std.testing.expectEqual(@as(usize, 0), sentinel.monitored_masters.count());
    try std.testing.expect(sentinel.getMaster("mymaster") == null);
}

test "SentinelState.removeMaster: rejects non-existent master" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    const result = sentinel.removeMaster("nonexistent");
    try std.testing.expectError(error.MasterNotFound, result);
}

test "SentinelState.getMasters: returns all monitored masters" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    try sentinel.monitorMaster("master1", "127.0.0.1", 6379, 2);
    try sentinel.monitorMaster("master2", "127.0.0.2", 6380, 3);

    const masters = try sentinel.getMasters();
    defer allocator.free(masters);

    try std.testing.expectEqual(@as(usize, 2), masters.len);
}

test "SentinelState.getMaster: returns null for non-existent master" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    const master = sentinel.getMaster("nonexistent");
    try std.testing.expect(master == null);
}

test "SentinelState.deinit: frees all resources" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);

    // Add a monitored master to verify cleanup
    const name = try allocator.dupe(u8, "mymaster");
    const ip = try allocator.dupe(u8, "127.0.0.1");
    const master = MasterInfo{
        .name = name,
        .ip = ip,
        .port = 6379,
        .quorum = 2,
        .down_after_milliseconds = 30000,
        .last_ping_time = 0,
        .last_pong_time = 0,
        .is_down = false,
        .sentinels = std.StringHashMap(SentinelInfo).init(allocator),
        .replicas = std.StringHashMap(ReplicaInfo).init(allocator),
    };
    try sentinel.monitored_masters.put(name, master);

    // deinit should free all resources without leaks
    sentinel.deinit();

    // If there's a leak, std.testing.allocator will catch it
}

test "SentinelState: allocator stored correctly" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    // Verify allocator is stored
    try std.testing.expectEqual(allocator, sentinel.allocator);
}

test "SentinelState.getMaster: returns null for nonexistent master" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    // Attempt to get nonexistent master
    const master = sentinel.getMaster("nonexistent");
    try std.testing.expect(master == null);
}

test "SentinelState.getMaster: returns existing master" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    try sentinel.monitorMaster("mymaster", "127.0.0.1", 6379, 2);

    // Get the master
    const master = sentinel.getMaster("mymaster").?;
    try std.testing.expectEqualStrings("mymaster", master.name);
    try std.testing.expectEqualStrings("127.0.0.1", master.ip);
    try std.testing.expectEqual(@as(u16, 6379), master.port);
    try std.testing.expectEqual(@as(u8, 2), master.quorum);
}

test "SentinelState.getMaster: allows modification of returned master" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    try sentinel.monitorMaster("mymaster", "127.0.0.1", 6379, 2);

    // Get mutable pointer to master
    const master = sentinel.getMaster("mymaster").?;

    // Modify master state
    master.is_down = true;
    master.last_pong_time = 123456789;

    // Verify modifications persist
    const master2 = sentinel.getMaster("mymaster").?;
    try std.testing.expectEqual(true, master2.is_down);
    try std.testing.expectEqual(@as(i64, 123456789), master2.last_pong_time);
}

test "SentinelState.registerSentinel: adds new sentinel to master" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    try sentinel.monitorMaster("mymaster", "127.0.0.1", 6379, 2);
    try sentinel.registerSentinel("mymaster", "abc123", "127.0.0.2", 26379);

    const master = sentinel.getMaster("mymaster").?;
    try std.testing.expectEqual(@as(usize, 1), master.sentinels.count());

    const other_sentinel = master.sentinels.get("abc123").?;
    try std.testing.expectEqualStrings("abc123", other_sentinel.id);
    try std.testing.expectEqualStrings("127.0.0.2", other_sentinel.ip);
    try std.testing.expectEqual(@as(u16, 26379), other_sentinel.port);
}

test "SentinelState.registerSentinel: updates existing sentinel" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    try sentinel.monitorMaster("mymaster", "127.0.0.1", 6379, 2);
    try sentinel.registerSentinel("mymaster", "abc123", "127.0.0.2", 26379);

    const master = sentinel.getMaster("mymaster").?;
    const old_time = master.sentinels.get("abc123").?.last_hello_time;

    // Register again (update) - timestamp will be >= old_time (usually same if very fast)
    try sentinel.registerSentinel("mymaster", "abc123", "127.0.0.2", 26379);

    // Should still have 1 sentinel
    try std.testing.expectEqual(@as(usize, 1), master.sentinels.count());

    // Timestamp should be >= old_time (milliTimestamp may be same if very fast)
    const new_time = master.sentinels.get("abc123").?.last_hello_time;
    try std.testing.expect(new_time >= old_time);
}

test "SentinelState.registerSentinel: rejects unknown master" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    const result = sentinel.registerSentinel("nonexistent", "abc123", "127.0.0.2", 26379);
    try std.testing.expectError(error.MasterNotFound, result);
}

test "SentinelState.getSentinels: returns all sentinels for master" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    try sentinel.monitorMaster("mymaster", "127.0.0.1", 6379, 2);
    try sentinel.registerSentinel("mymaster", "abc123", "127.0.0.2", 26379);
    try sentinel.registerSentinel("mymaster", "def456", "127.0.0.3", 26380);

    const sentinels = (try sentinel.getSentinels("mymaster")).?;
    defer allocator.free(sentinels);

    try std.testing.expectEqual(@as(usize, 2), sentinels.len);
}

test "SentinelState.getSentinels: returns null for unknown master" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    const sentinels = try sentinel.getSentinels("nonexistent");
    try std.testing.expect(sentinels == null);
}

test "SentinelState.isMasterDownByAddr: returns is_known=false for unknown master" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    const result = try sentinel.isMasterDownByAddr("127.0.0.1", 6379, 0, null);
    try std.testing.expectEqual(false, result.is_known);
    try std.testing.expectEqual(false, result.is_down);
    try std.testing.expect(result.leader_runid == null);
}

test "SentinelState.isMasterDownByAddr: returns is_down=false for healthy master" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    try sentinel.monitorMaster("mymaster", "127.0.0.1", 6379, 2);

    const result = try sentinel.isMasterDownByAddr("127.0.0.1", 6379, 0, null);
    try std.testing.expectEqual(true, result.is_known);
    try std.testing.expectEqual(false, result.is_down);
    try std.testing.expect(result.leader_runid == null);
}

test "SentinelState.isMasterDownByAddr: returns is_down=true for down master" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    try sentinel.monitorMaster("mymaster", "127.0.0.1", 6379, 2);

    // Mark master as down
    const master = sentinel.getMaster("mymaster").?;
    master.is_down = true;

    const result = try sentinel.isMasterDownByAddr("127.0.0.1", 6379, 0, null);
    try std.testing.expectEqual(true, result.is_known);
    try std.testing.expectEqual(true, result.is_down);
}

test "SentinelState.isMasterDownByAddr: matches by IP and port" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    try sentinel.monitorMaster("master1", "127.0.0.1", 6379, 2);
    try sentinel.monitorMaster("master2", "127.0.0.2", 6380, 2);

    // Check first master
    const result1 = try sentinel.isMasterDownByAddr("127.0.0.1", 6379, 0, null);
    try std.testing.expectEqual(true, result1.is_known);

    // Check second master
    const result2 = try sentinel.isMasterDownByAddr("127.0.0.2", 6380, 0, null);
    try std.testing.expectEqual(true, result2.is_known);

    // Wrong port
    const result3 = try sentinel.isMasterDownByAddr("127.0.0.1", 9999, 0, null);
    try std.testing.expectEqual(false, result3.is_known);
}

test "SentinelState.isMasterDownByAddr: \"*\" runid performs a plain down-check with no vote" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    try sentinel.monitorMaster("mymaster", "127.0.0.1", 6379, 2);

    const result = try sentinel.isMasterDownByAddr("127.0.0.1", 6379, 5, "*");
    try std.testing.expectEqual(true, result.is_known);
    try std.testing.expect(result.leader_runid == null);
    // "*" must not advance the epoch or record a leader
    try std.testing.expectEqual(@as(u64, 0), sentinel.current_epoch);
}

test "SentinelState.isMasterDownByAddr: first vote at an epoch elects that runid as leader" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    try sentinel.monitorMaster("mymaster", "127.0.0.1", 6379, 2);

    const result = try sentinel.isMasterDownByAddr("127.0.0.1", 6379, 1, "sentinel-a");
    try std.testing.expectEqual(true, result.is_known);
    try std.testing.expect(result.leader_runid != null);
    try std.testing.expectEqualStrings("sentinel-a", result.leader_runid.?);
    try std.testing.expectEqual(@as(u64, 1), sentinel.current_epoch);
}

test "SentinelState.isMasterDownByAddr: a later vote at the same epoch does not override the leader" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    try sentinel.monitorMaster("mymaster", "127.0.0.1", 6379, 2);

    _ = try sentinel.isMasterDownByAddr("127.0.0.1", 6379, 3, "sentinel-a");
    const result = try sentinel.isMasterDownByAddr("127.0.0.1", 6379, 3, "sentinel-b");

    try std.testing.expectEqualStrings("sentinel-a", result.leader_runid.?);
}

test "SentinelState.isMasterDownByAddr: a vote at a newer epoch re-elects the leader" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    try sentinel.monitorMaster("mymaster", "127.0.0.1", 6379, 2);

    _ = try sentinel.isMasterDownByAddr("127.0.0.1", 6379, 1, "sentinel-a");
    const result = try sentinel.isMasterDownByAddr("127.0.0.1", 6379, 2, "sentinel-b");

    try std.testing.expectEqualStrings("sentinel-b", result.leader_runid.?);
    try std.testing.expectEqual(@as(u64, 2), sentinel.current_epoch);
}

test "SentinelState.isMasterDownByAddr: unknown master casts no vote" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    const result = try sentinel.isMasterDownByAddr("127.0.0.1", 6379, 5, "sentinel-a");
    try std.testing.expectEqual(false, result.is_known);
    try std.testing.expect(result.leader_runid == null);
    try std.testing.expectEqual(@as(u64, 0), sentinel.current_epoch);
}

// ============================================================================
// SENTINEL RESET Tests
// ============================================================================

test "SentinelState.resetMaster: resets single master by exact name" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    // Add master with some sentinels and state
    try sentinel.monitorMaster("mymaster", "127.0.0.1", 6379, 2);
    try sentinel.registerSentinel("mymaster", "sentinel1", "127.0.0.2", 26379);
    try sentinel.registerSentinel("mymaster", "sentinel2", "127.0.0.3", 26380);

    const master = sentinel.getMaster("mymaster").?;
    master.is_down = true;
    master.last_ping_time = 1000;
    master.last_pong_time = 2000;

    // Reset by exact name
    const count = try sentinel.resetMaster("mymaster");

    // Should return count of 1
    try std.testing.expectEqual(@as(usize, 1), count);

    // Master should still exist
    const reset_master = sentinel.getMaster("mymaster").?;
    try std.testing.expectEqualStrings("mymaster", reset_master.name);

    // Sentinels should be cleared
    try std.testing.expectEqual(@as(usize, 0), reset_master.sentinels.count());

    // is_down should be cleared
    try std.testing.expectEqual(false, reset_master.is_down);

    // Timestamps should be reset to current time (not old values)
    const now = clock.unix_ms(std.testing.io);
    try std.testing.expect(reset_master.last_ping_time >= now - 100); // Within 100ms
    try std.testing.expect(reset_master.last_pong_time >= now - 100);
}

test "SentinelState.resetMaster: resets multiple masters by glob pattern" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    // Add multiple masters with "my" prefix
    try sentinel.monitorMaster("mymaster1", "127.0.0.1", 6379, 2);
    try sentinel.monitorMaster("mymaster2", "127.0.0.2", 6380, 2);
    try sentinel.monitorMaster("other", "127.0.0.3", 6381, 2);

    // Add sentinels and state to all
    try sentinel.registerSentinel("mymaster1", "s1", "127.0.0.4", 26379);
    try sentinel.registerSentinel("mymaster2", "s2", "127.0.0.5", 26380);
    try sentinel.registerSentinel("other", "s3", "127.0.0.6", 26381);

    sentinel.getMaster("mymaster1").?.is_down = true;
    sentinel.getMaster("mymaster2").?.is_down = true;
    sentinel.getMaster("other").?.is_down = true;

    // Reset with glob pattern "my*"
    const count = try sentinel.resetMaster("my*");

    // Should reset 2 masters
    try std.testing.expectEqual(@as(usize, 2), count);

    // mymaster1 and mymaster2 should be reset
    try std.testing.expectEqual(@as(usize, 0), sentinel.getMaster("mymaster1").?.sentinels.count());
    try std.testing.expectEqual(@as(usize, 0), sentinel.getMaster("mymaster2").?.sentinels.count());
    try std.testing.expectEqual(false, sentinel.getMaster("mymaster1").?.is_down);
    try std.testing.expectEqual(false, sentinel.getMaster("mymaster2").?.is_down);

    // "other" should NOT be reset
    try std.testing.expectEqual(@as(usize, 1), sentinel.getMaster("other").?.sentinels.count());
    try std.testing.expectEqual(true, sentinel.getMaster("other").?.is_down);
}

test "SentinelState.resetMaster: resets all masters with wildcard" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    // Add multiple masters
    try sentinel.monitorMaster("master1", "127.0.0.1", 6379, 2);
    try sentinel.monitorMaster("master2", "127.0.0.2", 6380, 2);
    try sentinel.monitorMaster("master3", "127.0.0.3", 6381, 2);

    // Add state
    try sentinel.registerSentinel("master1", "s1", "127.0.0.4", 26379);
    try sentinel.registerSentinel("master2", "s2", "127.0.0.5", 26380);
    try sentinel.registerSentinel("master3", "s3", "127.0.0.6", 26381);

    sentinel.getMaster("master1").?.is_down = true;
    sentinel.getMaster("master2").?.is_down = true;
    sentinel.getMaster("master3").?.is_down = true;

    // Reset with wildcard "*"
    const count = try sentinel.resetMaster("*");

    // Should reset all 3 masters
    try std.testing.expectEqual(@as(usize, 3), count);

    // All should be reset
    try std.testing.expectEqual(@as(usize, 0), sentinel.getMaster("master1").?.sentinels.count());
    try std.testing.expectEqual(@as(usize, 0), sentinel.getMaster("master2").?.sentinels.count());
    try std.testing.expectEqual(@as(usize, 0), sentinel.getMaster("master3").?.sentinels.count());
    try std.testing.expectEqual(false, sentinel.getMaster("master1").?.is_down);
    try std.testing.expectEqual(false, sentinel.getMaster("master2").?.is_down);
    try std.testing.expectEqual(false, sentinel.getMaster("master3").?.is_down);
}

test "SentinelState.resetMaster: returns 0 for no matches" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    try sentinel.monitorMaster("mymaster", "127.0.0.1", 6379, 2);

    // Pattern that doesn't match
    const count = try sentinel.resetMaster("nonexistent*");

    // Should return 0
    try std.testing.expectEqual(@as(usize, 0), count);

    // Master should be unchanged
    const master = sentinel.getMaster("mymaster").?;
    try std.testing.expectEqualStrings("mymaster", master.name);
}

test "SentinelState.resetMaster: preserves master entry (does not remove)" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    try sentinel.monitorMaster("mymaster", "127.0.0.1", 6379, 2);
    try sentinel.registerSentinel("mymaster", "s1", "127.0.0.2", 26379);

    // Reset
    const count = try sentinel.resetMaster("mymaster");
    try std.testing.expectEqual(@as(usize, 1), count);

    // Master should still exist with same IP/port/quorum
    const master = sentinel.getMaster("mymaster").?;
    try std.testing.expectEqualStrings("mymaster", master.name);
    try std.testing.expectEqualStrings("127.0.0.1", master.ip);
    try std.testing.expectEqual(@as(u16, 6379), master.port);
    try std.testing.expectEqual(@as(u8, 2), master.quorum);

    // Total master count should not change
    try std.testing.expectEqual(@as(usize, 1), sentinel.monitored_masters.count());
}

test "SentinelState.resetMaster: clears sentinel list" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    try sentinel.monitorMaster("mymaster", "127.0.0.1", 6379, 2);
    try sentinel.registerSentinel("mymaster", "s1", "127.0.0.2", 26379);
    try sentinel.registerSentinel("mymaster", "s2", "127.0.0.3", 26380);
    try sentinel.registerSentinel("mymaster", "s3", "127.0.0.4", 26381);

    // Should have 3 sentinels
    try std.testing.expectEqual(@as(usize, 3), sentinel.getMaster("mymaster").?.sentinels.count());

    // Reset
    _ = try sentinel.resetMaster("mymaster");

    // Sentinels should be cleared
    try std.testing.expectEqual(@as(usize, 0), sentinel.getMaster("mymaster").?.sentinels.count());
}

test "SentinelState.resetMaster: resets timestamps to current time" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    try sentinel.monitorMaster("mymaster", "127.0.0.1", 6379, 2);

    // Set old timestamps
    const master = sentinel.getMaster("mymaster").?;
    master.last_ping_time = 1000;
    master.last_pong_time = 2000;

    const before_reset = clock.unix_ms(std.testing.io);

    // Reset
    _ = try sentinel.resetMaster("mymaster");

    const after_reset = clock.unix_ms(std.testing.io);

    // Timestamps should be current (between before and after)
    const reset_master = sentinel.getMaster("mymaster").?;
    try std.testing.expect(reset_master.last_ping_time >= before_reset);
    try std.testing.expect(reset_master.last_ping_time <= after_reset + 10); // Small margin
    try std.testing.expect(reset_master.last_pong_time >= before_reset);
    try std.testing.expect(reset_master.last_pong_time <= after_reset + 10);
}

test "SentinelState.resetMaster: clears an elected failover leader" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    try sentinel.monitorMaster("mymaster", "127.0.0.1", 6379, 2);
    _ = try sentinel.isMasterDownByAddr("127.0.0.1", 6379, 1, "sentinel-a");

    const master_before = sentinel.getMaster("mymaster").?;
    try std.testing.expect(master_before.leader != null);

    _ = try sentinel.resetMaster("mymaster");

    const master_after = sentinel.getMaster("mymaster").?;
    try std.testing.expect(master_after.leader == null);
    try std.testing.expectEqual(@as(u64, 0), master_after.leader_epoch);
}

// ============================================================================
// SENTINEL FAILOVER Tests
// ============================================================================

test "SentinelState.forceFailover: forces failover for existing master" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    try sentinel.monitorMaster("mymaster", "127.0.0.1", 6379, 2);

    // Should succeed without error
    try sentinel.forceFailover("mymaster");

    // Master should still exist (failover is async operation)
    const master = sentinel.getMaster("mymaster").?;
    try std.testing.expectEqualStrings("mymaster", master.name);
}

test "SentinelState.forceFailover: returns error for unknown master" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    // Attempt to force failover on nonexistent master
    const result = sentinel.forceFailover("nonexistent");
    try std.testing.expectError(error.MasterNotFound, result);
}

test "SentinelState.forceFailover: can be called multiple times" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    try sentinel.monitorMaster("mymaster", "127.0.0.1", 6379, 2);

    // Multiple calls should all succeed
    try sentinel.forceFailover("mymaster");
    try sentinel.forceFailover("mymaster");
    try sentinel.forceFailover("mymaster");

    // Master should still exist
    try std.testing.expect(sentinel.getMaster("mymaster") != null);
}

test "SentinelState.forceFailover: promotes the tracked replica to master" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    try sentinel.monitorMaster("mymaster", "127.0.0.1", 6379, 2);
    try sentinel.registerReplica("mymaster", "replica1", "127.0.0.2", 6380);

    try sentinel.forceFailover("mymaster");

    const master = sentinel.getMaster("mymaster").?;
    try std.testing.expectEqualStrings("127.0.0.2", master.ip);
    try std.testing.expectEqual(@as(u16, 6380), master.port);

    // Promoted replica is removed from the replica set (it is now the master)
    const replicas = (try sentinel.getReplicas("mymaster")).?;
    defer allocator.free(replicas);
    try std.testing.expectEqual(@as(usize, 0), replicas.len);
}

test "SentinelState.forceFailover: picks the lexicographically smallest replica id deterministically" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    try sentinel.monitorMaster("mymaster", "127.0.0.1", 6379, 2);
    try sentinel.registerReplica("mymaster", "replicaB", "127.0.0.3", 6381);
    try sentinel.registerReplica("mymaster", "replicaA", "127.0.0.2", 6380);

    try sentinel.forceFailover("mymaster");

    const master = sentinel.getMaster("mymaster").?;
    // "replicaA" < "replicaB" lexicographically
    try std.testing.expectEqualStrings("127.0.0.2", master.ip);
    try std.testing.expectEqual(@as(u16, 6380), master.port);

    // The non-promoted replica is dropped too (must be rediscovered against the new master)
    const replicas = (try sentinel.getReplicas("mymaster")).?;
    defer allocator.free(replicas);
    try std.testing.expectEqual(@as(usize, 0), replicas.len);
}

test "SentinelState.forceFailover: bumps epoch and clears leader/is_down after promotion" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    try sentinel.monitorMaster("mymaster", "127.0.0.1", 6379, 2);
    try sentinel.registerReplica("mymaster", "replica1", "127.0.0.2", 6380);

    const master_before = sentinel.getMaster("mymaster").?;
    master_before.is_down = true;
    _ = try sentinel.isMasterDownByAddr("127.0.0.1", 6379, 5, "some-runid");
    try std.testing.expect(master_before.leader != null);

    const epoch_before = sentinel.current_epoch;
    try sentinel.forceFailover("mymaster");

    const master_after = sentinel.getMaster("mymaster").?;
    try std.testing.expect(master_after.leader == null);
    try std.testing.expectEqual(@as(u64, 0), master_after.leader_epoch);
    try std.testing.expect(!master_after.is_down);
    try std.testing.expectEqual(epoch_before + 1, sentinel.current_epoch);
}

test "SentinelState.registerReplica: adds and updates replicas" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    try sentinel.monitorMaster("mymaster", "127.0.0.1", 6379, 2);
    try sentinel.registerReplica("mymaster", "replica1", "127.0.0.2", 6380);

    var replicas = (try sentinel.getReplicas("mymaster")).?;
    try std.testing.expectEqual(@as(usize, 1), replicas.len);
    allocator.free(replicas);

    // Re-registering the same id updates in place rather than duplicating
    try sentinel.registerReplica("mymaster", "replica1", "127.0.0.2", 6390);
    replicas = (try sentinel.getReplicas("mymaster")).?;
    defer allocator.free(replicas);
    try std.testing.expectEqual(@as(usize, 1), replicas.len);
    try std.testing.expectEqual(@as(u16, 6390), replicas[0].port);
}

test "SentinelState.registerReplica: returns error for unknown master" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    const result = sentinel.registerReplica("nonexistent", "replica1", "127.0.0.2", 6380);
    try std.testing.expectError(error.MasterNotFound, result);
}

test "SentinelState.removeReplica: removes a tracked replica" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    try sentinel.monitorMaster("mymaster", "127.0.0.1", 6379, 2);
    try sentinel.registerReplica("mymaster", "replica1", "127.0.0.2", 6380);

    try sentinel.removeReplica("mymaster", "replica1");

    const replicas = (try sentinel.getReplicas("mymaster")).?;
    defer allocator.free(replicas);
    try std.testing.expectEqual(@as(usize, 0), replicas.len);
}

test "SentinelState.removeReplica: returns error for unknown replica" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    try sentinel.monitorMaster("mymaster", "127.0.0.1", 6379, 2);
    const result = sentinel.removeReplica("mymaster", "nonexistent");
    try std.testing.expectError(error.ReplicaNotFound, result);
}

test "SentinelState.getReplicas: returns null for unknown master" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    const result = try sentinel.getReplicas("nonexistent");
    try std.testing.expect(result == null);
}

// ============================================================================
// SENTINEL CKQUORUM Tests
// ============================================================================

test "SentinelState.checkQuorum: can reach quorum with sufficient sentinels" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    // Add master with quorum of 2
    try sentinel.monitorMaster("mymaster", "127.0.0.1", 6379, 2);

    // Add 1 other sentinel (total: this + 1 = 2)
    try sentinel.registerSentinel("mymaster", "s1", "127.0.0.2", 26379);

    // Check quorum
    const result = try sentinel.checkQuorum("mymaster");

    // Should be able to reach quorum (2 >= 2)
    try std.testing.expectEqual(true, result.can_reach);
    try std.testing.expectEqual(@as(usize, 1), result.known_sentinels);
    try std.testing.expectEqual(@as(u8, 2), result.quorum);
}

test "SentinelState.checkQuorum: cannot reach quorum with insufficient sentinels" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    // Add master with quorum of 3
    try sentinel.monitorMaster("mymaster", "127.0.0.1", 6379, 3);

    // Add 1 other sentinel (total: this + 1 = 2)
    try sentinel.registerSentinel("mymaster", "s1", "127.0.0.2", 26379);

    // Check quorum
    const result = try sentinel.checkQuorum("mymaster");

    // Should NOT be able to reach quorum (2 < 3)
    try std.testing.expectEqual(false, result.can_reach);
    try std.testing.expectEqual(@as(usize, 1), result.known_sentinels);
    try std.testing.expectEqual(@as(u8, 3), result.quorum);
}

test "SentinelState.checkQuorum: includes this sentinel in count" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    // Add master with quorum of 1
    try sentinel.monitorMaster("mymaster", "127.0.0.1", 6379, 1);

    // No other sentinels

    // Check quorum
    const result = try sentinel.checkQuorum("mymaster");

    // Should be able to reach quorum (this sentinel counts)
    try std.testing.expectEqual(true, result.can_reach);
    try std.testing.expectEqual(@as(usize, 0), result.known_sentinels);
    try std.testing.expectEqual(@as(u8, 1), result.quorum);
}

test "SentinelState.checkQuorum: returns error for unknown master" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    const result = sentinel.checkQuorum("nonexistent");
    try std.testing.expectError(error.MasterNotFound, result);
}

// ============================================================================
// SENTINEL FLUSHCONFIG Tests
// ============================================================================

test "SentinelState.flushConfig: writes config to file" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    // Add a master
    try sentinel.monitorMaster("mymaster", "127.0.0.1", 6379, 2);
    try sentinel.registerSentinel("mymaster", "s1", "127.0.0.2", 26379);

    // Flush config
    const config_path = "test_sentinel.conf";
    try sentinel.flushConfig(config_path);
    defer std.Io.Dir.cwd().deleteFile(std.testing.io, config_path) catch {};

    // Verify file was created
    const file = try std.Io.Dir.cwd().openFile(std.testing.io, config_path, .{});
    defer file.close(std.testing.io);

    // Read file content
    const content = try std.Io.Dir.cwd().readFileAlloc(
        std.testing.io,
        config_path,
        allocator,
        .limited(1024 * 1024),
    );
    defer allocator.free(content);

    // Verify content contains monitor directive
    try std.testing.expect(std.mem.find(u8, content, "sentinel monitor mymaster") != null);
    try std.testing.expect(std.mem.find(u8, content, "127.0.0.1 6379 2") != null);
}

test "SentinelState.flushConfig: rejects path with directory traversal" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    // Attempt to flush with .. in path
    const result = sentinel.flushConfig("../../../etc/passwd");
    try std.testing.expectError(error.InvalidPath, result);
}

test "SentinelState.flushConfig: writes multiple masters" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    // Add multiple masters
    try sentinel.monitorMaster("master1", "127.0.0.1", 6379, 2);
    try sentinel.monitorMaster("master2", "127.0.0.2", 6380, 3);

    // Flush config
    const config_path = "test_sentinel_multi.conf";
    try sentinel.flushConfig(config_path);
    defer std.Io.Dir.cwd().deleteFile(std.testing.io, config_path) catch {};

    // Read file content
    const file = try std.Io.Dir.cwd().openFile(std.testing.io, config_path, .{});
    defer file.close(std.testing.io);
    const content = try std.Io.Dir.cwd().readFileAlloc(
        std.testing.io,
        config_path,
        allocator,
        .limited(1024 * 1024),
    );
    defer allocator.free(content);

    // Verify both masters are present
    try std.testing.expect(std.mem.find(u8, content, "sentinel monitor master1") != null);
    try std.testing.expect(std.mem.find(u8, content, "sentinel monitor master2") != null);
}

// ============================================================================
// SENTINEL SET Tests
// ============================================================================

test "SentinelState.setMasterOption: sets quorum" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    try sentinel.monitorMaster("mymaster", "127.0.0.1", 6379, 2);

    // Set quorum to 5
    try sentinel.setMasterOption("mymaster", "quorum", "5");

    const master = sentinel.getMaster("mymaster").?;
    try std.testing.expectEqual(@as(u8, 5), master.quorum);
}

test "SentinelState.setMasterOption: sets down-after-milliseconds" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    try sentinel.monitorMaster("mymaster", "127.0.0.1", 6379, 2);

    // Set down-after-milliseconds to 60000
    try sentinel.setMasterOption("mymaster", "down-after-milliseconds", "60000");

    const master = sentinel.getMaster("mymaster").?;
    try std.testing.expectEqual(@as(u64, 60000), master.down_after_milliseconds);
}

test "SentinelState.setMasterOption: rejects zero quorum" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    try sentinel.monitorMaster("mymaster", "127.0.0.1", 6379, 2);

    // Attempt to set quorum to 0
    const result = sentinel.setMasterOption("mymaster", "quorum", "0");
    try std.testing.expectError(error.InvalidValue, result);

    // Quorum should remain unchanged
    const master = sentinel.getMaster("mymaster").?;
    try std.testing.expectEqual(@as(u8, 2), master.quorum);
}

test "SentinelState.setMasterOption: rejects zero down-after-milliseconds" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    try sentinel.monitorMaster("mymaster", "127.0.0.1", 6379, 2);

    // Attempt to set down-after-milliseconds to 0
    const result = sentinel.setMasterOption("mymaster", "down-after-milliseconds", "0");
    try std.testing.expectError(error.InvalidValue, result);

    // Should remain unchanged (default 30000)
    const master = sentinel.getMaster("mymaster").?;
    try std.testing.expectEqual(@as(u64, 30000), master.down_after_milliseconds);
}

test "SentinelState.setMasterOption: rejects invalid value format" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    try sentinel.monitorMaster("mymaster", "127.0.0.1", 6379, 2);

    // Attempt to set quorum to invalid string
    const result = sentinel.setMasterOption("mymaster", "quorum", "abc");
    try std.testing.expectError(error.InvalidValue, result);
}

test "SentinelState.setMasterOption: rejects unsupported option" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    try sentinel.monitorMaster("mymaster", "127.0.0.1", 6379, 2);

    // Attempt to set unsupported option
    const result = sentinel.setMasterOption("mymaster", "unknown-option", "123");
    try std.testing.expectError(error.UnsupportedOption, result);
}

test "SentinelState.setMasterOption: returns error for unknown master" {
    const allocator = std.testing.allocator;
    var sentinel = SentinelState.init(allocator, std.testing.io);
    defer sentinel.deinit();

    const result = sentinel.setMasterOption("nonexistent", "quorum", "3");
    try std.testing.expectError(error.MasterNotFound, result);
}
