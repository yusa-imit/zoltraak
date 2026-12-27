//! A server that is one of a group: several servers, on a machine each, that have the same data.
//!
//!     zoltraak --raft-id 1 --raft-nodes 1=10.0.0.1:6379,2=10.0.0.2:6379,3=10.0.0.3:6379
//!
//! One of them leads and runs all commands. What a command has changed goes into a log that the
//! servers agree on, in the form of the append-only log (`storage/aof.zig`), and the client gets
//! its reply when most of them have it on their disks. The others apply the same records. If the
//! leader goes, another one that has all of these takes its place, after about `raft-timeout`. So
//! as long as most of the servers are there, nothing is lost that a client was told of, and no
//! client reads something that is old. The agreement is synod's: see its `docs/adr/0013`.
//!
//! The leader changes its data before the log has the record. If another one leads before most of
//! the servers have it, the change has to be undone: then this server starts again from its last
//! snapshot and the log. Nobody has been told of the change, as all replies wait.
//!
//! The group has its log in `raftdir`, and no append-only log. The users and the settings are not
//! part of the data: each server has its own.
//!
//! Allocation: `raft-log-size` twice, for the log is in memory too, and some buffers. None of it
//! counts for `maxmemory`.

const std = @import("std");
const aof_file = @import("storage/aof_file.zig");
const aof_mod = @import("storage/aof.zig");
const clock = @import("utils/clock.zig");
const persistence = @import("storage/persistence.zig");
const restore_mod = @import("restore.zig");
const synod = @import("synod");
const synod_strata = @import("synod_strata");

const Allocator = std.mem.Allocator;
const Application = synod.host.Application;
const Host = synod.host.Host;
const Io = std.Io;
const Config = @import("storage/config.zig").Config;
const NodeId = synod.types.NodeId;
const Persistence = persistence.Persistence;
const Position = synod.host.Position;
const Replay = restore_mod.Replay;
const Server = @import("server.zig").Server;
const StateMachine = synod.interfaces.StateMachine;
const assert = std.debug.assert;

/// In the directory where the server was started.
pub const default_path = "raftdir";

/// How many servers a group can have.
pub const nodes_max = 7;

/// What `raft-nodes` adds to the port for clients to get the one for the group, if it says no
/// other. Redis Cluster has the same rule.
const port_distance = 10_000;

/// One of the servers.
pub const Node = struct {
    id: u32,
    host: []const u8,
    /// For clients.
    port: u16,
    /// For the others of the group.
    group_port: u16,
};

pub const Options = struct {
    id: u32,
    /// In the order of their numbers. The texts belong to whoever has made this.
    nodes: []const Node,
    /// The same for all servers of the group, and another for every other group that they could
    /// reach. A server takes nothing from another group.
    name: []const u8,
    /// How long nobody has to hear the leader before another one takes its place.
    timeout_ms: u32,
    log_bytes_max: u32,
    /// Where the log and the snapshots are.
    path: []const u8 = default_path,
    /// Without it a power failure can take what the server has promised. For tests.
    has_sync: bool = true,

    /// Read the setting `raft-nodes`: ID=HOST:PORT, with commas between them. PORT is for clients,
    /// and PORT@OTHER names the one for the group as well.
    pub fn parseNodes(arena: Allocator, text: []const u8) ![]const Node {
        var nodes: std.ArrayList(Node) = .empty;
        var entries = std.mem.splitScalar(u8, text, ',');
        while (entries.next()) |entry_text| {
            const entry = std.mem.trim(u8, entry_text, " ");
            const equals = std.mem.findScalar(u8, entry, '=') orelse return error.InvalidNodes;
            const id = std.fmt.parseInt(u32, entry[0..equals], 10) catch
                return error.InvalidNodes;
            const address = entry[equals + 1 ..];
            const colon = std.mem.findScalarLast(u8, address, ':') orelse
                return error.InvalidNodes;
            const ports = address[colon + 1 ..];
            const at = std.mem.findScalar(u8, ports, '@');
            const port = std.fmt.parseInt(u16, ports[0 .. at orelse ports.len], 10) catch
                return error.InvalidNodes;
            const group_port = if (at) |place|
                std.fmt.parseInt(u16, ports[place + 1 ..], 10) catch return error.InvalidNodes
            else
                std.math.add(u16, port, port_distance) catch return error.InvalidNodes;
            const host = std.mem.trim(u8, address[0..colon], "[]");
            if (id == 0 or port == 0 or group_port == 0 or port == group_port) {
                return error.InvalidNodes;
            }
            if (Io.net.IpAddress.parse(host, port)) |_| {} else |_| {
                _ = Io.net.HostName.init(host) catch return error.InvalidNodes;
            }
            try nodes.append(arena, .{
                .id = id,
                .host = host,
                .port = port,
                .group_port = group_port,
            });
        }
        if (nodes.items.len > nodes_max) return error.TooManyNodes;
        std.mem.sort(Node, nodes.items, {}, isBefore);
        for (nodes.items[1..], nodes.items[0 .. nodes.items.len - 1]) |node, before| {
            if (node.id == before.id) return error.InvalidNodes;
        }
        return nodes.items;
    }

    fn isBefore(_: void, a: Node, b: Node) bool {
        return a.id < b.id;
    }

    /// Read the settings that begin with `raft-`. Returns null if there is no group. If something
    /// is wrong with them, `problem` has a sentence about it.
    pub fn read(arena: Allocator, config: *Config, problem: *Io.Writer) !?Options {
        const nodes_text = (try config.text(arena, "raft-nodes")).?;
        if (nodes_text.len == 0) return null;
        const nodes = parseNodes(arena, nodes_text) catch |err| {
            switch (err) {
                error.OutOfMemory => return err,
                error.TooManyNodes => try problem.print(
                    "raft-nodes has more than {d} servers",
                    .{nodes_max},
                ),
                error.InvalidNodes => try problem.writeAll("raft-nodes has to name each server " ++
                    "of the group once, like this: 1=10.0.0.1:6379,2=10.0.0.2:6379," ++
                    "3=10.0.0.3:6379"),
            }
            return error.InvalidOptions;
        };
        const self: Options = .{
            .id = @intCast(config.count("raft-id")),
            .nodes = nodes,
            .name = (try config.text(arena, "raft-name")).?,
            .timeout_ms = @intCast(config.count("raft-timeout")),
            .log_bytes_max = std.math.lossyCast(u32, config.count("raft-log-size")),
        };
        const own = self.find(self.id) orelse {
            try problem.print("raft-id is {d}, which raft-nodes does not have", .{self.id});
            return error.InvalidOptions;
        };
        const port = config.count("port");
        if (own.port != port) {
            try problem.print(
                "raft-nodes says that this server, {d}, has port {d}, but it has {d}",
                .{ own.id, own.port, port },
            );
            return error.InvalidOptions;
        }
        return self;
    }

    pub fn find(self: *const Options, id: u64) ?*const Node {
        for (self.nodes) |*node| if (node.id == id) return node;
        return null;
    }

    /// The longest record that the group takes: what the commands of one turn have changed. The log
    /// has to hold two of them and what gathers meanwhile in its last quarter.
    pub fn recordLenMax(self: *const Options) u32 {
        return self.log_bytes_max / 8 - gather_len_max - 2 * limits.entry_bytes_max;
    }
};

/// How much may wait for the disk before commands wait too.
const gather_len_max = 512 * 1024;

const limits: synod.types.Message.Limits = .{
    .entries_max = 16,
    .entry_bytes_max = 128 * 1024,
    .snapshot_bytes_max = synod.host.snapshot_bytes,
};

const entries_max = 1 << 17;
const ticks_per_timeout = 20;

/// What a client has to wait for before it may get the replies that are ready.
pub const Awaited = struct {
    position: Position,
    /// Whether some reply says what the data was. Then it must be sure that this server still led
    /// when it looked. What it has written later itself shows that too, once the others have it.
    has_read: bool,
};

/// A server of its own must not start where one of a group has its data: it would seem to work,
/// with nothing in it. Logs the reason.
pub fn refuseData(io: Io) !void {
    Io.Dir.cwd().access(io, default_path, .{}) catch return;
    std.log.err("{s} has the data of a server that is one of a group. Start it with raft-nodes, " ++
        "or another server in a directory of its own.", .{default_path});
    return error.DataOfGroup;
}

/// The same the other way round.
fn refuseOldData(io: Io, group_path: []const u8) !void {
    const cwd = Io.Dir.cwd();
    // It has been started here before, so any snapshot is one that SAVE has made
    if (cwd.access(io, group_path, .{})) return else |_| {}
    const paths: [3][]const u8 =
        .{ aof_mod.default_path, aof_file.default_path, persistence.default_path };
    for (paths) |path| {
        cwd.access(io, path, .{}) catch continue;
        std.log.err("{s} has data that the others of the group do not have. Start each server " ++
            "of a new group in an empty directory.", .{path});
        return error.DataOfOneServer;
    }
}

pub const Group = struct {
    gpa: Allocator,
    io: Io,
    server: *Server,
    options: Options,
    directories: [2]Io.Dir,
    log: synod_strata.DiskLog,
    transport: synod.tcp.Transport,
    host: Host,
    replay: Replay,
    listener: Io.net.Server = undefined,
    tasks: Io.Group = .init,
    /// The log or the data have failed, so the server ends.
    failure: ?anyerror = null,

    // For whoever has the turn.
    /// Who led when the role of the server was set last.
    leadership: synod.host.Leadership,
    /// The last one that this server knows to have led.
    leader_last: ?*const Node = null,
    /// How many keys had expired when the log was last told what time it is.
    expired_told_count: u64 = 0,

    const nobody: synod.host.Leadership = .{ .term = .zero, .leader = .none, .ready = false };

    /// Open the log, and bring the data back that it leads to. The databases of `server` are empty
    /// before. `gpa` is not the one of the server, whose memory has a limit.
    pub fn open(gpa: Allocator, server: *Server, options: *const Options) !*Group {
        const io = server.io;
        assert(options.find(options.id) != null);
        try refuseOldData(io, options.path);
        const self = try gpa.create(Group);
        errdefer gpa.destroy(self);
        const directories = try openDirectories(io, options.path);
        errdefer for (directories) |directory| directory.close(io);
        self.* = .{
            .gpa = gpa,
            .io = io,
            .server = server,
            .options = options.*,
            .directories = directories,
            .log = undefined,
            .transport = undefined,
            .host = undefined,
            .replay = undefined,
            .leadership = nobody,
        };
        server.repl.group = self;
        server.repl.role = .replica;
        errdefer server.repl.group = null;
        try self.log.open(io, gpa, directories[0], .{
            .limits = .{
                .entries_max = entries_max,
                .data_bytes_max = options.log_bytes_max,
                .snapshot_bytes_max = limits.snapshot_bytes_max,
            },
            .sync_policy = if (options.has_sync) .full_fsync else .none,
            .segment_bytes_max = @max(options.log_bytes_max / 4, 4 * 1024 * 1024),
        });
        errdefer self.log.close(gpa);
        try self.transport.init(io, gpa, &.{
            .cluster = std.hash.XxHash64.hash(0, options.name),
            .self = nodeId(options.id),
            .limits = limits,
            .peers_max = nodes_max - 1,
            .retry_ms_max = @max(50, options.timeout_ms / 4),
            .ping_ms = options.timeout_ms,
            .silence_ms = options.timeout_ms * 5,
        });
        errdefer self.transport.deinit(gpa);
        const sink: aof_mod.Sink = .{
            .context = self,
            .append = appendRecord,
            .record_len_max = options.recordLenMax(),
            .fail = failRecord,
        };
        const aof = try aof_mod.Aof.forGroup(server.allocator, io, sink);
        errdefer aof.close();
        try self.replay.init(server, null);
        errdefer self.replay.deinit();
        try self.initHost();
        server.aof = aof;
        return self;
    }

    fn openDirectories(io: Io, path: []const u8) ![2]Io.Dir {
        const parent = try Io.Dir.cwd().createDirPathOpen(io, path, .{});
        defer parent.close(io);
        const options: Io.Dir.CreateDirPathOpenOptions = .{ .open_options = .{ .iterate = true } };
        const log = try parent.createDirPathOpen(io, "log", options);
        errdefer log.close(io);
        return .{ log, try parent.createDirPathOpen(io, "snapshots", options) };
    }

    fn initHost(self: *Group) !void {
        const options = &self.options;
        var voters: [nodes_max]NodeId = undefined;
        for (options.nodes, voters[0..options.nodes.len]) |node, *voter| voter.* = nodeId(node.id);
        try self.host.init(self.io, self.gpa, &.{
            .raft = .{
                .id = nodeId(options.id),
                .protocol_version = synod.types.protocol_version_current,
                .election_ticks = ticks_per_timeout,
                .heartbeat_ticks = 2,
                .voters_max = nodes_max,
                .learners_max = 1,
                .inflight_max = 64,
                .log_entries_max = entries_max,
                .log_bytes_max = options.log_bytes_max,
                .snapshot_entries_min = entries_max / 4 * 3,
                .snapshot_trailing = entries_max / 16,
                .reads_max = 64,
                .message_limits = limits,
            },
            .tick_ms = @max(1, options.timeout_ms / ticks_per_timeout),
            .record_bytes_max = options.recordLenMax(),
            .gather_bytes_max = gather_len_max,
            .ahead = true,
            .files_sync = options.has_sync,
        }, &.{
            .voters = voters[0..options.nodes.len],
            .voters_outgoing = &.{},
            .learners = &.{},
        }, .{
            .store = self.log.store(),
            .transport = .init(&self.transport),
            .file_transport = .init(&self.transport),
            .dir = self.directories[1],
            .application = .{ .ptr = self, .vtable = &.{
                .enter = enter,
                .leave = leave,
                .apply = apply,
                .hold = hold,
                .restore = restore,
            } },
        });
    }

    fn nodeId(id: u32) NodeId {
        assert(id != 0);
        return @fromBackingInt(@as(u64, id));
    }

    /// Precondition: not running.
    pub fn close(self: *Group) void {
        const gpa = self.gpa;
        self.server.repl.group = null;
        self.host.deinit(gpa);
        self.replay.deinit();
        self.transport.deinit(gpa);
        self.log.close(gpa);
        for (self.directories) |directory| directory.close(self.io);
        gpa.destroy(self);
    }

    /// Meet the others of the group.
    pub fn start(self: *Group) !void {
        const io = self.io;
        const own = self.options.find(self.options.id).?;
        const address = try Io.net.IpAddress.parse(self.server.config.host, own.group_port);
        self.listener = try listener_mod.listen(io, address, 128);
        errdefer self.listener.deinit(io);
        for (self.options.nodes) |node| {
            if (node.id == own.id) continue;
            try self.transport.peer_set(nodeId(node.id), try addressOf(&node));
        }
        errdefer self.end();
        try self.tasks.concurrent(io, run, .{self});
        try self.tasks.concurrent(io, followLeadership, .{self});
        try self.transport.start(&self.listener, self.host.receiver());
    }

    const listener_mod = @import("network/listener.zig");

    fn addressOf(node: *const Node) !synod.tcp.Address {
        if (Io.net.IpAddress.parse(node.host, node.group_port)) |address| {
            return .{ .ip = address };
        } else |_| {}
        const host = try Io.net.HostName.init(node.host);
        return .{ .name = .{ .host = host, .port = node.group_port } };
    }

    /// Leave the group for now. Whoever waits for it gets an error.
    pub fn stop(self: *Group) void {
        self.end();
        self.listener.deinit(self.io);
    }

    fn end(self: *Group) void {
        // First, as what has arrived waits for the host
        self.transport.stop();
        self.host.stop();
        self.tasks.cancel(self.io);
    }

    fn run(self: *Group) Io.Cancelable!void {
        self.host.run() catch |err| {
            if (err == error.Canceled) return error.Canceled;
            const cause = self.log.fault orelse err;
            std.log.err("the log of the group has failed, so the server ends: {t}", .{cause});
            self.failure = cause;
            self.server.endNow();
        };
    }

    // ---- what the server asks, with the turn ---------------------------------------------------

    /// Whether a client may run a command now. If not, `awaitRoom` waits without the turn until
    /// that has changed. Sets the role of the server.
    pub fn admits(self: *Group) bool {
        // A script that lends the turn is not done, and what it does belongs to the old role
        if (self.server.turn.isLent()) return true;
        self.updateRole();
        const has_room = self.host.admission() != .wait_for_room;
        if (has_room) self.server.turn.holds_waits = false;
        return has_room;
    }

    /// Wait until less is on its way to the disk. It need not be the turn of whoever calls this.
    pub fn awaitRoom(self: *Group) Io.Cancelable!void {
        self.host.room_wait() catch |err| switch (err) {
            error.Canceled => return error.Canceled,
            // Then nothing has to go there
            error.NotLeader, error.HostStopped => {},
            error.RecordTooLong, error.OutOfMemory => unreachable, // it appends nothing
        };
    }

    /// Give the log what has happened since the turn has begun. Without memory for that, or if
    /// this server does not lead any more, it will be undone.
    pub fn recordTurn(self: *Group) error{NotRecorded}!void {
        const aof = self.server.aof.?;
        self.noteExpired(aof);
        if (aof.dirty) aof.commit(self.server.databases) catch return error.NotRecorded;
    }

    /// What a client has to wait for that has just run a command. Null if this server leads no
    /// more, so that nobody can say whether what the client has seen will stay.
    pub fn awaited(self: *Group, has_recorded: bool) ?Awaited {
        const position = self.host.position_now() catch return null;
        return .{ .position = position, .has_read = !has_recorded };
    }

    /// Wait until what a client has seen and done is there for good. Returns false if nobody can
    /// say. Whoever calls this must not have the turn.
    pub fn settle(self: *Group, what: *const Awaited) Io.Cancelable!bool {
        self.host.wait(what.position, settle_timeout) catch |err| return failOf(err);
        if (what.has_read) self.host.read_barrier() catch |err| return failOf(err);
        return true;
    }

    fn failOf(err: anyerror) Io.Cancelable!bool {
        return if (err == error.Canceled) error.Canceled else false;
    }

    /// If most of the servers are gone, a client learns of it after a while.
    const settle_timeout: Io.Timeout = .{
        .duration = .{ .raw = .fromSeconds(10), .clock = .awake },
    };

    /// Tell the log that keys have expired if nobody has yet, as a client may have seen that they
    /// are gone. The others remove them too then, and if another one leads next its clock may be
    /// behind.
    fn noteExpired(self: *Group, aof: *aof_mod.Aof) void {
        const server = self.server;
        const count = server.state.expired_keys.load(.monotonic);
        if (count == self.expired_told_count) return;
        self.expired_told_count = count;
        // The others are told until when they may remove keys, and a record says that anyway
        const is_known = aof.dirty or server.repl.role == .replica;
        if (!is_known) aof.appendTime(server.databases[0].nowMs());
    }

    /// Where this server is in the log.
    pub const State = struct {
        term: u64,
        last_index: u64,
        commit_index: u64,
        applied_index: u64,
        snapshot_index: u64,
    };

    pub fn state(self: *Group) State {
        const node = self.host.status_now().node;
        return .{
            .term = @backingInt(node.term),
            .last_index = @backingInt(node.last_index),
            .commit_index = @backingInt(node.commit_index),
            .applied_index = @backingInt(node.applied_index),
            .snapshot_index = @backingInt(node.snapshot_index),
        };
    }

    /// Another server, as the one that leads sees it.
    pub const Other = struct {
        node: *const Node,
        /// How much of the log it has on its disk.
        matched_index: u64,
        silent_ms: u64,
        /// Whether it has said something within `raft-timeout`.
        is_there: bool,
    };

    pub const OthersBuffer = [nodes_max]Other;

    /// The other servers, or none if this one does not lead.
    pub fn others(self: *Group, buffer: *OthersBuffer) []Other {
        var peers_buffer: [synod.raft.peers_max]synod.raft.Peer = undefined;
        var count: usize = 0;
        for (self.host.peers_progress(&peers_buffer)) |*peer| {
            const node = self.options.find(@backingInt(peer.id)) orelse continue;
            buffer[count] = .{
                .node = node,
                .matched_index = @backingInt(peer.matched),
                .silent_ms = peer.silent_ticks * self.host.options.tick_ms,
                .is_there = peer.silent_ticks < ticks_per_timeout,
            };
            count += 1;
        }
        return buffer[0..count];
    }

    /// Take over the role that the group has given to this server.
    fn updateRole(self: *Group) void {
        const server = self.server;
        const is_primary = server.repl.role == .primary;
        // This is the usual case, and `leads` costs next to nothing
        if (is_primary and self.host.leads()) return;
        const now = self.host.leadership();
        if (std.meta.eql(now, self.leadership)) return;
        self.leadership = now;
        const leader = self.leaderNow();
        if (leader) |node| self.tellLeader(node);
        if (is_primary) {
            std.log.info("this server leads the group no more", .{});
            server.repl.role = .replica;
            // They have to find the new leader, even if it is this one again: they may have missed
            // messages meanwhile, and nobody can tell what became of what they have done last
            server.dropClients();
        }
        if (now.ready) {
            std.log.info("this server leads the group now, term {d}", .{@backingInt(now.term)});
            server.repl.role = .primary;
            server.repl.link = .up;
            return;
        }
        const has_leader = leader != null and leader.?.id != self.options.id;
        server.repl.link = if (has_leader) .up else .down;
        if (has_leader) server.repl.setPrimary(leader.?.host, leader.?.port) catch
            std.log.warn("No memory for the address of the leader", .{});
    }

    /// The server that leads, if this one knows of any.
    pub fn leaderNow(self: *const Group) ?*const Node {
        return self.options.find(@backingInt(self.leadership.leader));
    }

    /// Tell the clients that listen what they would hear from a Sentinel.
    fn tellLeader(self: *Group, node: *const Node) void {
        const before = self.leader_last orelse node;
        self.leader_last = node;
        if (node == before) return;
        const gpa = self.gpa;
        const message = std.fmt.allocPrint(gpa, "{s} {s} {d} {s} {d}", .{
            self.options.name, before.host, before.port, node.host, node.port,
        }) catch return std.log.warn("No memory to say that another server leads", .{});
        defer gpa.free(message);
        _ = self.server.pubsub.publish("+switch-master", message) catch
            std.log.warn("No memory to say that another server leads", .{});
    }

    /// Sets the role also while no client runs a command.
    fn followLeadership(self: *Group) Io.Cancelable!void {
        var seen = nobody;
        while (true) {
            seen = self.host.leadership_wait(&seen) catch |err| switch (err) {
                error.HostStopped => return,
                error.Canceled => return error.Canceled,
            };
            try self.server.turn.take();
            defer self.server.turn.pass();
            self.updateRole();
            // Whoever listens hears of it now, and not when someone else sends a command
            self.server.deliver(null);
        }
    }

    // ---- where the records of the server go: `aof.Sink` ----------------------------------------

    fn appendRecord(context: *anyopaque, record: []const u8) error{NotRecorded}!void {
        const self: *Group = @ptrCast(@alignCast(context));
        self.noteTime(self.server.databases[0].nowMs());
        _ = self.host.append_now(record) catch |err| {
            if (err != error.NotLeader) std.log.warn(
                "a command has changed what the log cannot take, so this is undone: {t}",
                .{err},
            );
            return error.NotRecorded;
        };
        const turn = &self.server.turn;
        turn.has_recorded = true;
        turn.holds_waits = self.host.admission() == .wait_for_room;
    }

    fn failRecord(context: *anyopaque) void {
        const self: *Group = @ptrCast(@alignCast(context));
        std.log.warn("No memory to tell the log what a command has changed: this is undone", .{});
        self.host.append_failed();
    }

    fn noteTime(self: *Group, time_ms: i64) void {
        const turn_clock = &self.server.turn.clock;
        turn_clock.least_ms = @max(turn_clock.least_ms, time_ms);
    }

    // ---- what the group asks: `synod.host.Application` -----------------------------------------

    fn enter(ptr: *anyopaque) void {
        const self: *Group = @ptrCast(@alignCast(ptr));
        self.server.turn.takeUncancelable();
    }

    fn leave(ptr: *anyopaque) void {
        const self: *Group = @ptrCast(@alignCast(ptr));
        self.server.turn.pass();
    }

    fn apply(ptr: *anyopaque, record: []const u8) StateMachine.ApplyError!void {
        const self: *Group = @ptrCast(@alignCast(ptr));
        self.replay.runRecord(record) catch |err| {
            std.log.err("could not apply a record of the group: {t}", .{err});
            return error.StateMachineFailed;
        };
        const time_ms = self.replay.time_ms orelse return;
        self.noteTime(time_ms);
        self.server.repl.applied_until_ms = time_ms;
    }

    /// The data at some moment, to be written into a snapshot.
    const Copy = struct {
        /// Of the last record before it.
        time_ms: i64,
        bytes: []u8,

        /// It is not for long. If it counted for `maxmemory`, keys would have to go for it.
        const allocator = std.heap.page_allocator;

        fn write(ptr: *anyopaque, writer: *Io.Writer) Io.Writer.Error!void {
            const self: *Copy = @ptrCast(@alignCast(ptr));
            Persistence.seal(self.bytes);
            try writer.writeInt(i64, self.time_ms, .little);
            try writer.writeAll(self.bytes);
        }

        fn release(ptr: *anyopaque) void {
            const self: *Copy = @ptrCast(@alignCast(ptr));
            allocator.free(self.bytes);
            allocator.destroy(self);
        }
    };

    fn hold(ptr: *anyopaque) StateMachine.ApplyError!Application.Held {
        const self: *Group = @ptrCast(@alignCast(ptr));
        const turn_clock = &self.server.turn.clock;
        const time_ms = turn_clock.least_ms;
        // A key that has expired since may still be needed: the records after this one are run at
        // their own times
        turn_clock.stopped_ms = time_ms;
        defer turn_clock.go();
        const copy = Copy.allocator.create(Copy) catch return error.StateMachineFailed;
        errdefer Copy.allocator.destroy(copy);
        const bytes = Persistence.collect(self.server.databases, Copy.allocator) catch |err| {
            std.log.err("could not make a snapshot for the group: {t}", .{err});
            return error.StateMachineFailed;
        };
        copy.* = .{ .time_ms = time_ms, .bytes = bytes };
        return .{ .ptr = copy, .vtable = &.{ .write = Copy.write, .release = Copy.release } };
    }

    /// Start again from a snapshot, or from nothing.
    fn restore(ptr: *anyopaque, reader: ?*Io.Reader) StateMachine.RestoreError!void {
        const self: *Group = @ptrCast(@alignCast(ptr));
        const server = self.server;
        const databases = server.databases;
        for (databases) |*storage| storage.destroyAll(.now);
        defer {
            server.state.tracking.everythingChanged();
            server.turn.everythingChanged();
        }
        if (reader == null) std.log.info("the data starts from nothing and the log", .{});
        const allocator = Copy.allocator;
        const from = reader orelse return self.restoreBytes(null);
        const time_ms = try from.takeInt(i64, .little);
        const bytes = from.allocRemaining(allocator, .unlimited) catch |err| switch (err) {
            error.ReadFailed => return error.ReadFailed,
            error.OutOfMemory, error.StreamTooLong => return error.StateMachineFailed,
        };
        defer allocator.free(bytes);
        self.noteTime(time_ms);
        server.repl.applied_until_ms = time_ms;
        server.turn.clock.stopped_ms = time_ms;
        defer server.turn.clock.go();
        return self.restoreBytes(bytes);
    }

    fn restoreBytes(self: *Group, bytes: ?[]const u8) StateMachine.RestoreError!void {
        const databases = self.server.databases;
        const snapshot = bytes orelse {
            Persistence.clearLibraries(databases) catch return error.StateMachineFailed;
            return;
        };
        const count = Persistence.loadFromBytes(databases, snapshot) catch |err| {
            std.log.err("could not load a snapshot of the group: {t}", .{err});
            return switch (err) {
                error.OutOfMemory => error.StateMachineFailed,
                else => error.StateMachineSnapshotInvalid,
            };
        };
        std.log.info("loaded a snapshot of the group with {d} keys", .{count});
    }
};

test "the servers of a group are read from one text" {
    const testing = std.testing;
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const text = "2=db-2:6379, 1=10.0.0.1:6379@7000,3=[::1]:6380";
    const nodes = try Options.parseNodes(arena, text);
    try testing.expectEqualDeep(@as([]const Node, &.{
        .{ .id = 1, .host = "10.0.0.1", .port = 6379, .group_port = 7000 },
        .{ .id = 2, .host = "db-2", .port = 6379, .group_port = 16379 },
        .{ .id = 3, .host = "::1", .port = 6380, .group_port = 16380 },
    }), nodes);
    for ([_][]const u8{
        "",            "1",       "1=a",     "1=a:b",
        "0=a:1",       "1=:1",    "1=a:1,",  "1=a:1,1=b:1",
        "1=a:60000",   "1=a:1@1", "1=a:1@0", "x=a:1",
        "1=a:1 2=b:1", "1=a:0",
    }) |wrong| {
        try testing.expectError(error.InvalidNodes, Options.parseNodes(arena, wrong));
    }
    const many = "1=a:1,2=a:2,3=a:3,4=a:4,5=a:5,6=a:6,7=a:7,8=a:8";
    try testing.expectError(error.TooManyNodes, Options.parseNodes(arena, many));
}
