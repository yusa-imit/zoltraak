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
//! Servers can come and go while the group works (`group_nodes.zig`). The one that leads takes a
//! new one in when it has caught up: see `synod.host.Host.members_want`.
//!
//! The group has its log in `raftdir`, and no append-only log. The users and the settings are not
//! part of the data: each server has its own.
//!
//! Allocation: `raft-log-size` twice, for the log is in memory too, and some buffers. None of it
//! counts for `maxmemory`.

const std = @import("std");
const DataCopy = @import("storage/data_copy.zig").DataCopy;
const aof_file = @import("storage/aof_file.zig");
const aof_mod = @import("storage/aof.zig");
const clock = @import("utils/clock.zig");
const group_nodes = @import("group_nodes.zig");
const persistence = @import("storage/persistence.zig");
const restore_mod = @import("restore.zig");
const synod = @import("synod");
const synod_strata = @import("synod_strata");

const Allocator = std.mem.Allocator;
const Application = synod.host.Application;
const Host = synod.host.Host;
const Io = std.Io;
const Config = @import("storage/config.zig").Config;
const Node = group_nodes.Node;
const NodeId = synod.types.NodeId;
const Nodes = group_nodes.Nodes;
const Persistence = persistence.Persistence;
const Position = synod.host.Position;
const Replay = restore_mod.Replay;
const Server = @import("server.zig").Server;
const StateMachine = synod.interfaces.StateMachine;
const assert = std.debug.assert;
const nodes_max = group_nodes.nodes_max;

/// In the directory where the server was started.
pub const default_path = "raftdir";

/// Who this server is, and the list that it began with, next to the log. What `raft-nodes` says
/// later does not count: it would make a group of its own out of some of the servers.
const first_nodes_path = "server";

pub const Options = struct {
    id: u32,
    /// What `raft-nodes` says. It has this server.
    nodes: Nodes,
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

    /// Read the settings that begin with `raft-`. Returns null if there is no group. If something
    /// is wrong with them, `problem` has a sentence about it.
    pub fn read(arena: Allocator, config: *Config, problem: *Io.Writer) !?Options {
        const nodes_text = (try config.text(arena, "raft-nodes")).?;
        if (nodes_text.len == 0) return null;
        const nodes = Nodes.parse(arena, nodes_text) catch |err| {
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
        const own = nodes.find(self.id) orelse {
            try problem.print("raft-id is {d}, which raft-nodes does not have", .{self.id});
            return error.InvalidOptions;
        };
        const joining_count = nodes.count(.joining);
        if (joining_count > @intFromBool(own.state == .joining) or nodes.count(.leaving) > 0) {
            try problem.writeAll("only this server can have a + in raft-nodes, which says that " ++
                "it comes into a group that the others make up");
            return error.InvalidOptions;
        }
        if (nodes.count(.member) == 0) {
            try problem.writeAll("raft-nodes has no server that is in the group already");
            return error.InvalidOptions;
        }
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
    /// The servers, as the data of the group says.
    nodes: Nodes,
    /// What they were when this server started for the first time.
    nodes_first: Nodes,
    /// Who led when the role of the server was set last.
    leadership: synod.host.Leadership,
    /// The number of the last one that this server knows to have led, or 0.
    leader_last: u32 = 0,
    /// How many keys had expired when the log was last told what time it is.
    expired_told_count: u64 = 0,

    const nobody: synod.host.Leadership = .{ .term = .zero, .leader = .none, .ready = false };

    /// Open the log, and bring the data back that it leads to. The databases of `server` are empty
    /// before. `gpa` is not the one of the server, whose memory has a limit.
    pub fn open(gpa: Allocator, server: *Server, options: *const Options) !*Group {
        const io = server.io;
        assert(options.nodes.find(options.id) != null);
        try refuseOldData(io, options.path);
        const self = try gpa.create(Group);
        errdefer gpa.destroy(self);
        const directories = try openDirectories(io, options.path);
        errdefer for (directories) |directory| directory.close(io);
        const nodes_first = try firstNodes(gpa, io, options);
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
            .nodes = undefined,
            .nodes_first = nodes_first,
            .leadership = nobody,
        };
        errdefer self.nodes_first.deinit(gpa);
        self.nodes = try nodes_first.clone(gpa);
        errdefer self.nodes.deinit(gpa);
        self.options.nodes = try options.nodes.clone(gpa);
        errdefer self.options.nodes.deinit(gpa);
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
            // This server need not be one of them
            .peers_max = nodes_max,
            .retry_ms_max = @max(50, options.timeout_ms / 4),
            .ping_ms = options.timeout_ms,
            .silence_ms = options.timeout_ms * 5,
        });
        errdefer self.transport.deinit(gpa);
        try self.reachNodes(null);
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
        errdefer self.host.deinit(gpa);
        self.wantNodes();
        server.aof = aof;
        return self;
    }

    fn openDirectories(io: Io, path: []const u8) ![2]Io.Dir {
        const parent = try Io.Dir.cwd().createDirPathOpen(io, path, .{});
        defer parent.close(io);
        // If a power failure took its name away, the server would come back without all that it
        // has agreed to
        try persistence.syncDirectoryOf(io, path);
        const options: Io.Dir.CreateDirPathOpenOptions = .{ .open_options = .{ .iterate = true } };
        const log = try parent.createDirPathOpen(io, "log", options);
        errdefer log.close(io);
        return .{ log, try parent.createDirPathOpen(io, "snapshots", options) };
    }

    /// The list with which this server started for the first time. If that is now, remember it.
    fn firstNodes(gpa: Allocator, io: Io, options: *const Options) !Nodes {
        var path_buffer: [Io.Dir.max_path_bytes]u8 = undefined;
        const path = try std.fmt.bufPrint(&path_buffer, "{s}/{s}", .{
            options.path, first_nodes_path,
        });
        var buffer: [32 + Nodes.record_len_max]u8 = undefined;
        const found = Io.Dir.cwd().readFile(io, path, &buffer) catch |err| {
            if (err != error.FileNotFound) return err;
            var record: [Nodes.record_len_max]u8 = undefined;
            const text = try std.fmt.bufPrint(&buffer, "{d} {s}", .{
                options.id, options.nodes.record(&record),
            });
            try persistence.replaceFile(io, path, text);
            return options.nodes.clone(gpa);
        };
        return readFirstNodes(gpa, options, found) catch |err| {
            if (err == error.InvalidNodes) std.log.err("{s} is damaged", .{path});
            return err;
        };
    }

    fn readFirstNodes(gpa: Allocator, options: *const Options, found: []const u8) !Nodes {
        const space = std.mem.findScalar(u8, found, ' ') orelse return error.InvalidNodes;
        const id = std.fmt.parseInt(u32, found[0..space], 10) catch return error.InvalidNodes;
        if (id != options.id) return error.DataOfAnotherServer;
        return Nodes.parseRecord(gpa, found[space + 1 ..]);
    }

    fn initHost(self: *Group) !void {
        const options = &self.options;
        var voters: [nodes_max]NodeId = undefined;
        var voters_len: usize = 0;
        for (self.nodes_first.all()) |*node| {
            if (node.state != .member) continue;
            voters[voters_len] = nodeId(node.id);
            voters_len += 1;
        }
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
            .voters = voters[0..voters_len],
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
        self.nodes.deinit(gpa);
        self.nodes_first.deinit(gpa);
        self.options.nodes.deinit(gpa);
        self.log.close(gpa);
        for (self.directories) |directory| directory.close(self.io);
        gpa.destroy(self);
    }

    /// Meet the others of the group.
    pub fn start(self: *Group) !void {
        const io = self.io;
        const port = self.options.nodes.find(self.options.id).?.group_port;
        const address = try Io.net.IpAddress.parse(self.server.config.host, port);
        self.listener = try listener_mod.listen(io, address, 128);
        errdefer self.listener.deinit(io);
        errdefer self.end();
        try self.tasks.concurrent(io, run, .{self});
        try self.tasks.concurrent(io, followLeadership, .{self});
        try self.tasks.concurrent(io, followMembers, .{self});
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
            const node = self.nodes.find(@backingInt(peer.id)) orelse continue;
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
        return self.nodes.find(@backingInt(self.leadership.leader));
    }

    /// The last one that this server knows to have led, if it is still in the group.
    pub fn leaderBefore(self: *const Group) ?*const Node {
        return self.nodes.find(self.leader_last);
    }

    /// Tell the clients that listen what they would hear from a Sentinel.
    fn tellLeader(self: *Group, node: *const Node) void {
        const before = self.leaderBefore() orelse node;
        self.leader_last = node.id;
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

    // ---- the servers of the group, with the turn -----------------------------------------------

    /// What the group knows of one of its servers.
    pub const Membership = enum {
        /// It has a vote, and the group can go on with it in the place of another one.
        voter,
        /// It gets the data, and becomes a voter when it has caught up. That takes the majority of
        /// those that were there before: until it is one, none of them can go for its sake.
        joining,
        /// The others are about to do without it.
        leaving,
    };

    /// The servers that have a vote. Of the others a client could get old data for long.
    pub fn votersOf(self: *Group, buffer: *[nodes_max]*const Node) []*const Node {
        var len: usize = 0;
        for (self.nodes.all()) |*node| {
            if (self.membershipOf(node) != .voter) continue;
            buffer[len] = node;
            len += 1;
        }
        return buffer[0..len];
    }

    /// This server, also if it is not in the group any more.
    pub fn own(self: *const Group) *const Node {
        const id = self.options.id;
        return self.nodes.find(id) orelse self.options.nodes.find(id).?;
    }

    pub fn membershipOf(self: *Group, node: *const Node) Membership {
        if (node.state == .leaving) return .leaving;
        var buffer: synod.host.MembersBuffer = undefined;
        const now = self.host.members_now(&buffer);
        const is_voter = std.mem.findScalar(NodeId, now.voters_settled, nodeId(node.id));
        return if (is_voter != null) .voter else .joining;
    }

    pub const ChangeError = error{
        InvalidNumber,
        /// Another server leads.
        NotLeader,
        /// There are `nodes_max` already.
        TooManyNodes,
        /// Another server has that address.
        AddressTaken,
        /// No new server gets this number: some server had it, or a higher one, before.
        NumberUsed,
        /// It is on its way out.
        NodeLeaving,
        UnknownNode,
        /// Without it, most of the ones that stay would not be there.
        NoMajority,
        OutOfMemory,
        NotRecorded,
    };

    /// Take a server in, or if it is there already, give it another address. It has a vote when it
    /// has caught up: whoever leads sees to that.
    pub fn addNode(self: *Group, new: *const Node) ChangeError!void {
        assert(new.state == .member);
        if (new.id == 0) return error.InvalidNumber;
        if (!self.host.leads()) return error.NotLeader;
        var next = try self.nodes.clone(self.gpa);
        errdefer next.deinit(self.gpa);
        for (next.all()) |*node| {
            if (node.id == new.id or !std.mem.eql(u8, node.host, new.host)) continue;
            const is_same = node.port == new.port or node.group_port == new.group_port;
            if (is_same) return error.AddressTaken;
        }
        if (next.find(new.id)) |known| {
            if (known.state == .leaving) return error.NodeLeaving;
            for (next.buffer[0..next.len]) |*node| if (node.id == new.id) {
                node.* = new.*;
            };
        } else {
            if (new.id <= next.id_last) return error.NumberUsed;
            if (next.len == nodes_max) return error.TooManyNodes;
            next.buffer[next.len] = new.*;
            next.len += 1;
            next.id_last = new.id;
        }
        try self.changeNodes(&next);
    }

    /// The others go on without this one, which can be the one that leads.
    pub fn removeNode(self: *Group, id: u32) ChangeError!void {
        if (!self.host.leads()) return error.NotLeader;
        const known = self.nodes.find(id) orelse return error.UnknownNode;
        if (known.state == .leaving) return error.NodeLeaving;
        var next = try self.nodes.clone(self.gpa);
        errdefer next.deinit(self.gpa);
        for (next.buffer[0..next.len]) |*node| if (node.id == id) {
            node.state = .leaving;
        };
        if (!self.hasMajority(&next)) return error.NoMajority;
        try self.changeNodes(&next);
    }

    /// Whether most of the voters that would stay are there now.
    fn hasMajority(self: *Group, next: *const Nodes) bool {
        var others_buffer: OthersBuffer = undefined;
        const others_now = self.others(&others_buffer);
        var voters_count: usize = 0;
        var there_count: usize = 0;
        for (next.all()) |*node| {
            const known = self.nodes.find(node.id).?;
            if (node.state == .leaving or self.membershipOf(known) != .voter) continue;
            voters_count += 1;
            const is_there = for (others_now) |*other| {
                if (other.node == known) break other.is_there;
            } else node.id == self.options.id;
            there_count += @intFromBool(is_there);
        }
        return there_count > voters_count / 2;
    }

    /// Put a new list into the log. If that works it belongs to the group.
    fn changeNodes(self: *Group, next: *Nodes) error{ NotLeader, OutOfMemory, NotRecorded }!void {
        // Some of the hosts in `next` can be in the text of a client
        var fresh = try next.clone(self.gpa);
        var buffer: [nodes_prefix.len + Nodes.record_len_max]u8 = undefined;
        buffer[0..nodes_prefix.len].* = nodes_prefix.*;
        const list = fresh.record(buffer[nodes_prefix.len..]);
        self.noteTime(self.server.databases[0].nowMs());
        _ = self.host.append_now(buffer[0 .. nodes_prefix.len + list.len]) catch |err| {
            fresh.deinit(self.gpa);
            return if (err == error.NotLeader) error.NotLeader else error.NotRecorded;
        };
        self.noteRecorded();
        next.deinit(self.gpa);
        self.setNodes(fresh) catch |err| {
            std.log.warn("could not follow a change of the servers: {t}", .{err});
            self.host.append_failed();
        };
    }

    /// Go by a new list, which is this group's then, also after an error.
    fn setNodes(self: *Group, nodes: Nodes) !void {
        var before = self.nodes;
        defer before.deinit(self.gpa);
        self.nodes = nodes;
        const known = before.find(self.options.id);
        const was_leaving = known != null and known.?.state == .leaving;
        if (self.own().state == .leaving and !was_leaving) {
            std.log.warn("the group goes on without this server, which gets no more data", .{});
        }
        self.wantNodes();
        try self.reachNodes(&before);
    }

    /// Tell the transport where the others are.
    fn reachNodes(self: *Group, before: ?*const Nodes) !void {
        const own_id = self.options.id;
        if (before) |old| for (old.all()) |*node| {
            if (node.id == own_id or self.nodes.find(node.id) != null) continue;
            self.transport.peer_remove(nodeId(node.id));
        };
        for (self.nodes.all()) |*node| {
            if (node.id == own_id) continue;
            const known = if (before) |old| old.find(node.id) else null;
            // To say so once more would end the connection
            if (known != null and known.?.isAt(node)) continue;
            try self.transport.peer_set(nodeId(node.id), try addressOf(node));
        }
    }

    /// Tell the host of which servers the group should consist.
    fn wantNodes(self: *Group) void {
        var wanted: [nodes_max]NodeId = undefined;
        var wanted_len: usize = 0;
        for (self.nodes.all()) |*node| {
            if (node.state != .member) continue;
            wanted[wanted_len] = nodeId(node.id);
            wanted_len += 1;
        }
        self.host.members_want(wanted[0..wanted_len]);
    }

    /// Forget the servers that the others do without by now.
    fn followMembers(self: *Group) Io.Cancelable!void {
        var has_looked = false;
        while (true) {
            try self.io.sleep(.fromMilliseconds(self.options.timeout_ms / 2), .awake);
            try self.server.turn.take();
            defer self.server.turn.pass();
            if (!has_looked and self.leaderNow() != null) {
                has_looked = true;
                self.warnOfAddress();
            }
            if (self.nodes.count(.leaving) == 0 or !self.host.leads()) continue;
            if (self.host.admission() != .admitted) continue;
            self.dropNodes() catch |err| if (err != error.NotLeader) {
                std.log.warn("could not note that a server is gone: {t}", .{err});
            };
        }
    }

    fn dropNodes(self: *Group) !void {
        var buffer: synod.host.MembersBuffer = undefined;
        const now = self.host.members_now(&buffer);
        if (!now.is_settled) return;
        var next = try self.nodes.clone(self.gpa);
        errdefer next.deinit(self.gpa);
        var kept: usize = 0;
        for (next.all()) |node| {
            const id = nodeId(node.id);
            const is_gone = node.state == .leaving and
                std.mem.findScalar(NodeId, now.configuration.voters, id) == null and
                std.mem.findScalar(NodeId, now.configuration.learners, id) == null;
            if (is_gone) continue;
            next.buffer[kept] = node;
            kept += 1;
        }
        if (kept == next.len) return next.deinit(self.gpa);
        next.len = kept;
        try self.changeNodes(&next);
    }

    /// The others go by the list of the group.
    fn warnOfAddress(self: *Group) void {
        const told = self.options.nodes.find(self.options.id).?;
        const known = self.nodes.find(told.id) orelse return;
        if (known.isAt(told)) return;
        std.log.warn("the others of the group look for this server at {f}, and raft-nodes says " ++
            "{f}. RAFT ADD tells them of a new address", .{ known.*, told.* });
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
        self.noteRecorded();
    }

    fn noteRecorded(self: *Group) void {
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

    /// What a record begins with that has a list of the servers. All others are commands.
    const nodes_prefix = "nodes ";

    fn apply(ptr: *anyopaque, record: []const u8, _: Position) StateMachine.ApplyError!void {
        const self: *Group = @ptrCast(@alignCast(ptr));
        if (std.mem.startsWith(u8, record, nodes_prefix)) {
            return self.applyNodes(record[nodes_prefix.len..]) catch |err| {
                std.log.err("could not follow a change of the servers: {t}", .{err});
                return error.StateMachineFailed;
            };
        }
        self.replay.runRecord(record) catch |err| {
            std.log.err("could not apply a record of the group: {t}", .{err});
            return error.StateMachineFailed;
        };
        const time_ms = self.replay.time_ms orelse return;
        self.noteTime(time_ms);
        self.server.repl.applied_until_ms = time_ms;
    }

    fn applyNodes(self: *Group, record: []const u8) !void {
        return self.setNodes(try Nodes.parseRecord(self.gpa, record));
    }

    /// The data at some moment, to be written into a snapshot: its time, the length of the list of
    /// servers and that list, and the snapshot that `persistence.zig` makes.
    const Copy = struct {
        /// Of the last record before it.
        time_ms: i64,
        nodes_buffer: [Nodes.record_len_max]u8,
        nodes_len: usize,
        data: DataCopy,

        /// It is not for long. If it counted for `maxmemory`, keys would have to go for it.
        const allocator = std.heap.page_allocator;

        fn write(ptr: *anyopaque, writer: *Io.Writer) Application.Held.WriteError!void {
            const self: *Copy = @ptrCast(@alignCast(ptr));
            try writer.writeInt(i64, self.time_ms, .little);
            try writer.writeInt(u16, @intCast(self.nodes_len), .little);
            try writer.writeAll(self.nodes_buffer[0..self.nodes_len]);
            var part: [32 * 1024]u8 = undefined;
            while (true) {
                const len = self.data.read(&part) catch |err| {
                    if (err == error.Canceled) return error.Canceled;
                    std.log.warn("could not write a snapshot for the group: {t}", .{err});
                    return error.Abandoned;
                };
                if (len == 0) return;
                try writer.writeAll(part[0..len]);
            }
        }

        fn release(ptr: *anyopaque) void {
            const self: *Copy = @ptrCast(@alignCast(ptr));
            self.data.deinit();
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
        const data = DataCopy.take(self.server.databases) catch |err| {
            std.log.err("could not make a snapshot for the group: {t}", .{err});
            return error.StateMachineFailed;
        };
        copy.* = .{
            .time_ms = time_ms,
            .nodes_buffer = undefined,
            .nodes_len = undefined,
            .data = data,
        };
        copy.nodes_len = self.nodes.record(&copy.nodes_buffer).len;
        return .{ .ptr = copy, .vtable = &.{ .write = Copy.write, .release = Copy.release } };
    }

    /// Start again from a snapshot, or from nothing.
    fn restore(
        ptr: *anyopaque,
        reader: ?*Io.Reader,
        _: Position,
    ) StateMachine.RestoreError!void {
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
        const from = reader orelse {
            const nodes = self.nodes_first.clone(self.gpa) catch
                return error.StateMachineFailed;
            self.setNodes(nodes) catch return error.StateMachineFailed;
            return self.restoreBytes(null);
        };
        const time_ms = try from.takeInt(i64, .little);
        try self.restoreNodes(from);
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

    fn restoreNodes(self: *Group, from: *Io.Reader) StateMachine.RestoreError!void {
        const len = try from.takeInt(u16, .little);
        var buffer: [Nodes.record_len_max]u8 = undefined;
        if (len > buffer.len) return error.StateMachineSnapshotInvalid;
        try from.readSliceAll(buffer[0..len]);
        self.applyNodes(buffer[0..len]) catch |err| {
            std.log.err("could not read the servers in a snapshot of the group: {t}", .{err});
            return switch (err) {
                error.InvalidNodes, error.TooManyNodes => error.StateMachineSnapshotInvalid,
                else => error.StateMachineFailed,
            };
        };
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
