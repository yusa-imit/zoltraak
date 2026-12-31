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
//! Servers can come and go while the group works (`synod.group`). RAFT ADD and RAFT REMOVE change
//! the list of them, which is a part of the data: the change goes into the log, and snapshots have
//! the list. `raft-nodes` only says what it is at first.
//!
//! The group has its log in `raftdir`, and no append-only log. The users and the settings are not
//! part of the data: each server has its own.
//!
//! A server that has stood alone can be the first one of a group. Then the log begins with a
//! snapshot of its data, and those that come in later get that too (`Group.takeOldData`).
//!
//! A group can be a part of a cluster (`cluster-enabled`), where each group has some of the keys.
//! What it knows of that (`cluster/cluster.zig`) is a part of its data too.
//!
//! Allocation: `raft-log-size` twice, for the log is in memory too, and some buffers. None of it
//! counts for `maxmemory`.

const std = @import("std");
const DataCopy = @import("storage/data_copy.zig").DataCopy;
const aof_file = @import("storage/aof_file.zig");
const aof_mod = @import("storage/aof.zig");
const clock = @import("utils/clock.zig");
const cluster_links = @import("cluster/links.zig");
const cluster_table = @import("cluster/table.zig");
const imports = @import("cluster/imports.zig");
const Messages = @import("cluster/messages.zig").Messages;
const Migration = @import("cluster/migration.zig").Migration;
const strays = @import("cluster/strays.zig");
const persistence = @import("storage/persistence.zig");
const restore_mod = @import("restore.zig");
const synod = @import("synod");
const synod_strata = @import("synod_strata");

const Allocator = std.mem.Allocator;
const Application = synod.host.Application;
const Cluster = @import("cluster/cluster.zig").Cluster;
const Host = synod.host.Host;
const Io = std.Io;
const Config = @import("storage/config.zig").Config;
pub const Node = synod.group.Node;
const NodeId = synod.types.NodeId;
pub const Nodes = synod.group.Nodes;
const Persistence = persistence.Persistence;
const Position = synod.host.Position;
const Replay = restore_mod.Replay;
const Server = @import("server.zig").Server;
const StateMachine = synod.interfaces.StateMachine;
const assert = std.debug.assert;
const nodes_max = synod.group.nodes_max;

/// In the directory where the server was started.
pub const default_path = "raftdir";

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
    /// Whether the group is a part of a cluster. The same for all of its servers.
    is_in_cluster: bool = false,
    /// Where the log and the snapshots are.
    path: []const u8 = default_path,
    /// Without it a power failure can take what the server has promised. For tests.
    has_sync: bool = true,

    /// Read the settings that begin with `raft-`. Returns null if there is no group. If something
    /// is wrong with them, `problem` has a sentence about it.
    pub fn read(arena: Allocator, config: *Config, problem: *Io.Writer) !?Options {
        const nodes_text = (try config.text(arena, "raft-nodes")).?;
        const is_in_cluster = std.mem.eql(u8, (try config.text(arena, "cluster-enabled")).?, "yes");
        if (nodes_text.len == 0) {
            if (!is_in_cluster) return null;
            try problem.writeAll("A cluster consists of groups, so cluster-enabled needs " ++
                "raft-nodes, also for a group of one server");
            return error.InvalidOptions;
        }
        if (is_in_cluster and config.count("databases") <= imports.database) {
            try problem.writeAll("With cluster-enabled, databases has to be at least 2: the " ++
                "second one is for keys that come from another group");
            return error.InvalidOptions;
        }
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
            .is_in_cluster = is_in_cluster,
        };
        const own = synod.group.first_check(&nodes, self.id) catch |err| {
            switch (err) {
                error.NodeMissing => try problem.print(
                    "raft-id is {d}, which raft-nodes does not have",
                    .{self.id},
                ),
                error.NodeNotMember => try problem.writeAll("only this server can have a + in " ++
                    "raft-nodes, which says that it comes into a group that the others make up"),
                error.NoMember => try problem.writeAll(
                    "raft-nodes has no server that is in the group already",
                ),
            }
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

/// Who this server is, and the list that it began with (`synod.group.first_nodes`).
const first_nodes_name = "server";

/// The same the other way round. What a server had when it stood alone, the others of a group do
/// not have, unless it is the first one.
fn refuseOldData(io: Io, options: *const Options) !void {
    var buffer: [Io.Dir.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&buffer, "{s}/{s}", .{ options.path, first_nodes_name });
    // It has been started here before, so any snapshot is one that SAVE has made
    if (Io.Dir.cwd().access(io, path, .{})) return else |_| {}
    const old_path = findOldData(io) orelse return;
    if (isAlone(&options.nodes)) return;
    std.log.err("{s} has data that the others of the group do not have. Start each server of a " ++
        "new group in an empty directory. Or begin the group with this data: name only this " ++
        "server in raft-nodes, and take the others in later with RAFT ADD.", .{old_path});
    return error.DataOfOneServer;
}

fn findOldData(io: Io) ?[]const u8 {
    const paths: [3][]const u8 =
        .{ aof_mod.default_path, aof_file.default_path, persistence.default_path };
    return for (paths) |path| {
        if (Io.Dir.cwd().access(io, path, .{})) break path else |_| {}
    } else null;
}

fn isAlone(nodes: *const Nodes) bool {
    return nodes.len == 1 and nodes.all()[0].state == .member;
}

/// The log that a server had when it stood alone gets another name once the group has its data. If
/// it stands alone again some day, it must not begin with what it had back then.
fn putOldLogAway(io: Io) void {
    const path = aof_mod.default_path;
    const cwd = Io.Dir.cwd();
    for (1..100) |number| {
        var buffer: [64]u8 = undefined;
        var writer: Io.Writer = .fixed(&buffer);
        writer.print("{s}.before-group", .{path}) catch return;
        if (number > 1) writer.print("{d}", .{number}) catch return;
        const name = writer.buffered();
        cwd.renamePreserve(path, cwd, name, io) catch |err| switch (err) {
            error.PathAlreadyExists => continue,
            error.FileNotFound => return,
            else => return std.log.warn("could not give {s} another name, which has the data " ++
                "from before the group: {t}", .{ path, err }),
        };
        // If a power failure brings the old name back, the next start changes it again
        return std.log.info("the group has the data of {s}, which is called {s} now", .{
            path, name,
        });
    }
}

const Directories = struct {
    /// Has the list of servers that this one began with.
    parent: Io.Dir,
    log: Io.Dir,
    snapshots: Io.Dir,

    fn open(io: Io, path: []const u8) !Directories {
        const options: Io.Dir.CreateDirPathOpenOptions = .{ .open_options = .{ .iterate = true } };
        const parent = try Io.Dir.cwd().createDirPathOpen(io, path, options);
        errdefer parent.close(io);
        // If a power failure took its name away, the server would come back without all that it
        // has agreed to
        try persistence.syncDirectoryOf(io, path);
        const log = try parent.createDirPathOpen(io, "log", options);
        errdefer log.close(io);
        const snapshots = try parent.createDirPathOpen(io, "snapshots", options);
        return .{ .parent = parent, .log = log, .snapshots = snapshots };
    }

    fn close(self: *const Directories, io: Io) void {
        self.snapshots.close(io);
        self.log.close(io);
        self.parent.close(io);
    }
};

pub const Group = struct {
    gpa: Allocator,
    io: Io,
    server: *Server,
    options: Options,
    directories: Directories,
    log: synod_strata.DiskLog,
    transport: synod.tcp.Transport,
    host: Host,
    replay: Replay,
    listener: Io.net.Server = undefined,
    tasks: Io.Group = .init,
    /// The log or the data have failed, so the server ends.
    failure: ?anyerror = null,

    // For whoever has the turn.
    /// Which servers there are, as the data of the group says.
    servers: synod.group.Group,
    /// What the group knows of its cluster, if it is a part of one.
    cluster: ?Cluster,
    /// Where in the log the last thing is that this server has put there about the cluster.
    cluster_position: ?synod.host.Position = null,
    /// Set when the other groups should hear something.
    cluster_news: Io.Event = .unset,
    /// The last move of slots to another group that this server was told to do.
    migration: ?*Migration = null,
    /// What clients publish, for the other servers of the cluster.
    messages: Messages = .{},
    /// Not set while commands for some slots wait, as these are about to move.
    slots_released: Io.Event = .unset,
    /// Since when this server leads and there have been no keys of slots that other groups have.
    /// Null if there may be some.
    strays_term: ?u64 = null,
    /// How often this group has lost slots, and how often it had when the search for keys began.
    strays_count: u64 = 0,
    strays_seen: u64 = 0,
    /// Set when there may be some.
    strays_wanted: Io.Event = .unset,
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
        try refuseOldData(io, options);
        const self = try gpa.create(Group);
        errdefer gpa.destroy(self);
        const directories: Directories = try .open(io, options.path);
        errdefer directories.close(io);
        const nodes = &options.nodes;
        const nodes_first =
            try synod.group.first_nodes(gpa, io, directories.parent, options.id, nodes);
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
            .servers = undefined,
            .cluster = if (options.is_in_cluster) .{} else null,
            .nodes_first = nodes_first,
            .leadership = nobody,
        };
        errdefer self.nodes_first.deinit(gpa);
        errdefer if (self.cluster) |*cluster| cluster.deinit(gpa);
        self.options.nodes = try options.nodes.clone(gpa);
        errdefer self.options.nodes.deinit(gpa);
        try self.openLog();
        errdefer self.log.close(gpa);
        try self.openTransport();
        errdefer self.transport.deinit(gpa);
        const own_first = self.options.nodes.find(options.id).?;
        try self.servers.init(gpa, &self.host, &self.transport, &nodes_first, own_first);
        errdefer self.servers.deinit();
        const is_first = isAlone(&nodes_first);
        if (is_first) try self.takeOldData();
        server.repl.group = self;
        server.repl.role = .replica;
        errdefer server.repl.group = null;
        const sink: aof_mod.Sink = .{
            .context = self,
            .append = appendRecord,
            .record_len_max = options.recordLenMax(),
            .fail = failRecord,
            .note = noteChange,
        };
        const aof = try aof_mod.Aof.forGroup(server.allocator, io, sink);
        errdefer aof.close();
        try self.replay.init(server, null);
        errdefer self.replay.deinit();
        try self.initHost();
        errdefer self.host.deinit(gpa);
        self.servers.tell_host();
        if (is_first) putOldLogAway(io);
        server.aof = aof;
        return self;
    }

    /// If nothing has ever been in the log, begin it with what this server had when it stood alone.
    /// It may end at any moment: until the log has the data, it begins again at the next start.
    fn takeOldData(self: *Group) !void {
        const server = self.server;
        const store = self.log.store();
        if (store.last_index() != .zero or try store.load_snapshot() != null) return;
        if (findOldData(self.io) == null) return;
        try restore_mod.restore(server);
        server.aof.?.close();
        server.aof = null;
        self.noteTime(server.databases[0].nowMs());
        const id = synod.group.node_id(self.options.id);
        try Host.begin(self.io, self.gpa, id, self.options.has_sync, self.hostDeps());
        std.log.info("the group begins with the data of this server", .{});
    }

    fn openLog(self: *Group) !void {
        const options = &self.options;
        return self.log.open(self.io, self.gpa, self.directories.log, .{
            .limits = .{
                .entries_max = entries_max,
                .data_bytes_max = options.log_bytes_max,
                .snapshot_bytes_max = limits.snapshot_bytes_max,
            },
            .sync_policy = if (options.has_sync) .full_fsync else .none,
            .segment_bytes_max = @max(options.log_bytes_max / 4, 4 * 1024 * 1024),
        });
    }

    fn openTransport(self: *Group) !void {
        const options = &self.options;
        return self.transport.init(self.io, self.gpa, &.{
            .cluster = std.hash.XxHash64.hash(0, options.name),
            .self = synod.group.node_id(options.id),
            .limits = limits,
            // This server need not be one of them
            .peers_max = nodes_max,
            .retry_ms_max = @max(50, options.timeout_ms / 4),
            .ping_ms = options.timeout_ms,
            .silence_ms = options.timeout_ms * 5,
        });
    }

    fn initHost(self: *Group) !void {
        const options = &self.options;
        var voters: [nodes_max]NodeId = undefined;
        const configuration = synod.group.first_configuration(&self.nodes_first, &voters);
        try self.host.init(self.io, self.gpa, &.{
            .raft = .{
                .id = synod.group.node_id(options.id),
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
        }, &configuration, self.hostDeps());
    }

    fn hostDeps(self: *Group) synod.host.Deps {
        return .{
            .store = self.log.store(),
            .transport = .init(&self.transport),
            .file_transport = .init(&self.transport),
            .dir = self.directories.snapshots,
            .application = .{ .ptr = self, .vtable = &.{
                .enter = enter,
                .leave = leave,
                .apply = apply,
                .hold = hold,
                .restore = restore,
            } },
        };
    }

    /// Precondition: not running.
    pub fn close(self: *Group) void {
        const gpa = self.gpa;
        self.server.repl.group = null;
        self.host.deinit(gpa);
        self.replay.deinit();
        self.transport.deinit(gpa);
        self.servers.deinit();
        if (self.cluster) |*cluster| cluster.deinit(gpa);
        if (self.migration) |migration| migration.destroy();
        self.messages.deinit(self.gpa);
        self.nodes_first.deinit(gpa);
        self.options.nodes.deinit(gpa);
        self.log.close(gpa);
        self.directories.close(self.io);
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
        if (self.cluster != null) {
            try self.tasks.concurrent(io, cluster_links.run, .{self});
            try self.tasks.concurrent(io, strays.run, .{self});
        }
        try self.transport.start(&self.listener, self.host.receiver());
    }

    const listener_mod = @import("network/listener.zig");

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

    /// The same for another command in a turn that goes on. A command that has changed nothing
    /// leaves the room that there was.
    pub fn admitsNext(self: *Group) bool {
        self.updateRole();
        return !self.server.turn.has_recorded or self.admits();
    }

    /// Whether this server still leads.
    pub fn isPrimary(self: *const Group) bool {
        return self.host.leads();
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
        const count = server.state.statistics.expired_count;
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

    pub fn termNow(self: *Group) u64 {
        return @backingInt(self.host.leadership().term);
    }

    /// The server that leads, if this one knows of any.
    pub fn leaderNow(self: *const Group) ?*const Node {
        return self.servers.nodes.find(@backingInt(self.leadership.leader));
    }

    /// The last one that this server knows to have led, if it is still in the group.
    pub fn leaderBefore(self: *const Group) ?*const Node {
        return self.servers.nodes.find(self.leader_last);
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
            self.tendCluster();
            // Whoever listens hears of it now, and not when someone else sends a command
            self.server.deliver(null);
        }
    }

    // ---- the servers of the group, with the turn -----------------------------------------------

    /// The servers that have a vote. Of the others a client could get old data for long.
    pub fn votersOf(self: *Group, buffer: *[nodes_max]*const Node) []*const Node {
        var len: usize = 0;
        for (self.servers.nodes.all()) |*node| {
            if (self.servers.membership_of(node) != .voter) continue;
            buffer[len] = node;
            len += 1;
        }
        return buffer[0..len];
    }

    pub const ChangeError = synod.group.ChangeError || error{NotRecorded};

    /// Take a server in, or if it is there already, give it another address. It has a vote when it
    /// has caught up: whoever leads sees to that.
    pub fn addNode(self: *Group, new: *const Node) ChangeError!void {
        return self.changeNodes(try self.servers.with_node(new));
    }

    /// The others go on without this one, which can be the one that leads.
    pub fn removeNode(self: *Group, id: u32) ChangeError!void {
        return self.changeNodes(try self.servers.without_node(id));
    }

    /// Put a new list into the log. It belongs to the group then, also after an error.
    fn changeNodes(self: *Group, next: Nodes) error{ NotLeader, NotRecorded }!void {
        var buffer: [nodes_prefix.len + Nodes.record_len_max]u8 = undefined;
        buffer[0..nodes_prefix.len].* = nodes_prefix.*;
        const list = next.record(buffer[nodes_prefix.len..]);
        self.noteTime(self.server.databases[0].nowMs());
        _ = self.host.append_now(buffer[0 .. nodes_prefix.len + list.len]) catch |err| {
            var refused = next;
            refused.deinit(self.gpa);
            return if (err == error.NotLeader) error.NotLeader else error.NotRecorded;
        };
        self.noteRecorded();
        self.followNodes(next) catch |err| {
            std.log.warn("could not follow a change of the servers: {t}", .{err});
            self.host.append_failed();
        };
    }

    /// Go by a new list, which belongs to the group then, also after an error.
    fn followNodes(self: *Group, nodes: Nodes) !void {
        const known = self.servers.nodes.find(self.options.id);
        const was_leaving = known != null and known.?.state == .leaving;
        defer if (self.servers.own().state == .leaving and !was_leaving) {
            std.log.warn("the group goes on without this server, which gets no more data", .{});
        };
        try self.servers.follow(nodes);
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
            if (self.host.admission() != .admitted) continue;
            self.tendCluster();
            self.dropNodes() catch |err| if (err != error.NotLeader) {
                std.log.warn("could not note that a server is gone: {t}", .{err});
            };
        }
    }

    fn dropNodes(self: *Group) !void {
        try self.changeNodes(try self.servers.without_gone() orelse return);
    }

    /// The others go by the list of the group.
    fn warnOfAddress(self: *Group) void {
        const told = self.options.nodes.find(self.options.id).?;
        const known = self.servers.nodes.find(told.id) orelse return;
        if (known.is_at(told)) return;
        std.log.warn("the others of the group look for this server at {f}, and raft-nodes says " ++
            "{f}. RAFT ADD tells them of a new address", .{ known.*, told.* });
    }

    // ---- the cluster, with the turn ------------------------------------------------------------

    /// If this server leads, let the cluster know where the servers of its group are.
    fn tendCluster(self: *Group) void {
        const cluster = if (self.cluster) |*cluster| cluster else return;
        if (!self.host.leads()) return;
        self.introduce(cluster) catch |err| if (err != error.NotLeader) {
            std.log.warn("could not note where the servers of the group are: {t}", .{err});
        };
    }

    fn introduce(self: *Group, cluster: *Cluster) !void {
        var buffer: Io.Writer.Allocating = .init(self.gpa);
        defer buffer.deinit();
        if (cluster.own == null) {
            const id = Cluster.randomId(self.io);
            try self.changeCluster(.{ .shard = &id });
        }
        const term = @backingInt(self.host.leadership().term);
        const nodes = &self.servers.nodes;
        const news = try cluster.newsOfOwn(&buffer, nodes, term, self.options.id) orelse return;
        try self.changeCluster(.{ .facts = news });
    }

    pub const ClusterError = synod.host.Host.AppendNowError || cluster_table.Error;

    /// Put something new about the cluster into the log, and go by it.
    pub fn changeCluster(self: *Group, change: Cluster.Record) ClusterError!void {
        try self.cluster.?.check(self.gpa, &change);
        var record: Io.Writer.Allocating = .init(self.gpa);
        defer record.deinit();
        change.write(&record.writer) catch return error.OutOfMemory;
        self.noteTime(self.server.databases[0].nowMs());
        self.cluster_position = try self.host.append_now(record.written());
        self.noteRecorded();
        if (change == .facts) self.cluster_news.set(self.io);
        self.followCluster(&change) catch |err| {
            self.host.append_failed();
            return err;
        };
    }

    /// Without the turn: wait while the slots of a command are about to move.
    pub fn awaitMove(self: *Group) Io.Cancelable!void {
        return self.slots_released.wait(self.io);
    }

    /// Go by something new about the cluster, with the keys that have to do with it.
    fn followCluster(self: *Group, change: *const Cluster.Record) cluster_table.Error!void {
        const cluster = &self.cluster.?;
        const databases = self.server.databases;
        if (change.* == .whole) return imports.join(&databases[imports.database], &change.whole);
        self.messages.is_old = true;
        const had = cluster.ownSlots();
        switch (try cluster.follow(self.gpa, change)) {
            .keep => {},
            .drop => databases[imports.database].destroyAll(.later),
            .take => try imports.take(&databases[imports.database], &databases[0]),
        }
        const lost = had.differenceWith(cluster.ownSlots());
        if (lost.count() > 0) self.loseSlots(&lost);
    }

    /// Another group has them from now on. The keys go later (`strays.zig`).
    fn loseSlots(self: *Group, lost: *const cluster_table.SlotSet) void {
        self.strays_term = null;
        self.strays_count += 1;
        self.strays_wanted.set(self.io);
        self.server.turn.endWaitsIn(lost);
        self.server.endShardChannels(lost);
    }

    /// Learn from another group what it knows of the cluster. Returns whether anything is new.
    pub fn learn(self: *Group, facts: []const u8) ClusterError!bool {
        const table = &self.cluster.?.table;
        try table.check(self.gpa, facts);
        var news: Io.Writer.Allocating = .init(self.gpa);
        defer news.deinit();
        table.writeNews(facts, &news.writer) catch |err| return switch (err) {
            error.InvalidFacts => error.InvalidFacts,
            error.WriteFailed => error.OutOfMemory,
        };
        if (news.written().len == 0) return false;
        try self.changeCluster(.{ .facts = news.written() });
        return true;
    }

    /// Wait without the turn until what this server has put into the log about the cluster is there
    /// for good, or until nobody can say.
    pub fn settleCluster(self: *Group) Io.Cancelable!void {
        const position = position: {
            try self.server.turn.take();
            defer self.server.turn.pass();
            break :position self.cluster_position orelse return;
        };
        _ = try self.settle(&.{ .position = position, .has_read = false });
    }

    /// Whether all that this server knows of the cluster is there for good, if it leads.
    pub fn isClusterSettled(self: *Group) bool {
        const position = self.cluster_position orelse return true;
        self.host.mutex.lockUncancelable(self.io);
        defer self.host.mutex.unlock(self.io);
        // If the group has had another leader since, this one has begun again with what was there
        return self.host.settled(position) catch true;
    }

    // ---- where the records of the server go: `aof.Sink` ----------------------------------------

    fn noteChange(context: *anyopaque, database: u16, words: []const []const u8) void {
        const self: *Group = @ptrCast(@alignCast(context));
        if (self.migration) |migration| migration.note(database, words);
    }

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
        const change = Cluster.Record.parse(record) catch |err| return failToFollow(err);
        if (change) |*found| {
            if (self.cluster == null) return refuseCluster();
            return self.followCluster(found) catch |err| failToFollow(err);
        }
        self.replay.runRecord(record) catch |err| {
            std.log.err("could not apply a record of the group: {t}", .{err});
            return error.StateMachineFailed;
        };
        const time_ms = self.replay.time_ms orelse return;
        self.noteTime(time_ms);
        self.server.repl.applied_until_ms = time_ms;
    }

    fn failToFollow(err: anyerror) error{StateMachineFailed} {
        std.log.err("could not follow a change of the cluster: {t}", .{err});
        return error.StateMachineFailed;
    }

    fn refuseCluster() error{StateMachineFailed} {
        std.log.err("the group is a part of a cluster, so this server needs cluster-enabled", .{});
        return error.StateMachineFailed;
    }

    fn applyNodes(self: *Group, record: []const u8) !void {
        return self.followNodes(try .parse_record(self.gpa, record));
    }

    /// This bit of the length of the list of servers says that what the group knows of its cluster
    /// comes after the list. Groups that are in none have the snapshots of version 0.3.0.
    const cluster_mark = 1 << 15;

    /// The data at some moment, to be written into a snapshot: its time, the length of the list of
    /// servers and that list, the cluster, and the snapshot that `persistence.zig` makes.
    const Copy = struct {
        /// Of the last record before it.
        time_ms: i64,
        nodes_buffer: [Nodes.record_len_max]u8,
        nodes_len: usize,
        cluster: ?[]const u8,
        data: DataCopy,

        /// It is not for long. If it counted for `maxmemory`, keys would have to go for it.
        const allocator = std.heap.page_allocator;

        fn write(ptr: *anyopaque, writer: *Io.Writer) Application.Held.WriteError!void {
            const self: *Copy = @ptrCast(@alignCast(ptr));
            try writer.writeInt(i64, self.time_ms, .little);
            const mark: u16 = if (self.cluster == null) 0 else cluster_mark;
            try writer.writeInt(u16, @as(u16, @intCast(self.nodes_len)) | mark, .little);
            try writer.writeAll(self.nodes_buffer[0..self.nodes_len]);
            try writer.writeAll(self.cluster orelse "");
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
            if (self.cluster) |bytes| allocator.free(bytes);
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
        const cluster = self.copyCluster() catch return error.StateMachineFailed;
        errdefer if (cluster) |bytes| Copy.allocator.free(bytes);
        const data = DataCopy.take(self.server.databases, .snapshot) catch |err| {
            std.log.err("could not make a snapshot for the group: {t}", .{err});
            return error.StateMachineFailed;
        };
        copy.* = .{
            .time_ms = time_ms,
            .nodes_buffer = undefined,
            .nodes_len = undefined,
            .cluster = cluster,
            .data = data,
        };
        copy.nodes_len = self.servers.nodes.record(&copy.nodes_buffer).len;
        return .{ .ptr = copy, .vtable = &.{ .write = Copy.write, .release = Copy.release } };
    }

    fn copyCluster(self: *const Group) error{OutOfMemory}!?[]const u8 {
        const cluster = if (self.cluster) |*cluster| cluster else return null;
        var bytes: Io.Writer.Allocating = .init(Copy.allocator);
        defer bytes.deinit();
        cluster.write(&bytes.writer) catch return error.OutOfMemory;
        return try bytes.toOwnedSlice();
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
            for (server.databases) |*database| database.noteOtherKeys();
        }
        if (self.cluster) |*cluster| cluster.clear(self.gpa);
        if (reader == null) std.log.info("the data starts from nothing and the log", .{});
        const allocator = Copy.allocator;
        const from = reader orelse {
            const nodes = self.nodes_first.clone(self.gpa) catch
                return error.StateMachineFailed;
            self.followNodes(nodes) catch return error.StateMachineFailed;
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
        const marked_len = try from.takeInt(u16, .little);
        const len = marked_len & ~@as(u16, cluster_mark);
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
        if (marked_len == len) return;
        const cluster = if (self.cluster) |*cluster| cluster else return refuseCluster();
        cluster.read(self.gpa, from) catch |err| {
            std.log.err("could not read the cluster in a snapshot of the group: {t}", .{err});
            return error.StateMachineSnapshotInvalid;
        };
    }

    fn restoreBytes(self: *Group, bytes: ?[]const u8) StateMachine.RestoreError!void {
        self.messages.is_old = true;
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
