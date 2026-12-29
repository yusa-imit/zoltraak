//! The servers of a group (`src/group.zig`), all of them in the test process.

const std = @import("std");
const testing = std.testing;
const running_server = @import("running_server.zig");
const zoltraak = @import("zoltraak");

const Io = std.Io;
const Group = zoltraak.group.Group;
const Node = zoltraak.group.Node;
const Nodes = zoltraak.group.Nodes;
const Running = running_server.Running;
const write_all = running_server.write_all;

const io = testing.io;
const gpa = testing.allocator;

/// Upper bound on 1 ms polls while waiting for something in the servers.
pub const poll_count_max = 20_000;

/// The least that there can be, for which the longest record has a little more than 1 MiB.
pub const log_len = 16 * 1024 * 1024;

pub const RunningGroup = struct {
    const count_max = 4;

    dir: testing.TmpDir,
    path: [:0]const u8,
    nodes_buffer: [count_max]Node,
    count: usize,
    servers: [count_max]Running,
    are_stopped: [count_max]bool,
    /// Whether the group is a part of a cluster.
    is_in_cluster: bool,

    pub fn start(self: *RunningGroup, count: usize) !void {
        self.is_in_cluster = false;
        return self.startServers(count);
    }

    /// The first group of a cluster, or one that is about to join one.
    pub fn startInCluster(self: *RunningGroup, count: usize) !void {
        self.is_in_cluster = true;
        return self.startServers(count);
    }

    fn startServers(self: *RunningGroup, count: usize) !void {
        self.dir = testing.tmpDir(.{});
        errdefer self.dir.cleanup();
        self.path = try self.dir.dir.realPathFileAlloc(io, ".", gpa);
        errdefer gpa.free(self.path);
        self.count = 0;
        self.are_stopped = @splat(false);
        var ports: [2 * count_max]u16 = undefined;
        for (0..ports.len) |place| ports[place] = try portBeside(ports[0..place]);
        for (&self.nodes_buffer, 0..) |*node, index| node.* = .{
            .id = @intCast(index + 1),
            .host = "127.0.0.1",
            .port = ports[2 * index],
            .group_port = ports[2 * index + 1],
        };
        errdefer self.stopAll();
        for (0..count) |index| {
            try self.startOne(index, count);
            self.count += 1;
        }
    }

    /// A free port that is none of `others`.
    fn portBeside(others: []const u16) !u16 {
        while (true) {
            const port = try running_server.free_port();
            if (std.mem.findScalar(u16, others, port) == null) return port;
        }
    }

    /// Start a server of a group that `count` servers have made. If it is none of them, it waits
    /// until they take it in.
    pub fn startOne(self: *RunningGroup, index: usize, count: usize) !void {
        const node = &self.nodes_buffer[index];
        var text_buffer: [Nodes.record_len_max]u8 = undefined;
        var text: Io.Writer = .fixed(&text_buffer);
        for (self.nodes_buffer[0..count]) |*member| try text.print("{f},", .{member.*});
        if (index >= count) try text.print("+{f},", .{node.*});
        var nodes = try Nodes.parse(gpa, text.buffered()[0 .. text.end - 1]);
        defer nodes.deinit(gpa);
        const server = try zoltraak.server.Server.init(gpa, io, .{ .port = node.port });
        const path = try std.fmt.allocPrint(gpa, "{s}/{d}", .{ self.path, node.id });
        defer gpa.free(path);
        _ = Group.open(gpa, server, &.{
            .id = node.id,
            .nodes = nodes,
            .name = "test",
            .timeout_ms = 200,
            .log_bytes_max = log_len,
            .path = path,
            .has_sync = false,
            .is_in_cluster = self.is_in_cluster,
        }) catch |err| {
            server.deinit();
            return err;
        };
        try self.servers[index].serveWith(server);
        self.are_stopped[index] = false;
    }

    pub fn stopOne(self: *RunningGroup, index: usize) void {
        const running = &self.servers[index];
        running.stop_event.set(io);
        running.serving.await(io) catch {};
        running.server.repl.group.?.close();
        running.server.deinit();
        self.are_stopped[index] = true;
    }

    fn stopAll(self: *RunningGroup) void {
        for (0..self.count) |index| if (!self.are_stopped[index]) self.stopOne(index);
    }

    pub fn deinit(self: *RunningGroup) void {
        self.stopAll();
        gpa.free(self.path);
        self.dir.cleanup();
    }

    /// The server that leads.
    pub fn leader(self: *RunningGroup) !*Running {
        for (0..poll_count_max) |_| {
            const servers = self.servers[0..self.count];
            for (servers, self.are_stopped[0..self.count]) |*running, is_stopped| {
                if (!is_stopped and running.server.repl.group.?.host.leads()) return running;
            }
            try io.sleep(.fromMilliseconds(1), .awake);
        }
        return error.NoLeader;
    }

    /// Another one, which knows who leads.
    pub fn follower(self: *RunningGroup) !*Running {
        const leading = try self.leader();
        for (self.servers[0..self.count], self.are_stopped[0..self.count]) |*running, is_stopped| {
            if (is_stopped or running == leading) continue;
            const client = try running.connect();
            defer client.close(io);
            for (0..poll_count_max) |_| {
                if (running.server.repl.link == .up) return running;
                try io.sleep(.fromMilliseconds(1), .awake);
            }
        }
        return error.NoFollower;
    }
};

/// For replies that nobody knows before, and that come as a whole.
pub fn ask(client: Io.net.Stream, request: []const u8, buffer: []u8) ![]const u8 {
    try write_all(client, request);
    var data = [_][]u8{buffer};
    return buffer[0..try client.read(io, &data)];
}

/// Ask until the reply is that one: a server that does not lead has everything a little later.
pub fn expectSoon(client: Io.net.Stream, request: []const u8, reply_expected: []const u8) !void {
    var buffer: [4096]u8 = undefined;
    for (0..poll_count_max) |_| {
        const reply = try ask(client, request, &buffer);
        if (std.mem.eql(u8, reply, reply_expected)) return;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    return error.NeverSo;
}
