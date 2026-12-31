//! Servers of this process that are a primary and its replicas, and what they have to say.

const std = @import("std");
const testing = std.testing;
const running_server = @import("running_server.zig");
const stored_data = @import("stored_data.zig");
const streams = @import("stream_helpers.zig");
const write_script = @import("write_script.zig");
const zoltraak = @import("zoltraak");

const Io = std.Io;
const Persistence = zoltraak.persistence.Persistence;
const Server = zoltraak.server.Server;

/// Upper bound on 10 ms polls while waiting for a server to listen or for a replica to catch up.
const poll_count_max = 1000;

pub const Node = struct {
    server: *Server,
    port: u16,
    stop_event: Io.Event,
    stopped: Io.Event,
    serving: Io.Future(anyerror!void),

    /// Start a primary, or a replica of the server at `primary_port`. `self` must not move until
    /// `stop`: the serving task keeps its address.
    pub fn start(self: *Node, primary_port: ?u16) !void {
        return self.start_with(testing.allocator, primary_port);
    }

    pub fn start_with(self: *Node, gpa: std.mem.Allocator, primary_port: ?u16) !void {
        for (0..running_server.start_count_max) |_| {
            const port = try running_server.free_port();
            const server = try Server.init(gpa, testing.io, .{
                .port = port,
                .replicaof_host = if (primary_port != null) "127.0.0.1" else null,
                .replicaof_port = primary_port orelse 0,
            });
            errdefer server.deinit();
            try server.state.config.setAtStart("enable-debug-command", "yes");
            self.* = .{
                .server = server,
                .port = port,
                .stop_event = .unset,
                .stopped = .unset,
                .serving = undefined,
            };
            self.serving = try testing.io.concurrent(serve, .{self});
            if (try running_server.is_listening(server, &self.stopped)) {
                if (primary_port != null) try self.wait_for_link(true);
                return;
            }
            if (self.serving.await(testing.io) != error.AddressInUse) return error.NotListening;
            server.deinit();
        }
        return error.NoFreePort;
    }

    fn serve(self: *Node) anyerror!void {
        defer self.stopped.set(testing.io);
        return self.server.startUntil(&self.stop_event);
    }

    pub fn stop(self: *Node) void {
        self.stop_event.set(testing.io);
        self.serving.await(testing.io) catch |err| std.log.err("server ended with {any}", .{err});
        self.server.deinit();
    }

    pub fn link_is_up(self: *Node) bool {
        self.server.turn.takeUncancelable();
        defer self.server.turn.pass();
        return self.server.repl.link == .up;
    }

    pub fn wait_for_link(self: *Node, is_up: bool) !void {
        for (0..poll_count_max) |_| {
            if (self.link_is_up() == is_up) return;
            try testing.io.sleep(.fromMilliseconds(10), .awake);
        }
        return if (is_up) error.LinkStillDown else error.LinkStillUp;
    }

    /// Wait until a replica, one that was here before or a new one, asks for data once more.
    pub fn wait_for_more_syncs(self: *Node, count: u64) !void {
        for (0..poll_count_max) |_| {
            if (self.syncs_count() > count) return;
            try testing.io.sleep(.fromMilliseconds(10), .awake);
        }
        return error.NoMoreSyncs;
    }

    pub fn syncs_count(self: *Node) u64 {
        self.server.turn.takeUncancelable();
        defer self.server.turn.pass();
        const syncs = self.server.repl.syncs;
        return syncs.full + syncs.partial;
    }

    pub fn wait_for_blocked_client(self: *Node) !void {
        for (0..poll_count_max) |_| {
            {
                self.server.turn.takeUncancelable();
                defer self.server.turn.pass();
                if (self.server.turn.waits.first != null) return;
            }
            try testing.io.sleep(.fromMilliseconds(1), .awake);
        }
        return error.NobodyIsBlocked;
    }

    pub fn connect(self: *Node) !Io.net.Stream {
        return streams.connect_port(self.port);
    }

    /// Run commands on one connection. Each is a pair: the command, words separated by spaces,
    /// and the reply it has to get.
    pub fn run(self: *Node, commands: []const [2][]const u8) !void {
        const client = try self.connect();
        defer client.close(testing.io);
        for (commands) |command| {
            var request_buf: [256]u8 = undefined;
            const request = try write_script.encode(&request_buf, command[0]);
            exchange(client, request, command[1]) catch |err| {
                std.debug.print("command: {s}\n", .{command[0]});
                return err;
            };
        }
    }

    /// Repeat `commands` until the last one gets `reply_expected`.
    pub fn wait_for(self: *Node, commands: []const []const u8, reply_expected: []const u8) !void {
        for (0..poll_count_max) |_| {
            const client = try self.connect();
            defer client.close(testing.io);
            var reply_buf: [256]u8 = undefined;
            var reply_len: usize = 0;
            for (commands) |command| {
                var request_buf: [256]u8 = undefined;
                const request = try write_script.encode(&request_buf, command);
                try streams.write_all(client, request);
                reply_len = try streams.read_some(client, &reply_buf);
            }
            if (std.mem.eql(u8, reply_buf[0..reply_len], reply_expected)) return;
            try testing.io.sleep(.fromMilliseconds(10), .awake);
        }
        return error.ReplicaDidNotCatchUp;
    }
};

pub fn exchange(client: Io.net.Stream, request: []const u8, reply_expected: []const u8) !void {
    try streams.write_all(client, request);
    try expect_reply(client, reply_expected);
}

/// Read until the reply is complete, or until it differs from what is expected.
pub fn expect_reply(client: Io.net.Stream, reply_expected: []const u8) !void {
    var reply_buf: [256]u8 = undefined;
    var reply_len: usize = 0;
    while (reply_len < reply_expected.len) {
        const len = try streams.read_some(client, reply_buf[reply_len..]);
        if (len == 0) break;
        reply_len += len;
        if (!std.mem.startsWith(u8, reply_expected, reply_buf[0..reply_len])) break;
    }
    try testing.expectEqualStrings(reply_expected, reply_buf[0..reply_len]);
}

pub fn expect_same_data(primary: *Node, replica: *Node) !void {
    const primary_client = try primary.connect();
    defer primary_client.close(testing.io);
    const expected = try stored_data.read(primary_client);
    defer testing.allocator.free(expected);
    const replica_client = try replica.connect();
    defer replica_client.close(testing.io);
    const actual = try stored_data.read(replica_client);
    defer testing.allocator.free(actual);
    try testing.expectEqualStrings(expected, actual);
}

/// INFO has to have these lines, one after the other. It may take a moment.
pub fn wait_for_info(node: *Node, section: []const u8, lines: []const u8) !void {
    const client = try node.connect();
    defer client.close(testing.io);
    var request_buf: [64]u8 = undefined;
    const request = try std.fmt.bufPrint(&request_buf, "INFO {s}\r\nPING\r\n", .{section});
    var reply_buf: [16 * 1024]u8 = undefined;
    var len: usize = 0;
    for (0..poll_count_max) |_| {
        len = 0;
        try streams.write_all(client, request);
        while (!std.mem.endsWith(u8, reply_buf[0..len], "+PONG\r\n")) {
            const read_len = try streams.read_some(client, reply_buf[len..]);
            if (read_len == 0) return error.NoReply;
            len += read_len;
        }
        if (std.mem.find(u8, reply_buf[0..len], lines) != null) return;
        try testing.io.sleep(.fromMilliseconds(1), .awake);
    }
    std.debug.print("INFO {s} without\n{s}\n{s}\n", .{ section, lines, reply_buf[0..len] });
    return error.OtherInfo;
}

/// How the replicas of a server have got its data: how often all of it, how often what they had
/// missed, and how often that was not possible though they asked for it.
pub fn expect_syncs(primary: *Node, full: u64, partial: u64, refused: u64) !void {
    var lines_buf: [128]u8 = undefined;
    const lines = "sync_full:{d}\r\nsync_partial_ok:{d}\r\nsync_partial_err:{d}\r\n";
    const expected = try std.fmt.bufPrint(&lines_buf, lines, .{ full, partial, refused });
    try wait_for_info(primary, "stats", expected);
}

/// A primary that a test writes itself, to end a link wherever it wants.
pub const ScriptedLink = struct {
    stream: Io.net.Stream,

    /// Take the link of the replica that has this port, up to its PSYNC with these words.
    pub fn accept(listener: *Io.net.Server, replica_port: u16, psync: []const u8) !ScriptedLink {
        const self: ScriptedLink = .{ .stream = try listener.accept(testing.io) };
        errdefer self.stream.close(testing.io);
        var command_buf: [64]u8 = undefined;
        const listening = "REPLCONF listening-port {d}";
        const steps: [4][2][]const u8 = .{
            .{ "PING", "+PONG\r\n" },
            .{ try std.fmt.bufPrint(&command_buf, listening, .{replica_port}), "+OK\r\n" },
            .{ "REPLCONF capa eof capa psync2 capa zoltraak", "+OK\r\n" },
            .{ psync, "" },
        };
        for (steps) |step| {
            var request_buf: [256]u8 = undefined;
            try expect_reply(self.stream, try write_script.encode(&request_buf, step[0]));
            try streams.write_all(self.stream, step[1]);
        }
        return self;
    }

    /// End the link, but only when the replica has got all of it.
    pub fn end(self: ScriptedLink) !void {
        defer self.stream.close(testing.io);
        try self.stream.shutdown(testing.io, .send);
        var buffer: [256]u8 = undefined;
        while (try streams.read_some(self.stream, &buffer) > 0) {}
    }
};
