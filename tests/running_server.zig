//! A server inside the test process, for tests that need one or more clients over TCP.

const std = @import("std");
const testing = std.testing;
const zoltraak = @import("zoltraak");

const Io = std.Io;
const Server = zoltraak.server.Server;

/// How many ports a server tries.
pub const start_count_max = 10;

/// Upper bound on 1 ms polls until the server listens or has ended.
const listen_poll_count_max = 20_000;

/// How long a server may take to stop. Reached only when it never would.
const stop_timeout: Io.Timeout = .{ .duration = .{ .raw = .fromSeconds(20), .clock = .awake } };

/// How long a reply may take. Reached only when there would never be one.
const reply_timeout: Io.Timeout = .{ .duration = .{ .raw = .fromSeconds(20), .clock = .awake } };

/// A server that serves on a task of its own, the way `main` runs it.
pub const Running = struct {
    server: *Server,
    port: u16,
    stop_event: Io.Event,
    stopped: Io.Event,
    serving: Io.Future(anyerror!void),

    /// `self` must not move until `deinit`: the serving task keeps its address.
    pub fn start(self: *Running) !void {
        return self.startWith(testing.allocator, null);
    }

    /// The append-only log of the server, which most tests do without.
    pub const Log = struct { path: []const u8, io: Io };

    pub fn startWith(self: *Running, gpa: std.mem.Allocator, log: ?Log) !void {
        for (0..start_count_max) |_| {
            const port = try free_port();
            const server = try Server.init(gpa, testing.io, .{ .port = port });
            errdefer server.deinit();
            // Not `full_fsync`, which goes around `Io` on a Mac
            const options: zoltraak.aof_directory.Options = .{ .sync_policy = .fsync };
            if (log) |l| {
                server.aof = try .create(gpa, l.io, l.path, server.databases, options);
            }
            self.* = .{
                .server = server,
                .port = port,
                .stop_event = .unset,
                .stopped = .unset,
                .serving = undefined,
            };
            self.serving = try testing.io.concurrent(serve, .{self});
            if (try is_listening(server, &self.stopped)) return;
            const result = self.serving.await(testing.io);
            if (result != error.AddressInUse) return error.ServerNotListening;
            server.deinit();
        }
        return error.NoFreePort;
    }

    /// As if the server had been started with `--enable-debug-command yes`.
    pub fn allowDebug(self: *Running) !void {
        try self.server.state.config.setAtStart("enable-debug-command", "yes");
    }

    /// Start `server`, which has its port and its data already. It is destroyed if that fails.
    pub fn serveWith(self: *Running, server: *Server) !void {
        errdefer server.deinit();
        self.* = .{
            .server = server,
            .port = server.config.port,
            .stop_event = .unset,
            .stopped = .unset,
            .serving = undefined,
        };
        self.serving = try testing.io.concurrent(serve, .{self});
        if (try is_listening(server, &self.stopped)) {
            // It was 0 if the system had to choose one
            self.port = @intCast(server.state.config.count("port"));
            return;
        }
        return self.serving.await(testing.io);
    }

    fn serve(self: *Running) anyerror!void {
        defer self.stopped.set(testing.io);
        return self.server.startUntil(&self.stop_event);
    }

    pub fn deinit(self: *Running) void {
        self.stop_event.set(testing.io);
        self.serving.await(testing.io) catch {};
        self.server.deinit();
    }

    pub fn connect(self: *Running) !Io.net.Stream {
        const address: Io.net.IpAddress = .{ .ip4 = .loopback(self.port) };
        return address.connect(testing.io, .{ .mode = .stream });
    }

    pub fn expect_stopped(self: *Running) !void {
        self.stopped.waitTimeout(testing.io, stop_timeout) catch |err| switch (err) {
            // `deinit` would wait forever as well, so end the test process here
            error.Timeout => @panic("the server did not stop"),
            error.Canceled => return err,
        };
        try self.serving.await(testing.io);
    }
};

/// Wait until `server` listens. Returns false if it has ended before that, as it does when another
/// program took its port after `free_port` had found it.
pub fn is_listening(server: *Server, stopped: *Io.Event) !bool {
    for (0..listen_poll_count_max) |_| {
        if (server.running.load(.monotonic)) return true;
        if (stopped.isSet()) return false;
        try testing.io.sleep(.fromMilliseconds(1), .awake);
    }
    @panic("the server neither listens nor ends");
}

/// A port that nobody has now. It is none of those that the system gives to clients, so nobody is
/// likely to have it later either.
pub fn free_port() !u16 {
    while (true) {
        var number: u16 = undefined;
        testing.io.random(std.mem.asBytes(&number));
        const port = 20_000 + number % 12_000;
        const address: Io.net.IpAddress = .{ .ip4 = .loopback(port) };
        var listener = address.listen(testing.io, .{}) catch |err| {
            if (err == error.AddressInUse) continue;
            return err;
        };
        listener.deinit(testing.io);
        return port;
    }
}

pub fn write_all(client: Io.net.Stream, bytes: []const u8) !void {
    var writer = client.writer(testing.io, &.{});
    try writer.interface.writeAll(bytes);
}

pub fn exchange(client: Io.net.Stream, request: []const u8, reply_expected: []const u8) !void {
    try write_all(client, request);
    try expect_reply(client, reply_expected);
}

/// Go over to RESP3.
pub fn speak_resp3(client: Io.net.Stream) !void {
    return run_unread(client, "HELLO 3");
}

/// Run a command whose reply is not what the test is about.
pub fn run_unread(client: Io.net.Stream, line: []const u8) !void {
    try write_all(client, line);
    try write_all(client, "\r\nPING ready\r\n");
    var buffer: [256]u8 = undefined;
    var reader = client.reader(testing.io, &buffer);
    while (!std.mem.eql(u8, try reader.interface.takeDelimiterInclusive('\n'), "ready\r\n")) {}
}

/// Read as many bytes as `reply_expected` has, which have to be the same.
pub fn expect_reply(client: Io.net.Stream, reply_expected: []const u8) !void {
    const reply = try testing.allocator.alloc(u8, reply_expected.len);
    defer testing.allocator.free(reply);
    var len: usize = 0;
    while (len < reply.len) {
        var data = [_][]u8{reply[len..]};
        const operation: Io.Operation = .{
            .net_read = .{ .socket_handle = client.socket.handle, .data = &data },
        };
        const result = testing.io.operateTimeout(operation, reply_timeout) catch |err| {
            if (err == error.Timeout) try testing.expectEqualStrings(reply_expected, reply[0..len]);
            return err;
        };
        const count = (try result.net_read).data_len;
        len += count;
        // Do not wait for the rest of another reply
        const is_same = std.mem.startsWith(u8, reply_expected, reply[0..len]);
        if (count == 0 or !is_same) break;
    }
    try testing.expectEqualStrings(reply_expected, reply[0..len]);
}

/// The server has to disconnect `client` without sending anything else.
pub fn expect_disconnected(client: Io.net.Stream) !void {
    var buffer: [64]u8 = undefined;
    var data = [_][]u8{&buffer};
    const len = client.read(testing.io, &data) catch |err| switch (err) {
        // The server had not read all that was sent
        error.ConnectionResetByPeer => 0,
        else => return err,
    };
    try testing.expectEqualStrings("", buffer[0..len]);
}
