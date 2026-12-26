//! A server inside the test process, for tests that need one or more clients over TCP.

const std = @import("std");
const testing = std.testing;
const zoltraak = @import("zoltraak");

const Io = std.Io;
const Server = zoltraak.server.Server;

/// Upper bound on 10 ms polls while waiting for the server to listen.
const poll_count_max = 500;

/// How long a server may take to stop. Reached only when it never would.
const stop_timeout: Io.Timeout = .{ .duration = .{ .raw = .fromSeconds(20), .clock = .awake } };

/// How long a reply may take. Reached only when there would never be one.
const reply_timeout: Io.Timeout = .{ .duration = .{ .raw = .fromSeconds(20), .clock = .awake } };

/// The cluster bus port is the port plus 10000 and has to fit in a u16.
const port_max = std.math.maxInt(u16) - 10_000;

/// A server that serves on a task of its own, the way `main` runs it.
pub const Running = struct {
    server: *Server,
    port: u16,
    stop_event: Io.Event,
    stopped: Io.Event,
    serving: Io.Future(anyerror!void),

    /// `self` must not move until `deinit`: the serving task keeps its address.
    pub fn start(self: *Running) !void {
        const port = try free_port();
        const server = try Server.init(testing.allocator, testing.io, .{ .port = port });
        errdefer server.deinit();
        self.* = .{
            .server = server,
            .port = port,
            .stop_event = .unset,
            .stopped = .unset,
            .serving = undefined,
        };
        self.serving = try testing.io.concurrent(serve, .{self});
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
        for (0..poll_count_max) |_| {
            return address.connect(testing.io, .{ .mode = .stream }) catch |err| switch (err) {
                error.ConnectionRefused => {
                    try testing.io.sleep(.fromMilliseconds(10), .awake);
                    continue;
                },
                else => return err,
            };
        }
        return error.ServerNotListening;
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

pub fn free_port() !u16 {
    for (0..poll_count_max) |_| {
        const address: Io.net.IpAddress = .{ .ip4 = .loopback(0) };
        var listener = try address.listen(testing.io, .{});
        defer listener.deinit(testing.io);
        const port = listener.socket.address.getPort();
        if (port <= port_max) return port;
    }
    return error.NoFreePort;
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
