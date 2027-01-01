//! Clients that come through a file of this machine and not over the network.

const std = @import("std");
const testing = std.testing;
const running_server = @import("running_server.zig");
const streams = @import("stream_helpers.zig");
const zoltraak = @import("zoltraak");

const io = testing.io;
const Io = std.Io;
const Running = running_server.Running;
const Server = zoltraak.server.Server;

/// A folder for the file. The name of it has to be short.
const Place = struct {
    tmp: testing.TmpDir,
    buffer: [96]u8,
    len: usize,

    fn init() Place {
        var place: Place = .{ .tmp = testing.tmpDir(.{}), .buffer = undefined, .len = 0 };
        const format = ".zig-cache/tmp/{s}/socket";
        const text = std.fmt.bufPrint(&place.buffer, format, .{place.tmp.sub_path}) catch
            unreachable; // proof: the name of the folder has 16 characters.
        place.len = text.len;
        return place;
    }

    fn path(self: *const Place) []const u8 {
        return self.buffer[0..self.len];
    }

    fn start(self: *const Place, running: *Running, permissions: []const u8) !void {
        const port = try running_server.free_port();
        const server = try Server.init(testing.allocator, io, .{ .port = port });
        try server.state.config.setAtStart("unixsocket", self.path());
        try server.state.config.setAtStart("unixsocketperm", permissions);
        try running.serveWith(server);
    }

    fn connect(self: *const Place) !Io.net.Stream {
        const address: Io.net.UnixAddress = try .init(self.path());
        return address.connect(io);
    }

    fn isThere(self: *const Place) bool {
        Io.Dir.cwd().access(io, self.path(), .{}) catch return false;
        return true;
    }
};

test "a client comes through a file, beside those from the network" {
    const place: Place = .init();
    var running: Running = undefined;
    {
        try place.start(&running, "600");
        defer running.deinit();
        const local = try place.connect();
        defer local.close(io);
        const far = try running.connect();
        defer far.close(io);
        try running_server.exchange(local, "SET k here\r\n", "+OK\r\n");
        try running_server.exchange(far, "GET k\r\n", "$4\r\nhere\r\n");
        // Without a password too, it is a client of this machine
        try running_server.exchange(local, "CONFIG SET protected-mode yes\r\n", "+OK\r\n");

        var buffer: [1024]u8 = undefined;
        const line = try lineOf(local, &buffer);
        var expected: [256]u8 = undefined;
        const address = try std.fmt.bufPrint(&expected, " addr={0s}:0 laddr={0s}:0 ", .{place.path()});
        try testing.expect(std.mem.find(u8, line, address) != null);
        try testing.expect(std.mem.find(u8, line, " flags=U ") != null);
        const far_line = try lineOf(far, &buffer);
        try testing.expect(std.mem.find(u8, far_line, " flags=N ") != null);

        const stat = try Io.Dir.cwd().statFile(io, place.path(), .{});
        try testing.expectEqual(0o600, stat.permissions.toMode() & 0o777);
    }
    try testing.expect(!place.isThere());
}

/// What CLIENT INFO says.
fn lineOf(client: Io.net.Stream, buffer: []u8) ![]const u8 {
    try running_server.write_all(client, "CLIENT INFO\r\n");
    var len: usize = 0;
    while (std.mem.find(u8, buffer[0..len], "lib-ver=") == null) {
        const read_len = try streams.read_some(client, buffer[len..]);
        if (read_len == 0) return error.ConnectionClosed;
        len += read_len;
    }
    return buffer[0..len];
}

test "the file of a server that is gone is no hindrance, but every other one is" {
    const place: Place = .init();
    const address: Io.net.UnixAddress = try .init(place.path());
    var old = try address.listen(io, .{});
    var running: Running = undefined;
    try testing.expectError(error.FileInUse, place.start(&running, "0"));
    try testing.expect(place.isThere());
    // As after `kill -9`
    old.socket.close(io);
    try testing.expect(place.isThere());
    {
        try place.start(&running, "0");
        defer running.deinit();
        const client = try place.connect();
        defer client.close(io);
        try running_server.exchange(client, "PING\r\n", "+PONG\r\n");
    }
    try Io.Dir.cwd().writeFile(io, .{ .sub_path = place.path(), .data = "mine" });
    try testing.expectError(error.FileIsOther, place.start(&running, "0"));
    var buffer: [8]u8 = undefined;
    try testing.expectEqualStrings("mine", try Io.Dir.cwd().readFile(io, place.path(), &buffer));
}

test "with port 0 the file is the only way in" {
    const place: Place = .init();
    const server = try Server.init(testing.allocator, io, .{ .port = 0 });
    try server.state.config.setAtStart("unixsocket", place.path());
    var running: Running = undefined;
    try running.serveWith(server);
    defer running.deinit();
    const client = try place.connect();
    defer client.close(io);
    const request = "CONFIG GET port\r\n";
    try running_server.exchange(client, request, "*2\r\n$4\r\nport\r\n$1\r\n0\r\n");
}
