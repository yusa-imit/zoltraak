//! Socket helpers for the tests that talk to a running server.

const std = @import("std");
const net = std.Io.net;
const io = std.testing.io;

pub fn connect(address: net.IpAddress) !net.Stream {
    return address.connect(io, .{ .mode = .stream });
}

pub fn connect_port(port: u16) !net.Stream {
    return connect(.{ .ip4 = .loopback(port) });
}

pub fn write_all(stream: net.Stream, bytes: []const u8) !void {
    var writer = stream.writer(io, &.{});
    writer.interface.writeAll(bytes) catch return writer.err.?;
}

/// Reads whatever is available; 0 means that the server closed the connection.
pub fn read_some(stream: net.Stream, buffer: []u8) !usize {
    var data = [_][]u8{buffer};
    return stream.read(io, &data);
}
