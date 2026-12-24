//! Unbuffered reads and writes on a connected TCP stream.
//!
//! Every write here reaches the socket before the call returns, so no caller has anything to
//! flush before it waits for a reply or closes. A read returns as soon as some bytes are there;
//! zero means the peer closed its side, never that the call timed out.
//!
//! The `*_timeout` variants exist because `SO_RCVTIMEO`/`SO_SNDTIMEO` cannot be used under
//! `std.Io`: an expired socket timeout surfaces as `EAGAIN`, which the threaded `Io` treats as a
//! programmer bug and panics on. Here the wait itself has the deadline.
//!
//! Allocation: none.

const std = @import("std");
const assert = std.debug.assert;
const Io = std.Io;
const Stream = Io.net.Stream;

pub const ReadError = Stream.Reader.Error;
pub const WriteError = Stream.Writer.Error;
pub const ReadTimeoutError = Io.OperateTimeoutError || Io.Operation.NetRead.Error;
pub const WriteTimeoutError = Io.OperateTimeoutError || Io.Operation.NetWrite.Error;

/// Largest write issued after one "socket is writable" event when a timeout applies. The socket
/// is blocking, so a longer write could block past the deadline on a peer that stopped reading.
/// 2 KiB is the send low-water mark of the BSDs, the smallest free space reported as writable.
const write_timeout_chunk_max: u32 = 2048;

/// Read whatever is available into `buffer`, blocking until there is something.
/// Returns 0 when the peer closed the connection.
pub fn read_some(io: Io, stream: Stream, buffer: []u8) ReadError!usize {
    assert(buffer.len > 0);
    var data = [_][]u8{buffer};
    const read_count = try stream.read(io, &data);
    assert(read_count <= buffer.len);
    return read_count;
}

/// Like `read_some`, but fails with `error.Timeout` when nothing arrives within `timeout`.
pub fn read_some_timeout(
    io: Io,
    stream: Stream,
    buffer: []u8,
    timeout: Io.Timeout,
) ReadTimeoutError!usize {
    assert(buffer.len > 0);
    var data = [_][]u8{buffer};
    const operation: Io.Operation = .{ .net_read = .{
        .socket_handle = stream.socket.handle,
        .data = &data,
    } };
    const result = try (try io.operateTimeout(operation, timeout)).net_read;
    assert(result.data_len <= buffer.len);
    return result.data_len;
}

/// Write all of `bytes`.
pub fn write_all(io: Io, stream: Stream, bytes: []const u8) WriteError!void {
    var writer = stream.writer(io, &.{});
    writer.interface.writeAll(bytes) catch return writer.err.?;
    assert(writer.interface.end == 0);
}

/// Write all of `bytes`; fails with `error.Timeout` when the peer takes nothing for `timeout`.
pub fn write_all_timeout(
    io: Io,
    stream: Stream,
    bytes: []const u8,
    timeout: Io.Timeout,
) WriteTimeoutError!void {
    if (timeout == .none) return write_all(io, stream, bytes);
    var written: usize = 0;
    while (written < bytes.len) {
        const chunk_len = @min(bytes.len - written, write_timeout_chunk_max);
        const data = [_][]const u8{bytes[written..][0..chunk_len]};
        const operation: Io.Operation = .{ .net_write = .{
            .socket_handle = stream.socket.handle,
            .data = &data,
        } };
        const count = try (try io.operateTimeout(operation, timeout)).net_write;
        assert(count > 0);
        written += count;
    }
    assert(written == bytes.len);
}

const Pair = struct {
    server: Io.net.Server,
    near: Stream,
    far: Stream,

    fn open(io: Io) !Pair {
        const address: Io.net.IpAddress = .{ .ip4 = .loopback(0) };
        var server = try address.listen(io, .{ .reuse_address = true });
        errdefer server.deinit(io);
        const near = try server.socket.address.connect(io, .{ .mode = .stream });
        errdefer near.close(io);
        return .{ .server = server, .near = near, .far = try server.accept(io) };
    }

    fn close(self: *Pair, io: Io) void {
        self.near.close(io);
        self.far.close(io);
        self.server.deinit(io);
    }
};

test "write_all then read_some returns the bytes, and 0 once the peer shut down" {
    const io = std.testing.io;
    var pair = try Pair.open(io);
    defer pair.close(io);

    try write_all(io, pair.near, "*1\r\n$4\r\nPING\r\n");
    var buffer: [64]u8 = undefined;
    const first = try read_some(io, pair.far, &buffer);
    try std.testing.expectEqualStrings("*1\r\n$4\r\nPING\r\n", buffer[0..first]);

    try pair.near.shutdown(io, .send);
    try std.testing.expectEqual(@as(usize, 0), try read_some(io, pair.far, &buffer));
}

test "read_some_timeout returns data that is there and times out when there is none" {
    const io = std.testing.io;
    var pair = try Pair.open(io);
    defer pair.close(io);
    const timeout: Io.Timeout = .{ .duration = .{ .raw = .fromMilliseconds(30), .clock = .awake } };

    var buffer: [8]u8 = undefined;
    const start = Io.Clock.awake.now(io);
    try std.testing.expectError(error.Timeout, read_some_timeout(io, pair.far, &buffer, timeout));
    try std.testing.expect(start.untilNow(io, .awake).toMilliseconds() >= 29);

    try write_all(io, pair.near, "+OK\r\n");
    const count = try read_some_timeout(io, pair.far, &buffer, timeout);
    try std.testing.expectEqualStrings("+OK\r\n", buffer[0..count]);
}

test "write_all_timeout delivers everything to a reader and times out on a stalled one" {
    const io = std.testing.io;
    var pair = try Pair.open(io);
    defer pair.close(io);
    const timeout: Io.Timeout = .{ .duration = .{ .raw = .fromMilliseconds(30), .clock = .awake } };

    const gpa = std.testing.allocator;
    const payload = try gpa.alloc(u8, 5_000);
    defer gpa.free(payload);
    for (payload, 0..) |*byte, i| byte.* = @truncate(i *% 31);

    try write_all_timeout(io, pair.near, payload, timeout);
    const received = try gpa.alloc(u8, payload.len);
    defer gpa.free(received);
    var received_len: usize = 0;
    while (received_len < received.len) {
        const count = try read_some(io, pair.far, received[received_len..]);
        try std.testing.expect(count > 0);
        received_len += count;
    }
    try std.testing.expectEqualSlices(u8, payload, received);

    // Nobody reads any more: the socket buffers fill up and the deadline has to fire.
    const flood = try gpa.alloc(u8, 32 * 1024 * 1024);
    defer gpa.free(flood);
    @memset(flood, 'x');
    try std.testing.expectError(error.Timeout, write_all_timeout(io, pair.near, flood, timeout));
}
