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
//! `write_ready` and `is_closed` never wait, so whoever holds up others may call them. `std.Io` has
//! no such operations: they ask the socket directly.
//!
//! Allocation: none.

const std = @import("std");
const builtin = @import("builtin");
const assert = std.debug.assert;
const posix = std.posix;
const Io = std.Io;
const Stream = Io.net.Stream;

pub const ReadError = Stream.Reader.Error;
pub const WriteError = Stream.Writer.Error;
pub const ReadTimeoutError = Io.OperateTimeoutError || Io.Operation.NetRead.Error;
pub const WriteTimeoutError = Io.OperateTimeoutError || Io.Operation.NetWrite.Error;

/// Largest write issued after one "socket is writable" event, when a timeout applies or when the
/// system has no other way not to wait. The socket is blocking, so a longer write could block past
/// the deadline on a peer that stopped reading. 2 KiB is the send low-water mark of the BSDs, the
/// smallest free space reported as writable.
const write_chunk_max: u32 = 2048;

/// `host` is an address, or a name.
pub fn connect(io: Io, host: []const u8, port: u16) !Stream {
    if (Io.net.IpAddress.parse(host, port)) |address| {
        return address.connect(io, .{ .mode = .stream });
    } else |_| {
        const name = try Io.net.HostName.init(host);
        return name.connect(io, port, .{ .mode = .stream });
    }
}

/// Whether whoever has this address reaches this machine from itself. An address of a network card
/// does not count, though it may be our own.
pub fn is_this_machine(address: Io.net.IpAddress) bool {
    switch (address) {
        .ip4 => |ip4| return ip4.bytes[0] == 127,
        .ip6 => |ip6| {
            const number = std.mem.readInt(u128, &ip6.bytes, .big);
            if (number >> 32 == 0xffff) return ip6.bytes[12] == 127; // it stands for one of ip4
            return number == 1;
        },
    }
}

test is_this_machine {
    const cases = [_]struct { []const u8, bool }{
        .{ "127.0.0.1", true }, .{ "127.9.0.1", true },
        .{ "::1", true },       .{ "::ffff:127.0.0.1", true },
        .{ "10.0.0.1", false }, .{ "0.0.0.0", false },
        .{ "::", false },       .{ "::ffff:10.0.0.1", false },
        .{ "fe80::1", false },  .{ "7f00::1", false },
    };
    for (cases) |case| {
        const address = try Io.net.IpAddress.parse(case[0], 6379);
        try std.testing.expectEqual(case[1], is_this_machine(address));
    }
}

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
        const chunk_len = @min(bytes.len - written, write_chunk_max);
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

/// macOS knows `MSG.DONTWAIT`, but only for what is read.
const send_always_waits = builtin.os.tag.isDarwin();

/// Write as much of `bytes` as the socket takes at once, and return how much that was.
pub fn write_ready(stream: Stream, bytes: []const u8) error{Disconnected}!usize {
    const flags = std.posix.MSG.DONTWAIT | std.posix.MSG.NOSIGNAL;
    var written: usize = 0;
    while (written < bytes.len) {
        const len_max = if (send_always_waits) write_chunk_max else bytes.len;
        const rest = bytes[written..][0..@min(len_max, bytes.len - written)];
        if (send_always_waits and !is_writable(stream)) break;
        const handle = stream.socket.handle;
        const result = std.posix.system.sendto(handle, rest.ptr, rest.len, flags, null, 0);
        switch (std.posix.errno(result)) {
            .SUCCESS => written += @intCast(result),
            .INTR => continue,
            // No space now, which a system may also call a lack of memory
            .AGAIN, .NOBUFS, .NOMEM => break,
            else => return error.Disconnected,
        }
    }
    assert(written <= bytes.len);
    return written;
}

/// Whether there is room for `write_chunk_max` bytes, or a write would say what is wrong.
fn is_writable(stream: Stream) bool {
    const handle = stream.socket.handle;
    var polled = [_]posix.pollfd{.{ .fd = handle, .events = posix.POLL.OUT, .revents = 0 }};
    const ready_count = posix.poll(&polled, 0) catch return false;
    return ready_count > 0;
}

/// Whether the peer has closed its side and nothing that it sent before is left to read.
pub fn is_closed(stream: Stream) bool {
    var byte: [1]u8 = undefined;
    const flags = std.posix.MSG.DONTWAIT | std.posix.MSG.PEEK;
    while (true) {
        const handle = stream.socket.handle;
        const result = std.posix.system.recvfrom(handle, &byte, byte.len, flags, null, null);
        switch (std.posix.errno(result)) {
            .SUCCESS => return result == 0,
            .INTR => continue,
            .AGAIN => return false,
            else => return true,
        }
    }
}

/// Send small writes at once instead of waiting for the peer to confirm the one before, and find
/// out when a peer is gone that never said so: after `silence_max_s` seconds without a sign of it
/// the system asks, and gives it up after about as long again. 0 stands for never. A socket that
/// has no such options works without.
pub fn set_client_options(stream: Stream, silence_max_s: u32) void {
    const tcp = posix.IPPROTO.TCP;
    set_option(stream, tcp, posix.TCP.NODELAY, 1);
    if (silence_max_s == 0) return;
    set_option(stream, posix.SOL.SOCKET, posix.SO.KEEPALIVE, 1);
    const silence_s: c_int = @intCast(@min(silence_max_s, linux_silence_max_s));
    if (@hasDecl(posix.TCP, "KEEPIDLE")) {
        set_option(stream, tcp, posix.TCP.KEEPIDLE, silence_s);
    } else if (@hasDecl(posix.TCP, "KEEPALIVE")) {
        set_option(stream, tcp, posix.TCP.KEEPALIVE, silence_s);
    }
    if (@hasDecl(posix.TCP, "KEEPINTVL") and @hasDecl(posix.TCP, "KEEPCNT")) {
        set_option(stream, tcp, posix.TCP.KEEPINTVL, @max(1, @divFloor(silence_s, 3)));
        set_option(stream, tcp, posix.TCP.KEEPCNT, 3);
    }
}

/// Linux refuses more.
const linux_silence_max_s = 32_767;

/// The function of `std.posix` ends the program if the system says `INVAL`, as macOS does when the
/// peer has closed the connection already.
fn set_option(stream: Stream, level: i32, option: u32, value: c_int) void {
    const handle = stream.socket.handle;
    _ = posix.system.setsockopt(handle, level, option, @ptrCast(&value), @sizeOf(c_int));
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

test "write_ready stops when the socket is full, and says when the peer is gone" {
    const io = std.testing.io;
    var pair = try Pair.open(io);
    defer pair.close(io);
    set_client_options(pair.near, 300);

    const gpa = std.testing.allocator;
    const flood = try gpa.alloc(u8, 32 * 1024 * 1024);
    defer gpa.free(flood);
    for (flood, 0..) |*byte, i| byte.* = @truncate(i *% 31);
    const len = try write_ready(pair.near, flood);
    try std.testing.expect(len > 0 and len < flood.len);
    try std.testing.expectEqual(@as(usize, 0), try write_ready(pair.near, flood[len..]));

    const received = try gpa.alloc(u8, len);
    defer gpa.free(received);
    var received_len: usize = 0;
    while (received_len < len) {
        received_len += try read_some(io, pair.far, received[received_len..]);
    }
    try std.testing.expectEqualSlices(u8, flood[0..len], received);

    try pair.near.shutdown(io, .both);
    try std.testing.expectError(error.Disconnected, write_ready(pair.near, "x"));
}

test "is_closed is true once the peer has closed and everything it sent is read" {
    const io = std.testing.io;
    var pair = try Pair.open(io);
    defer pair.close(io);
    try std.testing.expect(!is_closed(pair.far));
    try write_all(io, pair.near, "x");
    try pair.near.shutdown(io, .send);

    var buffer: [8]u8 = undefined;
    try std.testing.expectEqual(@as(usize, 1), try read_some(io, pair.far, &buffer));
    // The end of the stream may arrive after its last byte
    for (0..1000) |_| {
        if (is_closed(pair.far)) break;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    try std.testing.expect(is_closed(pair.far));
    try std.testing.expect(!is_closed(pair.near));
}

test "options that the system refuses do not end the server" {
    const io = std.testing.io;
    var pair = try Pair.open(io);
    defer pair.close(io);
    // Linux takes no more than 32,767 seconds
    set_client_options(pair.far, 40_000);
    set_client_options(pair.far, std.math.maxInt(u32));
    // macOS refuses all options of a connection that has ended
    try pair.near.shutdown(io, .both);
    pair.far.shutdown(io, .both) catch |err| switch (err) {
        error.SocketUnconnected => {}, // It has ended by itself already
        else => return err,
    };
    set_client_options(pair.far, 300);
}
