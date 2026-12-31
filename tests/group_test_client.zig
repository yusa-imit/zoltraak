//! A client for the tests that run servers as processes of their own. It gives up after a while,
//! as a server may have been stopped in the middle of a reply.

const std = @import("std");
const Io = std.Io;

pub const Reply = union(enum) {
    /// A simple string or a bulk string.
    text: []const u8,
    failure: []const u8,
    integer: i64,
    array: []const Reply,
    none,

    pub fn isText(self: Reply, text: []const u8) bool {
        return self == .text and std.mem.eql(u8, self.text, text);
    }
};

/// Whether an error says that the server has ended the connection or is not there. One that leads
/// its group no more ends those of all clients that still wait for a reply.
pub fn isGone(err: anyerror) bool {
    return switch (err) {
        error.Disconnected,
        error.ConnectionResetByPeer,
        error.ConnectionRefused,
        error.WriteFailed,
        => true,
        else => false,
    };
}

pub const Client = struct {
    io: Io,
    stream: Io.net.Stream,
    timeout: Io.Timeout,
    /// What has arrived and belongs to no reply yet starts at `start`.
    buffer: std.ArrayList(u8) = .empty,
    start: usize = 0,
    gpa: std.mem.Allocator,

    pub fn open(gpa: std.mem.Allocator, io: Io, port: u16, timeout_ms: u32) !Client {
        const address: Io.net.IpAddress = .{ .ip4 = .loopback(port) };
        return .{
            .io = io,
            .stream = try address.connect(io, .{ .mode = .stream }),
            .timeout = .{ .duration = .{
                .raw = .fromMilliseconds(timeout_ms),
                .clock = .awake,
            } },
            .gpa = gpa,
        };
    }

    pub fn close(self: *Client) void {
        self.stream.close(self.io);
        self.buffer.deinit(self.gpa);
    }

    pub fn send(self: *Client, words: []const []const u8) !void {
        var bytes: std.Io.Writer.Allocating = .init(self.gpa);
        defer bytes.deinit();
        const writer = &bytes.writer;
        try writer.print("*{d}\r\n", .{words.len});
        for (words) |word| try writer.print("${d}\r\n{s}\r\n", .{ word.len, word });
        var stream_writer = self.stream.writer(self.io, &.{});
        try stream_writer.interface.writeAll(bytes.written());
    }

    /// The texts of the reply are in `arena`.
    pub fn ask(self: *Client, arena: std.mem.Allocator, words: []const []const u8) !Reply {
        try self.send(words);
        return self.receive(arena);
    }

    /// As `ask`, with many commands under way at the same time.
    pub fn askAll(
        self: *Client,
        arena: std.mem.Allocator,
        commands: []const []const []const u8,
    ) ![]Reply {
        const replies = try arena.alloc(Reply, commands.len);
        // Not so many that the replies fill all buffers before anybody reads them
        const step = 64;
        var start: usize = 0;
        while (start < commands.len) : (start += step) {
            const end = @min(start + step, commands.len);
            for (commands[start..end]) |words| try self.send(words);
            for (replies[start..end]) |*reply| reply.* = try self.receive(arena);
        }
        return replies;
    }

    pub fn receive(self: *Client, arena: std.mem.Allocator) !Reply {
        if (self.start == self.buffer.items.len) {
            self.buffer.clearRetainingCapacity();
            self.start = 0;
        }
        const deadline = self.timeout.toDeadline(self.io);
        while (true) {
            var reader: Io.Reader = .fixed(self.buffer.items[self.start..]);
            if (parse(arena, &reader)) |reply| {
                self.start += reader.seek;
                return reply;
            } else |err| if (err != error.EndOfStream) return err;
            try self.receiveMore(deadline);
        }
    }

    fn receiveMore(self: *Client, deadline: Io.Timeout) !void {
        try self.buffer.ensureUnusedCapacity(self.gpa, 64 * 1024);
        var data = [_][]u8{self.buffer.unusedCapacitySlice()};
        const operation: Io.Operation = .{
            .net_read = .{ .socket_handle = self.stream.socket.handle, .data = &data },
        };
        const result = try self.io.operateTimeout(operation, deadline);
        const len = (try result.net_read).data_len;
        if (len == 0) return error.Disconnected;
        self.buffer.items.len += len;
    }

    fn parse(arena: std.mem.Allocator, reader: *Io.Reader) !Reply {
        const line = std.mem.trimEnd(u8, try reader.takeDelimiterInclusive('\n'), "\r\n");
        if (line.len == 0) return error.InvalidReply;
        const rest = line[1..];
        switch (line[0]) {
            '+' => return .{ .text = try arena.dupe(u8, rest) },
            '-' => return .{ .failure = try arena.dupe(u8, rest) },
            ':' => return .{ .integer = try std.fmt.parseInt(i64, rest, 10) },
            '$' => {
                const len = try std.fmt.parseInt(i64, rest, 10);
                if (len < 0) return .none;
                const bytes = try reader.take(@intCast(len + 2));
                return .{ .text = try arena.dupe(u8, bytes[0..@intCast(len)]) };
            },
            '*' => {
                const count = try std.fmt.parseInt(i64, rest, 10);
                if (count < 0) return .none;
                const replies = try arena.alloc(Reply, @intCast(count));
                for (replies) |*reply| reply.* = try parse(arena, reader);
                return .{ .array = replies };
            },
            else => return error.InvalidReply,
        }
    }
};
