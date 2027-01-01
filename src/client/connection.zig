//! A connection to a server, from the side of a client.
//!
//! Allocation: the requests, and the replies, both in the arena of the caller.

const std = @import("std");
const plain_words = @import("../network/plain_words.zig");
const Reply = @import("reply.zig").Reply;
const stream_io = @import("../network/stream_io.zig");

const Allocator = std.mem.Allocator;
const Io = std.Io;
const Text = []const u8;

/// Where the server is, and as whom to go there.
pub const Target = struct {
    host: Text = "127.0.0.1",
    port: u16 = 6379,
    /// The file of a server on this machine, in place of the host and the port.
    socket: ?Text = null,
    /// The user `default` if it is null.
    user: ?Text = null,
    password: ?Text = null,
    database: u32 = 0,
    /// The newest protocol, which says of a hash that it is one.
    is_resp3: bool = false,

    /// Where the server is.
    pub fn format(self: Target, writer: *Io.Writer) !void {
        if (self.socket) |path| return writer.writeAll(path);
        try writer.print("{s}:{d}", .{ self.host, self.port });
    }

    fn connect(self: Target, io: Io) !Io.net.Stream {
        if (self.socket) |path| {
            const address: Io.net.UnixAddress = try .init(path);
            return address.connect(io);
        }
        const stream = try stream_io.connect(io, self.host, self.port);
        stream_io.set_client_options(stream, 0);
        return stream;
    }
};

pub const Connection = struct {
    io: Io,
    stream: Io.net.Stream,
    reader: Io.net.Stream.Reader,
    buffer: [16 * 1024]u8,

    /// Goes to the server and logs in. Returns what the server says if it does not like that; the
    /// connection is closed then.
    pub fn open(self: *Connection, arena: Allocator, io: Io, target: Target) !?Text {
        self.io = io;
        self.stream = try target.connect(io);
        errdefer self.close();
        self.reader = self.stream.reader(io, &self.buffer);

        const problem = try self.logIn(arena, target);
        if (problem != null) self.close();
        return problem;
    }

    fn logIn(self: *Connection, arena: Allocator, target: Target) !?Text {
        if (target.password) |password| {
            const user = target.user orelse "default";
            if (try self.refusal(arena, &.{ "AUTH", user, password })) |text| return text;
        }
        if (target.is_resp3) {
            if (try self.refusal(arena, &.{ "HELLO", "3" })) |text| return text;
        }
        if (target.database == 0) return null;
        const database = try std.fmt.allocPrint(arena, "{d}", .{target.database});
        return self.refusal(arena, &.{ "SELECT", database });
    }

    fn refusal(self: *Connection, arena: Allocator, words: []const Text) !?Text {
        return switch (try self.ask(arena, words)) {
            .failure => |text| text,
            else => null,
        };
    }

    pub fn close(self: *Connection) void {
        self.stream.close(self.io);
    }

    /// Whether the server has gone while nobody asked it anything.
    pub fn hasEnded(self: *Connection) bool {
        return self.reader.interface.bufferedLen() == 0 and stream_io.is_closed(self.stream);
    }

    /// Sends a command and waits for its reply.
    pub fn ask(self: *Connection, arena: Allocator, words: []const Text) !Reply {
        try self.send(arena, words);
        return self.receive(arena);
    }

    pub fn send(self: *Connection, arena: Allocator, words: []const Text) !void {
        var request: Io.Writer.Allocating = .init(arena);
        plain_words.writeRequest(&request.writer, words) catch return error.OutOfMemory;
        try stream_io.write_all(self.io, self.stream, request.written());
    }

    pub fn receive(self: *Connection, arena: Allocator) !Reply {
        return .read(arena, &self.reader.interface);
    }
};
