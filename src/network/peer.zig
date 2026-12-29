//! Another server, to which this one is a client.
//!
//! Allocation: the requests, and the replies.

const std = @import("std");
const Config = @import("../storage/config.zig").Config;
const reply_line = @import("reply_line.zig");
const stream_io = @import("stream_io.zig");

const Allocator = std.mem.Allocator;
const Io = std.Io;
const Stream = Io.net.Stream;

pub const Peer = struct {
    io: Io,
    stream: Stream,
    /// How long it may send nothing while this server waits for something.
    wait: Io.Timeout,

    pub fn connect(io: Io, host: []const u8, port: u16, wait: Io.Timeout) !Peer {
        return .{ .io = io, .stream = try open(io, host, port), .wait = wait };
    }

    fn open(io: Io, host: []const u8, port: u16) !Stream {
        if (Io.net.IpAddress.parse(host, port)) |address| {
            return address.connect(io, .{ .mode = .stream });
        } else |_| {
            const name = try Io.net.HostName.init(host);
            return name.connect(io, port, .{ .mode = .stream });
        }
    }

    pub fn close(self: *const Peer) void {
        self.stream.close(self.io);
    }

    /// Send a command and return the line that answers it, without its end.
    pub fn ask(self: *const Peer, arena: Allocator, words: []const []const u8) ![]const u8 {
        var request: std.ArrayList(u8) = .empty;
        try request.print(arena, "*{d}\r\n", .{words.len});
        for (words) |word| try request.print(arena, "${d}\r\n{s}\r\n", .{ word.len, word });
        try stream_io.write_all(self.io, self.stream, request.items);
        return self.line(arena);
    }

    pub fn line(self: *const Peer, arena: Allocator) ![]const u8 {
        const text = try reply_line.read_reply_line(self.io, arena, self.stream, self.wait);
        return std.mem.trimEnd(u8, text, "\r\n");
    }

    /// Read exactly as many bytes as `buffer` has.
    pub fn read(self: *const Peer, buffer: []u8) !void {
        var received: usize = 0;
        while (received < buffer.len) {
            const rest = buffer[received..];
            const count = try stream_io.read_some_timeout(self.io, self.stream, rest, self.wait);
            if (count == 0) return error.EndOfStream;
            received += count;
        }
    }

    /// Log in as `masteruser` with `masterauth`, if there are any. Returns what the other server
    /// says if it does not like that.
    pub fn logIn(self: *const Peer, arena: Allocator, config: *Config) !?[]const u8 {
        const user = try config.text(arena, "masteruser") orelse "";
        const password = try config.text(arena, "masterauth") orelse "";
        if (user.len == 0 and password.len == 0) return null;
        const reply = if (user.len > 0)
            try self.ask(arena, &.{ "AUTH", user, password })
        else
            try self.ask(arena, &.{ "AUTH", password });
        return if (std.mem.eql(u8, reply, "+OK")) null else reply;
    }
};
