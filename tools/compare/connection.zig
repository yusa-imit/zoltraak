//! One connection to a server that speaks the protocol of Redis.

const std = @import("std");
const Allocator = std.mem.Allocator;
const Io = std.Io;

pub const Reply = union(enum) {
    /// `+OK`
    status: []const u8,
    failure: []const u8,
    integer: i64,
    text: []const u8,
    /// `$-1`, `*-1` or `_`
    nothing,
    array: []const Reply,
    set: []const Reply,
    /// Keys and values take turns.
    map: []const Reply,
    /// As it was written.
    double: []const u8,
    boolean: bool,
};

pub const Connection = struct {
    io: Io,
    stream: Io.net.Stream,
    reader: Io.net.Stream.Reader,
    writer: Io.net.Stream.Writer,
    buffers: [2][64 * 1024]u8,

    /// `self` must stay where it is.
    pub fn open(self: *Connection, io: Io, port: u16) !void {
        const address: Io.net.IpAddress = .{ .ip4 = .loopback(port) };
        self.io = io;
        self.stream = try address.connect(io, .{ .mode = .stream });
        self.reader = self.stream.reader(io, &self.buffers[0]);
        self.writer = self.stream.writer(io, &self.buffers[1]);
    }

    pub fn close(self: *Connection) void {
        self.stream.close(self.io);
    }

    /// The command goes with the next `flush`.
    pub fn send(self: *Connection, words: []const []const u8) !void {
        const writer = &self.writer.interface;
        try writer.print("*{d}\r\n", .{words.len});
        for (words) |word| try writer.print("${d}\r\n{s}\r\n", .{ word.len, word });
    }

    pub fn flush(self: *Connection) !void {
        try self.writer.interface.flush();
    }

    pub fn ask(self: *Connection, arena: Allocator, words: []const []const u8) !Reply {
        try self.send(words);
        try self.flush();
        return self.read(arena);
    }

    pub fn read(self: *Connection, arena: Allocator) !Reply {
        const reader = &self.reader.interface;
        const line = std.mem.trimEnd(u8, try reader.takeDelimiterInclusive('\n'), "\r\n");
        if (line.len == 0) return error.UnknownReply;
        const rest = line[1..];
        return switch (line[0]) {
            '+' => .{ .status = try arena.dupe(u8, rest) },
            '-' => .{ .failure = try arena.dupe(u8, rest) },
            ':' => .{ .integer = try std.fmt.parseInt(i64, rest, 10) },
            ',' => .{ .double = try arena.dupe(u8, rest) },
            '#' => .{ .boolean = rest.len == 1 and rest[0] == 't' },
            '_' => .nothing,
            '$', '=' => {
                const len = try std.fmt.parseInt(i64, rest, 10);
                if (len < 0) return .nothing;
                const text = try reader.readAlloc(arena, @intCast(len + 2));
                return .{ .text = text[0..@intCast(len)] };
            },
            '*', '>' => {
                const len = try std.fmt.parseInt(i64, rest, 10);
                return if (len < 0) .nothing else .{ .array = try self.readAll(arena, len) };
            },
            '~' => .{ .set = try self.readAll(arena, try std.fmt.parseInt(i64, rest, 10)) },
            '%' => .{ .map = try self.readAll(arena, 2 * try std.fmt.parseInt(i64, rest, 10)) },
            else => error.UnknownReply,
        };
    }

    fn readAll(self: *Connection, arena: Allocator, len: i64) error{
        OutOfMemory,
        UnknownReply,
        ReadFailed,
        EndOfStream,
        StreamTooLong,
        Overflow,
        InvalidCharacter,
    }![]const Reply {
        const replies = try arena.alloc(Reply, @intCast(len));
        for (replies) |*reply| reply.* = try self.read(arena);
        return replies;
    }
};
