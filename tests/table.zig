//! `table.txt` has commands, and what a server answers to each of them. The tests ask Zoltraak, and
//! `zig build compare -- --table` asks Redis, so that nobody has to believe the table.

const std = @import("std");

const Io = std.Io;
const net = Io.net;

const text = @embedFile("table.txt");

pub const Protocol = enum { resp2, resp3 };

pub const Options = struct {
    protocol: Protocol,
    /// Leave out the chapters on what this Redis does not have.
    is_redis_7_0: bool = false,
};

/// Send all commands. Returns how many answers are wrong, and prints each of them.
pub fn play(gpa: std.mem.Allocator, io: Io, address: net.IpAddress, options: Options) !usize {
    var arena_state: std.heap.ArenaAllocator = .init(gpa);
    defer arena_state.deinit();
    var clients: [2]Client = undefined;
    for (&clients) |*client| try client.connect(io, address, .resp2);
    defer for (&clients) |*client| client.stream.close(io);

    var wrong_count: usize = 0;
    var is_left_out = false;
    var lines = std.mem.splitScalar(u8, text, '\n');
    while (lines.next()) |line| {
        defer _ = arena_state.reset(.retain_capacity);
        const arena = arena_state.allocator();
        if (std.mem.startsWith(u8, line, "# ")) {
            is_left_out = options.is_redis_7_0 and isElsewhere(line);
            for (&clients) |*client| try client.reconnect(io, address, options.protocol);
            _ = try clients[0].ask(arena, "FLUSHALL");
        }
        if (is_left_out or line.len == 0 or line[0] == '#') continue;
        var columns = std.mem.splitSequence(u8, line, "  ");
        const column = columns.first();
        const other = std.mem.cutPrefix(u8, column, "2: ");
        const command = other orelse column;
        const resp2 = columns.next() orelse return error.CommandWithoutAnswer;
        const expected = if (options.protocol == .resp3) columns.next() orelse resp2 else resp2;
        const answer = try clients[if (other == null) 0 else 1].ask(arena, command);
        if (matches(expected, answer)) continue;
        wrong_count += 1;
        std.debug.print("{t} {s}\n  {s}\n  and not {s}\n", .{
            options.protocol, command, answer, expected,
        });
    }
    return wrong_count;
}

/// Whether a chapter is about what Redis 7.0 does not have.
fn isElsewhere(title: []const u8) bool {
    for ([_][]const u8{ "# Later than Redis 7.0", "# Here only" }) |start| {
        if (std.mem.startsWith(u8, title, start)) return true;
    }
    return false;
}

/// Whether the answer is the expected one, in which `...` stands for anything.
pub fn matches(expected: []const u8, answer: []const u8) bool {
    var parts = std.mem.splitSequence(u8, expected, "...");
    var rest = std.mem.cutPrefix(u8, answer, parts.first()) orelse return false;
    while (parts.next()) |part| {
        const start = if (parts.peek() == null)
            std.mem.findLast(u8, rest, part) orelse return false
        else
            std.mem.find(u8, rest, part) orelse return false;
        rest = rest[start + part.len ..];
    }
    return rest.len == 0;
}

const Client = struct {
    stream: net.Stream,
    reader: net.Stream.Reader,
    buffer: [4096]u8,

    fn connect(self: *Client, io: Io, address: net.IpAddress, protocol: Protocol) !void {
        self.stream = try address.connect(io, .{ .mode = .stream });
        self.reader = self.stream.reader(io, &self.buffer);
        if (protocol == .resp2) return;
        var ignored: Io.Writer.Discarding = .init(&.{});
        try self.send("HELLO 3");
        try self.read(&ignored.writer);
    }

    fn reconnect(self: *Client, io: Io, address: net.IpAddress, protocol: Protocol) !void {
        const before = self.stream;
        try self.connect(io, address, protocol);
        before.close(io);
    }

    /// `recv` sends nothing, and waits for what comes by itself.
    fn ask(self: *Client, arena: std.mem.Allocator, command: []const u8) ![]const u8 {
        if (!std.mem.eql(u8, command, "recv")) try self.send(command);
        var answer: Io.Writer.Allocating = .init(arena);
        try self.read(&answer.writer);
        return answer.written();
    }

    /// In a word `^` stands for a space and `|` for a line end, and `''` is the empty word.
    fn send(self: *Client, command: []const u8) !void {
        var buffer: [1024]u8 = undefined;
        var stream_writer = self.stream.writer(self.reader.io, &buffer);
        const writer = &stream_writer.interface;
        try writer.print("*{d}\r\n", .{std.mem.countScalar(u8, command, ' ') + 1});
        var words = std.mem.splitScalar(u8, command, ' ');
        while (words.next()) |part| {
            const word = if (std.mem.eql(u8, part, "''")) "" else part;
            try writer.print("${d}\r\n", .{word.len});
            for (word) |byte| try writer.writeByte(switch (byte) {
                '^' => ' ',
                '|' => '\n',
                else => byte,
            });
            try writer.writeAll("\r\n");
        }
        try writer.flush();
    }

    /// Write the next answer as text. Each value has the character of its kind before it, and
    /// `|` stands for a line end.
    fn read(self: *Client, writer: *Io.Writer) !void {
        const reader = &self.reader.interface;
        const line = std.mem.trimEnd(u8, try reader.takeDelimiterInclusive('\n'), "\r\n");
        const kind = line[0];
        if (std.mem.findScalar(u8, "$=*~%>", kind) == null) return writer.writeAll(line);
        const len = try std.fmt.parseInt(i64, line[1..], 10);
        try writer.writeByte(kind);
        if (len < 0) return writer.writeAll("nil");
        const count: usize = @intCast(len);
        if (kind == '$' or kind == '=') {
            for (0..count) |_| switch (try reader.takeByte()) {
                '\r' => {},
                '\n' => try writer.writeByte('|'),
                else => |byte| try writer.writeByte(byte),
            };
            return reader.discardAll("\r\n".len);
        }
        try writer.writeByte('[');
        for (0..if (kind == '%') count * 2 else count) |index| {
            if (index > 0) try writer.writeByte(' ');
            try self.read(writer);
        }
        try writer.writeByte(']');
    }
};
