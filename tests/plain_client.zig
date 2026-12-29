//! A server and clients for tests of what single commands reply. They were written for a server
//! program at port 6379. Now each test program has servers of its own, at ports that are free.

const std = @import("std");
const running_server = @import("running_server.zig");
const streams = @import("stream_helpers.zig");

const Allocator = std.mem.Allocator;
const Io = std.Io;
const Running = running_server.Running;
const io = std.testing.io;

/// Where the server is that has started last.
var port_now: u16 = 0;

/// A server without data, for one test.
pub const TestServer = struct {
    gpa: Allocator,
    running: *Running,
    /// Where `appendonlydir` is, if the server has a log.
    log_dir: ?std.testing.TmpDir = null,

    pub fn start(gpa: Allocator) !TestServer {
        const running = try gpa.create(Running);
        errdefer gpa.destroy(running);
        try running.startWith(gpa, null);
        port_now = running.port;
        return .{ .gpa = gpa, .running = running };
    }

    pub fn startWithLog(gpa: Allocator) !TestServer {
        var log_dir = std.testing.tmpDir(.{});
        errdefer log_dir.cleanup();
        const path = try log_dir.dir.realPathFileAlloc(io, ".", gpa);
        defer gpa.free(path);
        const log_path = try std.fs.path.join(gpa, &.{ path, "appendonlydir" });
        defer gpa.free(log_path);
        const running = try gpa.create(Running);
        errdefer gpa.destroy(running);
        try running.startWith(gpa, .{ .path = log_path, .io = io });
        port_now = running.port;
        return .{ .gpa = gpa, .running = running, .log_dir = log_dir };
    }

    pub fn connect(self: *TestServer) !RespClient {
        return .{ .gpa = self.gpa, .stream = try self.running.connect() };
    }

    pub fn stop(self: *TestServer) void {
        self.running.deinit();
        self.gpa.destroy(self.running);
        if (self.log_dir) |*log_dir| log_dir.cleanup();
        port_now = 0;
    }
};

pub const RespClient = struct {
    gpa: Allocator,
    stream: Io.net.Stream,

    /// The tests name an address, but there is only one server.
    pub fn init(gpa: Allocator, _: []const u8, _: u16) !RespClient {
        return .{ .gpa = gpa, .stream = try streams.connect_port(port_now) };
    }

    pub fn deinit(self: *RespClient) void {
        self.stream.close(io);
    }

    /// The whole reply as it came. The caller owns it.
    pub fn sendCommand(self: *RespClient, words: []const []const u8) ![]u8 {
        var request: Io.Writer.Allocating = .init(self.gpa);
        defer request.deinit();
        try request.writer.print("*{d}\r\n", .{words.len});
        for (words) |word| try request.writer.print("${d}\r\n{s}\r\n", .{ word.len, word });
        try streams.write_all(self.stream, request.written());

        var reply: std.ArrayList(u8) = .empty;
        errdefer reply.deinit(self.gpa);
        while (try replyLen(reply.items) == null) {
            try reply.ensureUnusedCapacity(self.gpa, 4096);
            const len = try streams.read_some(self.stream, reply.unusedCapacitySlice());
            if (len == 0) break;
            reply.items.len += len;
        }
        return reply.toOwnedSlice(self.gpa);
    }

    /// For a command whose reply says nothing new.
    pub fn run(self: *RespClient, words: []const []const u8) !void {
        self.gpa.free(try self.sendCommand(words));
    }

    pub fn sendCommandExpectInteger(self: *RespClient, words: []const []const u8) !i64 {
        const text = try self.line(words, ':');
        defer self.gpa.free(text);
        return std.fmt.parseInt(i64, text, 10);
    }

    pub fn sendCommandExpectSimpleString(self: *RespClient, words: []const []const u8) ![]u8 {
        return self.line(words, '+');
    }

    pub fn sendCommandExpectError(self: *RespClient, words: []const []const u8) ![]u8 {
        return self.line(words, '-');
    }

    pub fn sendCommandExpectBulkString(self: *RespClient, words: []const []const u8) !?[]u8 {
        const reply = try self.sendCommand(words);
        defer self.gpa.free(reply);
        if (std.mem.eql(u8, reply, "$-1\r\n")) return null;
        if (!std.mem.startsWith(u8, reply, "$")) return unexpected(reply);
        const start = std.mem.find(u8, reply, "\r\n").? + 2;
        return try self.gpa.dupe(u8, reply[start .. reply.len - 2]);
    }

    /// A reply of one line, without its first character and its end.
    fn line(self: *RespClient, words: []const []const u8, kind: u8) ![]u8 {
        const reply = try self.sendCommand(words);
        defer self.gpa.free(reply);
        if (reply.len < 3 or reply[0] != kind) return unexpected(reply);
        return self.gpa.dupe(u8, reply[1 .. reply.len - 2]);
    }

    fn unexpected(reply: []const u8) error{UnexpectedReply} {
        std.debug.print("another kind of reply: {s}\n", .{reply});
        return error.UnexpectedReply;
    }
};

/// How long the reply is that `bytes` begins with, or null if there is more to come.
fn replyLen(bytes: []const u8) !?usize {
    // How many values there are yet to come
    var count: usize = 1;
    var len: usize = 0;
    while (count > 0) : (count -= 1) {
        const rest = bytes[len..];
        const line_len = std.mem.find(u8, rest, "\r\n") orelse return null;
        len += line_len + 2;
        const is_long = std.mem.findScalar(u8, "$!=*~>%", rest[0]) != null;
        if (!is_long) continue;
        // -1 stands for nothing
        const number = try std.fmt.parseInt(i64, rest[1..line_len], 10);
        const size = std.math.cast(usize, number) orelse continue;
        switch (rest[0]) {
            '$', '!', '=' => len += size + 2,
            '%' => count += 2 * size,
            else => count += size,
        }
        if (len > bytes.len) return null;
    }
    return len;
}
