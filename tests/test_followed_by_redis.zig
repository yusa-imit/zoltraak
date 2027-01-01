//! A real Redis as the replica of this server, which this file plays the part of: what it gets has to
//! be what a Redis 7.0 reads, and mean the same a little later (`src/commands/redis_words.zig`).
//! `zig build compare -- --lead` does it with a real one.

const std = @import("std");
const testing = std.testing;
const running_server = @import("running_server.zig");
const streams = @import("stream_helpers.zig");
const write_script = @import("write_script.zig");

const Io = std.Io;
const Running = running_server.Running;

const io = testing.io;
const gpa = testing.allocator;

/// A Redis that has got all data from `server`, and a client of that.
const Followed = struct {
    server: Running,
    client: Io.net.Stream,
    link: Io.net.Stream,
    reader: Io.net.Stream.Reader,
    read_buffer: [4096]u8,
    /// Of what has been read
    words: std.heap.ArenaAllocator,
    replid: [40]u8,
    /// How much of the stream it has.
    offset: u64,

    /// `self` must not move until `deinit`.
    fn start(self: *Followed) !void {
        try self.server.start();
        errdefer self.server.deinit();
        self.client = try self.server.connect();
        errdefer self.client.close(io);
        self.words = .init(gpa);
        errdefer self.words.deinit();
        try self.connect();
    }

    fn deinit(self: *Followed) void {
        self.link.close(io);
        self.client.close(io);
        self.words.deinit();
        self.server.deinit();
    }

    /// Say what a Redis says before PSYNC.
    fn connect(self: *Followed) !void {
        self.link = try self.server.connect();
        errdefer self.link.close(io);
        self.reader = self.link.reader(io, &self.read_buffer);
        try self.ask("PING", "+PONG");
        try self.ask("REPLCONF listening-port 7000", "+OK");
        try self.ask("REPLCONF capa eof capa psync2", "+OK");
    }

    fn ask(self: *Followed, command: []const u8, expected: []const u8) !void {
        var buffer: [128]u8 = undefined;
        try streams.write_all(self.link, try write_script.encode(&buffer, command));
        try testing.expectEqualStrings(expected, try self.line());
    }

    fn line(self: *Followed) ![]const u8 {
        const bytes = try self.reader.interface.takeDelimiterInclusive('\n');
        return std.mem.trimEnd(u8, bytes, "\r\n");
    }

    /// Ask for all data, and return it.
    fn takeAll(self: *Followed) ![]const u8 {
        var buffer: [64]u8 = undefined;
        try streams.write_all(self.link, try write_script.encode(&buffer, "PSYNC ? -1"));
        var parts = std.mem.splitScalar(u8, try self.line(), ' ');
        try testing.expectEqualStrings("+FULLRESYNC", parts.first());
        self.replid = parts.next().?[0..40].*;
        self.offset = try std.fmt.parseInt(u64, parts.next().?, 10);
        const len = try std.fmt.parseInt(usize, (try self.line())[1..], 10);
        const data = try self.words.allocator().alloc(u8, len);
        try self.reader.interface.readSliceAll(data);
        return data;
    }

    /// The next command of the stream, its words separated by spaces. Only the time is left out.
    fn next(self: *Followed) ![]const u8 {
        const arena = self.words.allocator();
        while (true) {
            var command: std.ArrayList(u8) = .empty;
            const first = try self.line();
            self.offset += first.len + 2;
            for (0..try std.fmt.parseInt(usize, first[1..], 10)) |index| {
                const head = try self.line();
                const len = try std.fmt.parseInt(usize, head[1..], 10);
                self.offset += head.len + len + 4;
                if (index > 0) try command.append(arena, ' ');
                try command.appendSlice(arena, try self.reader.interface.take(len));
                _ = try self.reader.interface.take(2);
            }
            if (!std.mem.startsWith(u8, command.items, "PING")) return command.items;
        }
    }

    /// Let the client send a command, and see what the Redis gets of it: one line for each command. A
    /// `?` stands for any word, such as a time.
    fn expect(self: *Followed, sent: []const u8, expected: []const []const u8) !void {
        errdefer std.debug.print("after {s}\n", .{sent});
        for ([_][]const u8{ sent, "PUBLISH end 1" }) |command| {
            var buffer: [512]u8 = undefined;
            try streams.write_all(self.client, try write_script.encode(&buffer, command));
        }
        for (expected) |command| {
            const found = try self.next();
            errdefer std.debug.print("it gets {s}\n", .{found});
            var words = std.mem.splitScalar(u8, found, ' ');
            var expected_words = std.mem.splitScalar(u8, command, ' ');
            while (expected_words.next()) |word| {
                const other = words.next() orelse return error.TooShort;
                if (!std.mem.eql(u8, word, "?")) try testing.expectEqualStrings(word, other);
            }
            try testing.expectEqual(null, words.next());
        }
        try testing.expectEqualStrings("PUBLISH end 1", try self.next());
    }
};

const Case = struct { []const u8, []const []const u8 };

test "a Redis gets what it can read and run a little later" {
    var followed: Followed = undefined;
    try followed.start();
    defer followed.deinit();
    const data = try followed.takeAll();
    try testing.expectEqualStrings("REDIS00", data[0..7]);

    const cases = [_]Case{
        .{ "SET a 1", &.{ "SELECT 0", "SET a 1" } },
        // Until when a key lasts
        .{ "SET a 1 EX 100 GET", &.{"SET a 1 PXAT ?"} },
        .{ "APPEND a 2", &.{"APPEND a 2"} },
        .{ "INCRBYFLOAT a 0.5", &.{"SET a 12.5 PXAT ?"} },
        .{ "GETEX a PERSIST", &.{"PERSIST a"} },
        .{ "EXPIRE a 100 NX", &.{"PEXPIREAT a ?"} },
        .{ "GETEX a PXAT 1", &.{"DEL a"} },
        .{ "SETEX a 100 b", &.{"SET a b PXAT ?"} },
        .{ "PEXPIREAT a 1", &.{"DEL a"} },
        .{ "MSETEX 2 a 1 b 2 PX 90000", &.{ "SET a 1 PXAT ?", "SET b 2 PXAT ?" } },
        .{ "DELEX a IFEQ 1", &.{"DEL a"} },
        // It must not wait
        .{ "RPUSH l 1 2 3 4 5 6", &.{"RPUSH l 1 2 3 4 5 6"} },
        .{ "BLPOP none l 0", &.{"LMPOP 2 none l LEFT"} },
        .{ "BRPOP l 0", &.{"LMPOP 1 l RIGHT"} },
        .{ "BLMPOP 0 1 l LEFT COUNT 2", &.{"LMPOP 1 l LEFT COUNT 2"} },
        .{ "BLMOVE l m LEFT RIGHT 0", &.{"LMOVE l m LEFT RIGHT"} },
        .{ "BRPOPLPUSH l m 0", &.{"RPOPLPUSH l m"} },
        .{ "ZADD z 1 a 2 b 3 c 4 d", &.{"ZADD z 1 a 2 b 3 c 4 d"} },
        .{ "BZPOPMIN z 0", &.{"ZMPOP 1 z MIN"} },
        .{ "BZPOPMAX z 0", &.{"ZMPOP 1 z MAX"} },
        .{ "BZMPOP 0 1 z MIN", &.{"ZMPOP 1 z MIN"} },
        // Fields
        .{ "HINCRBYFLOAT h f 1.5", &.{"HSET h f 1.5"} },
        .{ "HEXPIRE h 100 FIELDS 1 f", &.{"HPEXPIREAT h ? FIELDS 1 f"} },
        .{ "HGETEX h PERSIST FIELDS 1 f", &.{"HPERSIST h FIELDS 1 f"} },
        .{
            "HSETEX h EX 100 FIELDS 2 g 1 i 2",
            &.{
                "HSET h g 1",                "HPEXPIREAT h ? FIELDS 1 g", "HSET h i 2",
                "HPEXPIREAT h ? FIELDS 1 i",
            },
        },
        .{ "HGETDEL h FIELDS 2 g none", &.{ "HDEL h g", "HDEL h none" } },
    };
    for (cases) |case| try followed.expect(case[0], case[1]);
}

test "a Redis gets what has come of a command for a stream" {
    var followed: Followed = undefined;
    try followed.start();
    defer followed.deinit();
    _ = try followed.takeAll();
    const cases = [_]Case{
        .{ "XADD s 1-1 a 1", &.{ "SELECT 0", "XADD s 1-1 a 1" } },
        .{ "XADD none NOMKSTREAM 1-1 a 1", &.{} },
        .{ "XADD s MAXLEN ~ 100 1-* a 2", &.{"XADD s MAXLEN = 2 1-2 a 2"} },
        .{ "XADD s * a 3", &.{"XADD s ? a 3"} },
        .{ "XGROUP CREATE s g 0", &.{"XGROUP CREATE s g 0"} },
        .{
            "XREADGROUP GROUP g c COUNT 2 BLOCK 1 STREAMS s >",
            &.{
                "XCLAIM s g c 0 1-2 1-1 TIME ? RETRYCOUNT 1 FORCE JUSTID",
                "XGROUP SETID s g 1-2 ENTRIESREAD 2",
            },
        },
        .{
            "XREADGROUP COUNT 1 GROUP g c STREAMS s 1-1",
            &.{
                "XGROUP CREATECONSUMER s g c",
                "XCLAIM s g c 0 1-2 TIME ? RETRYCOUNT 2 FORCE JUSTID LASTID 1-2",
            },
        },
        .{
            "XCLAIM s g d 0 1-1 7-7",
            &.{
                "XGROUP CREATECONSUMER s g d",
                "XCLAIM s g d 0 1-1 TIME ? RETRYCOUNT 2 FORCE JUSTID LASTID 1-2",
                "XACK s g 7-7",
            },
        },
        .{ "XAUTOCLAIM s g e 100000 0", &.{"XGROUP CREATECONSUMER s g e"} },
        .{ "XDEL s 1-1", &.{"XDEL s 1-1"} },
        .{
            "XAUTOCLAIM s g e 0 0 JUSTID",
            &.{
                "XGROUP CREATECONSUMER s g e",
                "XCLAIM s g e 0 1-2 TIME ? RETRYCOUNT 2 FORCE JUSTID LASTID 1-2",
                "XACK s g 1-1",
            },
        },
        .{ "XDELEX s DELREF IDS 1 1-2", &.{ "XACK s g 1-2", "XDEL s 1-2" } },
        .{ "XTRIM s MINID 9-9", &.{} },
        .{ "XTRIM s MAXLEN 0", &.{"XTRIM s MAXLEN = 0"} },
    };
    for (cases) |case| try followed.expect(case[0], case[1]);
}

test "a Redis is told when something has expired, before something new takes its place" {
    var followed: Followed = undefined;
    try followed.start();
    defer followed.deinit();
    _ = try followed.takeAll();
    try followed.expect("SET k v PX 1", &.{ "SELECT 0", "SET k v PXAT ?" });
    try followed.expect("HSET h f 1 g 2", &.{"HSET h f 1 g 2"});
    try followed.expect("HPEXPIRE h 1 FIELDS 1 f", &.{"HPEXPIREAT h ? FIELDS 1 f"});
    try io.sleep(.fromMilliseconds(5), .awake);
    // The server may have looked for what has expired meanwhile
    for ([_][]const u8{ "RPUSH k 1", "HINCRBY h f 1" }) |command| {
        var buffer: [64]u8 = undefined;
        try streams.write_all(followed.client, try write_script.encode(&buffer, command));
    }
    var found: std.ArrayList([]const u8) = .empty;
    for (0..4) |_| try found.append(followed.words.allocator(), try followed.next());
    for ([_][2][]const u8{ .{ "DEL k", "RPUSH k 1" }, .{ "HDEL h f", "HINCRBY h f 1" } }) |pair| {
        var places: [2]usize = undefined;
        for (pair, &places) |wanted, *place| place.* = for (found.items, 0..) |command, index| {
            if (std.mem.eql(u8, wanted, command)) break index;
        } else return error.NotTold;
        try testing.expect(places[0] < places[1]);
    }
}

test "a Redis whose link was cut goes on where it was, if it could read all of it" {
    var followed: Followed = undefined;
    try followed.start();
    defer followed.deinit();
    // A Zoltraak was first, so that there is something that only one can read
    const other = try followed.server.connect();
    defer other.close(io);
    try running_server.exchange(other, "REPLCONF capa zoltraak\r\n", "+OK\r\n");
    try streams.write_all(other, "PSYNC ? -1\r\n");
    var byte: [1]u8 = undefined;
    try testing.expectEqual(1, try streams.read_some(other, &byte));
    const replid = followed.server.server.repl.replid;
    var buffer: [128]u8 = undefined;
    const ask = try std.fmt.bufPrint(&buffer, "PSYNC {s} 1", .{&replid});
    var request_buf: [256]u8 = undefined;
    try streams.write_all(followed.link, try write_script.encode(&request_buf, ask));
    try testing.expect(std.mem.startsWith(u8, try followed.line(), "+FULLRESYNC"));
    followed.link.close(io);

    try followed.connect();
    _ = try followed.takeAll();
    try followed.expect("SET k v EX 100", &.{ "SELECT 0", "SET k v PXAT ?" });
    followed.link.close(io);
    try streams.write_all(followed.client, "SET k w EX 100\r\n");
    try followed.connect();
    const again = try std.fmt.bufPrint(&buffer, "PSYNC {s} {d}", .{
        &followed.replid, followed.offset + 1,
    });
    try streams.write_all(followed.link, try write_script.encode(&request_buf, again));
    try testing.expect(std.mem.startsWith(u8, try followed.line(), "+CONTINUE"));
    while (true) {
        const command = try followed.next();
        if (std.mem.startsWith(u8, command, "SET k w PXAT ")) break;
        try testing.expect(std.mem.startsWith(u8, command, "SELECT"));
    }
}
