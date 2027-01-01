//! REPLICAOF with a real Redis (`src/replica_link.zig`), which this file plays the part of: its
//! bytes are those of Redis 7.0 and Valkey. `zig build compare -- --follow` does it with a real one.

const std = @import("std");
const testing = std.testing;
const running_server = @import("running_server.zig");
const streams = @import("stream_helpers.zig");
const write_script = @import("write_script.zig");
const zoltraak = @import("zoltraak");

const Io = std.Io;
const Running = running_server.Running;

const io = testing.io;
const gpa = testing.allocator;

const id = "0123456789abcdef0123456789abcdef01234567";
const other_id = "76543210fedcba9876543210fedcba9876543210";
const mark = "fedcba9876543210fedcba9876543210fedcba98";

/// The key "a" with the value "v", and "gone" with one that has expired at `past_ms`.
const file_content = "REDIS0010" ++ "\xFA\x09redis-ver\x057.0.0" ++ "\xFE\x00" ++
    "\x00\x01a\x01v" ++ "\xFC" ++ past_bytes ++ "\x00\x04gone\x01v" ++ "\xFF";
const past_ms = 1_000_000_000_000;
const past_text = std.fmt.comptimePrint("{d}", .{past_ms});
const past_bytes = "\x00\x10\xA5\xD4\xE8\x00\x00\x00";

fn file() [file_content.len + 8]u8 {
    var bytes: [file_content.len + 8]u8 = undefined;
    bytes[0..file_content.len].* = file_content.*;
    const checksum = std.hash.crc.@"CRC-64/REDIS".hash(file_content);
    std.mem.writeInt(u64, bytes[file_content.len..], checksum, .little);
    return bytes;
}

/// A Redis with one replica, which is a server of this process.
const Redis = struct {
    listener: Io.net.Server,
    replica: Running,
    /// Where the replica has its log.
    dir: testing.TmpDir,
    log_path: []const u8,
    link: Io.net.Stream,
    reader: Io.net.Stream.Reader,
    read_buffer: [4096]u8,
    /// Of what has been read
    words: std.heap.ArenaAllocator,
    /// How much it has passed on.
    offset: u64,

    /// Start both. `self` must not move until `deinit`.
    fn start(self: *Redis) !void {
        const address = try Io.net.IpAddress.parse("127.0.0.1", 0);
        self.listener = try address.listen(io, .{});
        errdefer self.listener.deinit(io);
        self.dir = testing.tmpDir(.{});
        errdefer self.dir.cleanup();
        const dir_path = try self.dir.dir.realPathFileAlloc(io, ".", gpa);
        defer gpa.free(dir_path);
        self.log_path = try std.fs.path.join(gpa, &.{ dir_path, "log" });
        errdefer gpa.free(self.log_path);
        try self.replica.startWith(gpa, .{ .path = self.log_path, .io = io });
        errdefer self.replica.deinit();
        self.words = .init(gpa);
        self.offset = 0;
        var command_buf: [64]u8 = undefined;
        const port = self.listener.socket.address.getPort();
        const command = try std.fmt.bufPrint(&command_buf, "REPLICAOF 127.0.0.1 {d}", .{port});
        try self.ask(command, "+OK\r\n");
        try self.accept();
    }

    fn deinit(self: *Redis) void {
        self.link.close(io);
        self.replica.deinit();
        self.listener.deinit(io);
        self.words.deinit();
        gpa.free(self.log_path);
        self.dir.cleanup();
    }

    /// Take the link that the replica makes, up to its PSYNC.
    fn accept(self: *Redis) !void {
        self.link = try self.listener.accept(io);
        errdefer self.link.close(io);
        self.reader = self.link.reader(io, &self.read_buffer);
        try self.expect(&.{"PING"});
        try self.send("+PONG\r\n");
        for (0..2) |_| {
            const words = try self.next();
            try testing.expectEqualStrings("REPLCONF", words[0]);
            try self.send("+OK\r\n");
        }
    }

    fn cut(self: *Redis) !void {
        self.link.close(io);
        try self.accept();
    }

    fn send(self: *Redis, bytes: []const u8) !void {
        try streams.write_all(self.link, bytes);
    }

    /// Pass commands on, words separated by spaces.
    fn pass(self: *Redis, commands: []const []const u8) !void {
        for (commands) |command| {
            var request_buf: [512]u8 = undefined;
            const request = try write_script.encode(&request_buf, command);
            try self.send(request);
            self.offset += request.len;
        }
    }

    /// The next command of the replica. While it loads data it sends an empty line every second, which
    /// a Redis skips.
    fn next(self: *Redis) ![]const []const u8 {
        const arena = self.words.allocator();
        while (try self.reader.interface.peekByte() == '\n') self.reader.interface.toss(1);
        const words = try arena.alloc([]const u8, try self.number('*'));
        for (words) |*word| {
            const len = try self.number('$');
            word.* = try arena.dupe(u8, try self.reader.interface.take(len));
            _ = try self.reader.interface.take(2);
        }
        return words;
    }

    fn number(self: *Redis, kind: u8) !usize {
        const line = try self.reader.interface.takeDelimiterInclusive('\n');
        try testing.expectEqual(kind, line[0]);
        return std.fmt.parseInt(usize, std.mem.trimEnd(u8, line[1..], "\r\n"), 10);
    }

    fn expect(self: *Redis, expected: []const []const u8) !void {
        const words = try self.next();
        try testing.expectEqual(expected.len, words.len);
        for (expected, words) |one, other| try testing.expectEqualStrings(one, other);
    }

    /// Wait until the replica says that it has everything.
    fn awaitReplica(self: *Redis) !void {
        try self.pass(&.{"REPLCONF GETACK *"});
        const offset = self.offset;
        while (true) {
            const words = try self.next();
            try testing.expectEqualStrings("ACK", words[1]);
            const acknowledged = try std.fmt.parseInt(u64, words[2], 10);
            try testing.expect(acknowledged <= offset);
            if (acknowledged == offset) return;
        }
    }

    /// Let the replica have the data as a file of a length that it knows.
    fn sendData(self: *Redis) !void {
        try self.expect(&.{ "PSYNC", "?", "-1" });
        const data = file();
        var head_buf: [128]u8 = undefined;
        const head = "+FULLRESYNC {s} {d}\r\n${d}\r\n";
        try self.send(try std.fmt.bufPrint(&head_buf, head, .{ id, self.offset, data.len }));
        try self.send(&data);
    }

    /// Have the replica ask for what has come since it was cut off.
    fn expectToGoOn(self: *Redis, name: []const u8) !void {
        var offset_buf: [20]u8 = undefined;
        const next_offset = try std.fmt.bufPrint(&offset_buf, "{d}", .{self.offset + 1});
        try self.expect(&.{ "PSYNC", name, next_offset });
    }

    /// INFO of the replica has to have this.
    fn expectInfo(self: *Redis, section: []const u8, expected: []const u8) !void {
        const client = try self.replica.connect();
        defer client.close(io);
        var request_buf: [64]u8 = undefined;
        const request = try std.fmt.bufPrint(&request_buf, "INFO {s}\r\nQUIT\r\n", .{section});
        try streams.write_all(client, request);
        var reply_buf: [16 * 1024]u8 = undefined;
        var len: usize = 0;
        while (true) {
            const read_len = try streams.read_some(client, reply_buf[len..]);
            if (read_len == 0) break;
            len += read_len;
        }
        errdefer std.debug.print("{s}\n", .{reply_buf[0..len]});
        try testing.expect(std.mem.find(u8, reply_buf[0..len], expected) != null);
    }

    /// What the replica answers a client.
    fn ask(self: *Redis, command: []const u8, expected: []const u8) !void {
        const client = try self.replica.connect();
        defer client.close(io);
        var request_buf: [512]u8 = undefined;
        try streams.write_all(client, try write_script.encode(&request_buf, command));
        const reply_buf = try gpa.alloc(u8, expected.len);
        defer gpa.free(reply_buf);
        var len: usize = 0;
        while (len < reply_buf.len) {
            const read_len = try streams.read_some(client, reply_buf[len..]);
            if (read_len == 0) return error.ConnectionClosed;
            len += read_len;
            errdefer std.debug.print("{s} is {s}\n", .{ command, reply_buf[0..len] });
            try testing.expectEqualStrings(expected[0..len], reply_buf[0..len]);
        }
    }
};

test "the data of a Redis that sends it while it makes it" {
    var redis: Redis = undefined;
    try redis.start();
    defer redis.deinit();
    try redis.expect(&.{ "PSYNC", "?", "-1" });
    // It says that it is still there now and then
    try redis.send("\n\n+FULLRESYNC " ++ id ++ " 100\r\n\n");
    try redis.send("\n$EOF:" ++ mark ++ "\r\n");
    const data = file();
    for (data, 0..) |_, index| try redis.send(data[index..][0..1]);
    try redis.send(mark[0..7]);
    try io.sleep(.fromMilliseconds(20), .awake);
    try redis.send(mark[7..]);
    // It sends what has changed since only when the replica has said that it has the data
    try redis.expect(&.{ "REPLCONF", "ACK", "100" });
    redis.offset = 100;
    try redis.pass(&.{ "SELECT 3", "SET b 1" });
    try redis.awaitReplica();
    try redis.ask("GET a", "$1\r\nv\r\n");
    try redis.ask("SWAPDB 0 3", "-READONLY You can't write against a read only replica.\r\n");
    try redis.expectInfo("keyspace", "db0:keys=2,expires=1,");
    try redis.expectInfo("keyspace", "db3:keys=1,expires=0,");
}

test "what has expired, a Redis has to say" {
    var redis: Redis = undefined;
    try redis.start();
    defer redis.deinit();
    try redis.sendData();
    try redis.pass(&.{
        "SELECT 0",
        // The clock of the Redis may be behind, or this may have taken long to get here
        "PERSIST gone",
        "SET s v PXAT " ++ past_text,
        "APPEND s w",
        "PEXPIREAT a " ++ past_text,
        "SET s2 v",
        "GETEX s2 PXAT " ++ past_text,
        "HSET h f 1 g 2 i 3",
        "HPEXPIREAT h " ++ past_text ++ " FIELDS 2 f g",
        "HINCRBY h f 5",
        "HPERSIST h FIELDS 1 f",
        "RPUSH l 1 2",
        "PEXPIREAT l " ++ past_text,
        "SORT l BY nosort STORE sorted",
    });
    try redis.awaitReplica();
    try redis.ask("GET gone", "$1\r\nv\r\n");
    // For clients it is gone, but not for the Redis
    for ([_][]const u8{ "GET s", "GET a", "GET s2" }) |get| try redis.ask(get, "$-1\r\n");
    try redis.ask("LRANGE sorted 0 -1", "*2\r\n$1\r\n1\r\n$1\r\n2\r\n");
    try redis.ask("HMGET h f g i", "*3\r\n$1\r\n6\r\n$-1\r\n$1\r\n3\r\n");
    try redis.pass(&.{ "PERSIST s", "PERSIST a", "PERSIST s2", "HPERSIST h FIELDS 1 g" });
    try redis.awaitReplica();
    try redis.ask("GET s", "$2\r\nvw\r\n");
    try redis.ask("GET a", "$1\r\nv\r\n");
    try redis.ask("GET s2", "$1\r\nv\r\n");
    try redis.ask("HLEN h", ":3\r\n");

    // Its log says that they were there all the time
    redis.replica.deinit();
    defer redis.replica.start() catch unreachable;
    const directory = try zoltraak.aof_directory.Directory.open(io, redis.log_path, .{});
    const server = try zoltraak.server.Server.init(gpa, io, .{});
    defer server.deinit();
    var problem_buf: [256]u8 = undefined;
    var problem: Io.Writer = .fixed(&problem_buf);
    try testing.expect(try zoltraak.restore.restoreLog(server, io, directory, &problem));
    const data = &server.databases[0].data;
    for ([_][]const u8{ "gone", "s", "a", "s2", "h", "sorted" }) |key| {
        errdefer std.debug.print("key {s}\n", .{key});
        try testing.expect(data.contains(key));
    }
    try testing.expect(!data.contains("l"));
}

test "how long something lasts, as versions before 7.0 say it" {
    var redis: Redis = undefined;
    try redis.start();
    defer redis.deinit();
    try redis.sendData();
    try redis.pass(&.{
        "SELECT 0",       "SET a v EX 1000",      "SET b v PX 1000000", "SETEX c 1000 v",
        "SET d v",        "PSETEX d 1000000 v",   "SET e v",            "EXPIRE e 1000",
        "SET f v",        "PEXPIRE f 1000000 NX", "SET g v",            "GETEX g EX 1000",
        "RPUSH set 1000", "SET h EX EX 1000",
    });
    try redis.awaitReplica();
    for ([_][]const u8{ "a", "b", "c", "d", "e", "f", "g", "h" }) |key| {
        var command_buf: [16]u8 = undefined;
        errdefer std.debug.print("key {s}\n", .{key});
        try redis.ask(try std.fmt.bufPrint(&command_buf, "TTL {s}", .{key}), ":1000\r\n");
    }
}

test "a link to a Redis that was cut goes on, also with the one that took its place" {
    var redis: Redis = undefined;
    try redis.start();
    defer redis.deinit();
    try redis.sendData();
    try redis.pass(&.{ "SELECT 0", "RPUSH l 1" });
    try redis.awaitReplica();

    try redis.cut();
    try redis.expectToGoOn(id);
    try redis.send("\n+CONTINUE " ++ other_id ++ "\r\n");
    try redis.pass(&.{"RPUSH l 2"});
    try redis.awaitReplica();
    try redis.ask("GET a", "$1\r\nv\r\n");

    // From here on it has the other name
    try redis.cut();
    try redis.expectToGoOn(other_id);
    try redis.send("+CONTINUE\r\n");
    try redis.pass(&.{"RPUSH l 3"});
    try redis.awaitReplica();
    try redis.ask("LRANGE l 0 -1", "*3\r\n$1\r\n1\r\n$1\r\n2\r\n$1\r\n3\r\n");
}

test "a Redis can let its replica lead, and goes on from there" {
    var redis: Redis = undefined;
    try redis.start();
    defer redis.deinit();
    try redis.sendData();
    try redis.pass(&.{ "SELECT 0", "SET b 1" });
    try redis.awaitReplica();
    const client = try redis.replica.connect();
    defer client.close(io);
    var ask_buf: [128]u8 = undefined;
    const format = "PSYNC " ++ id ++ " {d} FAILOVER";
    const ask = try std.fmt.bufPrint(&ask_buf, format, .{redis.offset + 1});
    var request_buf: [256]u8 = undefined;
    try streams.write_all(client, try write_script.encode(&request_buf, ask));
    var reply_buf: [1024]u8 = undefined;
    var len: usize = 0;
    try awaitText(client, &reply_buf, &len, "+CONTINUE ");
    try redis.ask("SET b 2 EX 100", "+OK\r\n");
    // It gets nothing but what is new, as a Redis reads it
    try awaitText(client, &reply_buf, &len, "$1\r\nb\r\n$1\r\n2\r\n$4\r\nPXAT\r\n");
}

/// Read on until this has come.
fn awaitText(stream: Io.net.Stream, buffer: []u8, len: *usize, text: []const u8) !void {
    while (std.mem.find(u8, buffer[0..len.*], text) == null) {
        const read_len = try streams.read_some(stream, buffer[len.*..]);
        if (read_len == 0) return error.ConnectionClosed;
        len.* += read_len;
    }
}

test "commands of a Redis that fail here are counted" {
    var redis: Redis = undefined;
    try redis.start();
    defer redis.deinit();
    try redis.sendData();
    try redis.pass(&.{ "SELECT 0", "NOSUCH a", "LPUSH a 1", "SET b 1" });
    try redis.awaitReplica();
    try redis.expectInfo("stats", "unexpected_error_replies:2\r\n");
}
