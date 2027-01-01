//! When a change is in the log and, by the setting `appendfsync`, on the disk, and what happens if
//! the disk fails.
//!
//! The disk of these tests is the real one, but it can be told to fail, or to take its time.

const std = @import("std");
const testing = std.testing;
const running_server = @import("running_server.zig");
const session = @import("session.zig");
const zoltraak = @import("zoltraak");

const Io = std.Io;
const Running = running_server.Running;
const exchange = running_server.exchange;
const expect_disconnected = running_server.expect_disconnected;
const expect_reply = running_server.expect_reply;
const write_all = running_server.write_all;

/// Upper bound on 1 ms polls while waiting for something in the server.
const poll_count_max = 20_000;

const Disk = struct {
    /// `waits` and `fails` are about syncs. A disk that is stuck does nothing until it is not, and
    /// a full one takes no writes.
    const State = enum(u8) { works, waits, fails, stuck, full };

    var state: std.atomic.Value(State) = .init(.works);
    var sync_count: std.atomic.Value(u32) = .init(0);
    var write_count: std.atomic.Value(u32) = .init(0);
    var vtable: Io.VTable = undefined;

    /// The usual `Io` with this disk.
    fn open() Io {
        state.raw = .works;
        sync_count.raw = 0;
        write_count.raw = 0;
        vtable = testing.io.vtable.*;
        vtable.fileSync = sync;
        vtable.fileWritePositional = write;
        return .{ .userdata = testing.io.userdata, .vtable = &vtable };
    }

    fn sync(userdata: ?*anyopaque, file: Io.File) Io.File.SyncError!void {
        _ = sync_count.fetchAdd(1, .monotonic);
        while (state.load(.monotonic) == .waits) {
            testing.io.sleep(.fromMilliseconds(1), .awake) catch {};
        }
        if (state.load(.monotonic) == .fails) return error.InputOutput;
        return testing.io.vtable.fileSync(userdata, file);
    }

    fn write(
        userdata: ?*anyopaque,
        file: Io.File,
        header: []const u8,
        data: []const []const u8,
        splat: usize,
        offset: u64,
    ) Io.File.WritePositionalError!usize {
        _ = write_count.fetchAdd(1, .monotonic);
        while (state.load(.monotonic) == .stuck) {
            testing.io.sleep(.fromMilliseconds(1), .awake) catch {};
        }
        if (state.load(.monotonic) == .full) return error.NoSpaceLeft;
        return testing.io.vtable.fileWritePositional(userdata, file, header, data, splat, offset);
    }

    fn set(new: State) void {
        state.store(new, .monotonic);
    }

    /// Wait until so many syncs have begun.
    fn waitForSyncs(count: u32) !void {
        return waitFor(&sync_count, count);
    }

    fn waitFor(counter: *const std.atomic.Value(u32), count: u32) !void {
        for (0..poll_count_max) |_| {
            if (counter.load(.monotonic) >= count) return;
            try testing.io.sleep(.fromMilliseconds(1), .awake);
        }
        return error.DiskNotUsed;
    }
};

/// A server that keeps its log in a directory of its own.
const Logged = struct {
    running: Running,
    dir: testing.TmpDir,
    path: []const u8,

    fn start(self: *Logged) !void {
        self.dir = testing.tmpDir(.{});
        errdefer self.dir.cleanup();
        const dir_path = try self.dir.dir.realPathFileAlloc(testing.io, ".", testing.allocator);
        defer testing.allocator.free(dir_path);
        self.path = try std.fs.path.join(testing.allocator, &.{ dir_path, "log" });
        errdefer testing.allocator.free(self.path);
        const log: Running.Log = .{ .path = self.path, .io = Disk.open() };
        try self.running.startWith(testing.allocator, log);
    }

    fn deinit(self: *Logged) void {
        Disk.set(.works);
        self.running.deinit();
        testing.allocator.free(self.path);
        self.dir.cleanup();
    }

    fn isSynced(self: *Logged) bool {
        const aof = self.running.server.aof.?;
        return aof.isSynced(aof.end());
    }

    /// Whether a file of the log whose name starts with `prefix` has `text` in it.
    fn holds(self: *Logged, prefix: []const u8, text: []const u8) !bool {
        const dir = try self.dir.dir.openDir(testing.io, "log", .{ .iterate = true });
        defer dir.close(testing.io);
        var it = dir.iterate();
        while (try it.next(testing.io)) |entry| {
            if (!std.mem.startsWith(u8, entry.name, prefix)) continue;
            const data =
                try dir.readFileAlloc(testing.io, entry.name, testing.allocator, .unlimited);
            defer testing.allocator.free(data);
            if (std.mem.find(u8, data, text) != null) return true;
        }
        return false;
    }

    /// A server that finds what this one would leave behind if it were killed now, while nobody
    /// writes to it. The caller destroys it.
    fn restore(self: *Logged) !*zoltraak.server.Server {
        const io = testing.io;
        {
            const source = try self.dir.dir.openDir(io, "log", .{ .iterate = true });
            defer source.close(io);
            const target = try self.dir.dir.createDirPathOpen(io, "copy", .{});
            defer target.close(io);
            var it = source.iterate();
            while (try it.next(io)) |entry| {
                try source.copyFile(entry.name, target, entry.name, io, .{});
            }
        }
        const dir_path = try self.dir.dir.realPathFileAlloc(io, "copy", testing.allocator);
        defer testing.allocator.free(dir_path);
        const directory = try zoltraak.aof_directory.Directory.open(io, dir_path, .{});
        errdefer directory.close(io);
        const server = try zoltraak.server.Server.init(testing.allocator, io, .{});
        errdefer server.deinit();
        var buffer: [256]u8 = undefined;
        var problem: Io.Writer = .fixed(&buffer);
        try testing.expect(try zoltraak.restore.restoreLog(server, io, directory, &problem));
        return server;
    }

    fn isFailing(self: *Logged) bool {
        const server = self.running.server;
        server.turn.takeUncancelable();
        defer server.turn.pass();
        return server.aof.?.failing;
    }

    /// Send a request that is one command, and wait until that has run. It need not have a reply.
    fn runCommand(self: *Logged, client: Io.net.Stream, request: []const u8) !void {
        const count_before = self.countCommands();
        try write_all(client, request);
        for (0..poll_count_max) |_| {
            if (self.countCommands() > count_before) return;
            try testing.io.sleep(.fromMilliseconds(1), .awake);
        }
        return error.CommandNotRun;
    }

    fn countCommands(self: *Logged) u64 {
        const server = self.running.server;
        server.turn.takeUncancelable();
        defer server.turn.pass();
        return server.state.statistics.commands_count;
    }

    fn waitUntilFailing(self: *Logged) !void {
        for (0..poll_count_max) |_| {
            if (self.isFailing()) return;
            try testing.io.sleep(.fromMilliseconds(1), .awake);
        }
        return error.NotFailing;
    }

    fn waitUntilSynced(self: *Logged) !void {
        for (0..poll_count_max) |_| {
            if (self.isSynced()) return;
            try testing.io.sleep(.fromMilliseconds(1), .awake);
        }
        return error.NotSynced;
    }
};

fn expectNothing(client: Io.net.Stream) !void {
    var byte: [1]u8 = undefined;
    var data = [_][]u8{&byte};
    const operation: Io.Operation = .{
        .net_read = .{ .socket_handle = client.socket.handle, .data = &data },
    };
    const timeout: Io.Timeout = .{ .duration = .{ .raw = .fromMilliseconds(50), .clock = .awake } };
    try testing.expectError(error.Timeout, testing.io.operateTimeout(operation, timeout));
}

test "with always nobody hears of a change before it is on the disk" {
    var logged: Logged = undefined;
    try logged.start();
    defer logged.deinit();
    const running = &logged.running;
    const writer = try running.connect();
    defer writer.close(testing.io);
    const reader = try running.connect();
    defer reader.close(testing.io);
    try exchange(writer, "SET before 1\r\nCONFIG SET appendfsync always\r\n", "+OK\r\n+OK\r\n");
    try testing.expect(logged.isSynced());
    try running_server.speak_resp3(writer);
    try exchange(writer, "SUBSCRIBE news\r\n", ">3\r\n$9\r\nsubscribe\r\n$4\r\nnews\r\n:1\r\n");

    Disk.set(.waits);
    const sync_count = Disk.sync_count.load(.monotonic);
    try write_all(writer, "SET k v\r\nGET k\r\n");
    try Disk.waitForSyncs(sync_count + 1);
    try write_all(reader, "GET k\r\n");
    try expectNothing(writer);
    try expectNothing(reader);
    // Not even if another client sends it something
    const other = try running.connect();
    defer other.close(testing.io);
    try write_all(other, "PUBLISH news a\r\n");
    try expectNothing(other);
    try expectNothing(writer);

    Disk.set(.works);
    const message = ">3\r\n$7\r\nmessage\r\n$4\r\nnews\r\n$1\r\na\r\n";
    try expect_reply(writer, "+OK\r\n$1\r\nv\r\n" ++ message);
    try expect_reply(reader, "$1\r\nv\r\n");
    try expect_reply(other, ":1\r\n");
    try testing.expect(logged.isSynced());

    // One sync is enough for all that has come meanwhile
    const count_before = Disk.sync_count.load(.monotonic);
    var request_buf: [2000]u8 = undefined;
    var replies_buf: [2000]u8 = undefined;
    var request_writer: Io.Writer = .fixed(&request_buf);
    var replies_writer: Io.Writer = .fixed(&replies_buf);
    for (1..101) |number| {
        try request_writer.writeAll("INCR n\r\n");
        try replies_writer.print(":{d}\r\n", .{number});
    }
    try exchange(writer, request_writer.buffered(), replies_writer.buffered());
    try testing.expect(Disk.sync_count.load(.monotonic) - count_before < 20);
}

test "with everysec the changes get to the disk while nobody waits for them" {
    var logged: Logged = undefined;
    try logged.start();
    defer logged.deinit();
    const client = try logged.running.connect();
    defer client.close(testing.io);
    Disk.set(.waits);
    try exchange(client, "SET k v\r\nGET k\r\n", "+OK\r\n$1\r\nv\r\n");
    try testing.expect(!logged.isSynced());
    const count = Disk.sync_count.load(.monotonic);
    try Disk.waitForSyncs(count + 1);
    try exchange(client, "SET k w\r\nGET k\r\n", "+OK\r\n$1\r\nw\r\n");
    Disk.set(.works);
    try logged.waitUntilSynced();

    try exchange(client, "SET k x\r\nWAITAOF 1 0 0\r\n", "+OK\r\n*2\r\n:1\r\n:0\r\n");
    try testing.expect(logged.isSynced());
    // It does not leave out what the server has written only for the system
    try exchange(client, "CONFIG SET appendfsync no\r\nSET k y\r\n", "+OK\r\n+OK\r\n");
    try testing.io.sleep(.fromMilliseconds(1500), .awake);
    try testing.expect(!logged.isSynced());
    try exchange(client, "WAITAOF 1 0 0\r\n", "*2\r\n:1\r\n:0\r\n");
    try testing.expect(logged.isSynced());
}

test "WAITAOF waits until replicas have it on their disk" {
    var primary: Running = undefined;
    try primary.start();
    defer primary.deinit();
    const client = try primary.connect();
    defer client.close(testing.io);
    var replica: Logged = undefined;
    try replica.start();
    defer replica.deinit();
    {
        const admin = try replica.running.connect();
        defer admin.close(testing.io);
        var buffer: [64]u8 = undefined;
        const format = "REPLICAOF 127.0.0.1 {d}\r\nCONFIG SET appendfsync no\r\n";
        const request = try std.fmt.bufPrint(&buffer, format, .{primary.port});
        try exchange(admin, request, "+OK\r\n+OK\r\n");
    }
    // Nothing brings it to that disk by itself, so it has to be asked to
    try exchange(client, "SET k v\r\nWAITAOF 0 1 0\r\n", "+OK\r\n*2\r\n:0\r\n:1\r\n");
    try testing.expect(replica.isSynced());

    // It has the change, but only in memory and with the system
    Disk.set(.waits);
    try exchange(client, "SET k w\r\nWAIT 1 0\r\n", "+OK\r\n:1\r\n");
    try exchange(client, "WAITAOF 0 1 50\r\n", "*2\r\n:0\r\n:0\r\n");
    try testing.expect(!replica.isSynced());
    Disk.set(.works);
    try exchange(client, "WAITAOF 0 1 0\r\n", "*2\r\n:0\r\n:1\r\n");
    try testing.expect(replica.isSynced());
    try exchange(client, "WAITAOF 0 2 50\r\n", "*2\r\n:0\r\n:1\r\n");

    // A disk that takes nothing more has nothing
    Disk.set(.fails);
    try exchange(client, "SET k x\r\nWAITAOF 0 1 200\r\n", "+OK\r\n*2\r\n:0\r\n:0\r\n");
    Disk.set(.works);
    try exchange(client, "SET k y\r\nWAITAOF 0 1 0\r\n", "+OK\r\n*2\r\n:0\r\n:1\r\n");
    try testing.expect(replica.isSynced());
}

test "a replica says without being asked what is on its disk" {
    var primary: Running = undefined;
    try primary.start();
    defer primary.deinit();
    const client = try primary.connect();
    defer client.close(testing.io);
    var replica: Logged = undefined;
    try replica.start();
    defer replica.deinit();
    const admin = try replica.running.connect();
    defer admin.close(testing.io);
    var buffer: [64]u8 = undefined;
    const request = try std.fmt.bufPrint(&buffer, "REPLICAOF 127.0.0.1 {d}\r\n", .{primary.port});
    try exchange(admin, request, "+OK\r\n");
    try exchange(client, "SET k v\r\nWAIT 1 0\r\n", "+OK\r\n:1\r\n");
    const repl = &primary.server.repl;
    for (0..poll_count_max) |_| {
        {
            primary.server.turn.takeUncancelable();
            defer primary.server.turn.pass();
            if (repl.replicas.items[0].synced_offset >= repl.repl_offset) break;
        }
        try testing.io.sleep(.fromMilliseconds(1), .awake);
    } else return error.NothingSaid;
    try testing.expect(replica.isSynced());
}

test "WAITAOF refuses what makes no sense" {
    var logged: Logged = undefined;
    try logged.start();
    defer logged.deinit();
    const client = try logged.running.connect();
    defer client.close(testing.io);
    const range = "-ERR value is out of range, ";
    for ([_][2][]const u8{
        .{ "WAITAOF 0 0", "-ERR wrong number of arguments for 'waitaof' command" },
        .{ "WAITAOF 2 0 0", range ++ "value must between 0 and 1" },
        .{ "WAITAOF x 0 0", range ++ "value must between 0 and 1" },
        .{ "WAITAOF 0 -1 0", range ++ "must be positive" },
        .{ "WAITAOF 0 0 -1", "-ERR timeout is negative" },
        .{ "WAITAOF 0 0 x", "-ERR timeout is not an integer or out of range" },
        .{ "WAIT 0 -1", "-ERR timeout is negative" },
        .{ "WAIT 0 x", "-ERR timeout is not an integer or out of range" },
    }) |case| {
        var request_buf: [64]u8 = undefined;
        var reply_buf: [128]u8 = undefined;
        const request = try std.fmt.bufPrint(&request_buf, "{s}\r\n", .{case[0]});
        const reply = try std.fmt.bufPrint(&reply_buf, "{s}\r\n", .{case[1]});
        try exchange(client, request, reply);
    }
    // What is there already counts without waiting for it
    Disk.set(.waits);
    try exchange(client, "SET k v\r\nWAITAOF 0 0 0\r\n", "+OK\r\n*2\r\n:0\r\n:0\r\n");
    Disk.set(.works);
    try exchange(client, "WAITAOF 1 0 0\r\n", "*2\r\n:1\r\n:0\r\n");
    try exchange(client, "WAITAOF 0 0 0\r\n", "*2\r\n:1\r\n:0\r\n");

    // Without a log there is nothing to wait for
    var plain: Running = undefined;
    try plain.start();
    defer plain.deinit();
    const other = try plain.connect();
    defer other.close(testing.io);
    const no_log = "-ERR WAITAOF cannot be used when numlocal is set but appendonly is disabled.\r\n";
    try exchange(other, "WAITAOF 1 0 0\r\n", no_log);
}

test "a change that the disk has not taken is not told, and the next snapshot has it" {
    var logged: Logged = undefined;
    try logged.start();
    defer logged.deinit();
    const running = &logged.running;
    {
        const client = try running.connect();
        defer client.close(testing.io);
        try exchange(client, "CONFIG SET appendfsync always\r\n", "+OK\r\n");
        Disk.set(.fails);
        try write_all(client, "SET first here\r\n");
        try expect_disconnected(client);
    }
    const client = try running.connect();
    defer client.close(testing.io);
    // The next sync of the same file says that all is well, which is not true
    Disk.set(.works);
    try exchange(client, "SET second there\r\n", "+OK\r\n");
    try testing.expect(logged.isSynced());
    try testing.expect(try logged.holds("snapshot-", "first"));
    try testing.expect(!try logged.holds("wal-", "first"));
    try testing.expect(try logged.holds("wal-", "second"));

    // Without anyone who waits the server finds out itself, and takes no more changes
    try exchange(client, "CONFIG SET appendfsync everysec\r\n", "+OK\r\n");
    Disk.set(.fails);
    try exchange(client, "SET third 1\r\n", "+OK\r\n");
    const refusal = "-MISCONF Errors writing to the append-only file. ";
    try logged.waitUntilFailing();
    try exchange(client, "SET third 2\r\n", refusal ++ "No data can be changed until that works.\r\n");
    try exchange(client, "GET third\r\n", "$1\r\n1\r\n");
    Disk.set(.works);
    try exchange(client, "SET third 3\r\n", "+OK\r\n");
    try testing.expect(!logged.isFailing());
}

test "commands that come at once go into the log together" {
    var logged: Logged = undefined;
    try logged.start();
    defer logged.deinit();
    const client = try logged.running.connect();
    defer client.close(testing.io);
    const count_before = Disk.write_count.load(.monotonic);
    var request_buf: [4000]u8 = undefined;
    var replies_buf: [4000]u8 = undefined;
    var request_writer: Io.Writer = .fixed(&request_buf);
    var replies_writer: Io.Writer = .fixed(&replies_buf);
    for (1..101) |number| {
        try request_writer.print("SET key-{d} v\r\nINCR n\r\n", .{number});
        try replies_writer.print("+OK\r\n:{d}\r\n", .{number});
    }
    // They are there although nobody has asked for the reply to the last one
    try request_writer.writeAll("CLIENT REPLY OFF\r\nSET last v\r\n");
    try exchange(client, request_writer.buffered(), replies_writer.buffered());
    try write_all(client, "CLIENT REPLY ON\r\n");
    try expect_reply(client, "+OK\r\n");
    try testing.expect(Disk.write_count.load(.monotonic) - count_before < 50);
    try testing.expect(try logged.holds("wal-", "key-100"));
    try testing.expect(try logged.holds("wal-", "last"));
}

test "commands go on while others are written to the log, but no reply comes before that" {
    var logged: Logged = undefined;
    try logged.start();
    defer logged.deinit();
    var clients: [10]Io.net.Stream = undefined;
    for (&clients) |*client| client.* = try logged.running.connect();
    defer for (clients) |client| client.close(testing.io);
    const tracker = clients[0];
    try exchange(tracker, "SET k old\r\n", "+OK\r\n");
    try running_server.speak_resp3(tracker);
    try exchange(tracker, "CLIENT TRACKING ON\r\n", "+OK\r\n");

    const write_count = Disk.write_count.load(.monotonic);
    Disk.set(.stuck);
    for (clients[1..], 0..) |client, count| {
        try logged.runCommand(client, "INCR n\r\n");
        if (count == 0) try Disk.waitFor(&Disk.write_count, write_count + 1);
    }
    // Who only reads may have seen what is not in the log, so it waits as well
    try logged.runCommand(tracker, "GET k\r\n");
    for (clients) |client| try expectNothing(client);
    try testing.expectEqual(write_count + 1, Disk.write_count.load(.monotonic));
    // This has to be told after the reply that it is about
    try write_all(clients[1], "SET k new\r\n");
    try expectNothing(tracker);

    Disk.set(.works);
    try expect_reply(tracker, "$3\r\nold\r\n" ++ ">2\r\n$10\r\ninvalidate\r\n*1\r\n$1\r\nk\r\n");
    try expect_reply(clients[1], ":1\r\n+OK\r\n");
    for (clients[2..], 2..) |client, number| {
        var buffer: [16]u8 = undefined;
        try expect_reply(client, try std.fmt.bufPrint(&buffer, ":{d}\r\n", .{number}));
    }
    // One for the first, one for all others, one for the last, and now and then one that says how
    // far the log is on the disk
    try testing.expect(Disk.write_count.load(.monotonic) <= write_count + 5);
}

test "with a full disk only the commands that change something are refused" {
    var logged: Logged = undefined;
    try logged.start();
    defer logged.deinit();
    const client = try logged.running.connect();
    defer client.close(testing.io);
    try exchange(client, "SET a 1\r\n", "+OK\r\n");
    Disk.set(.full);
    const refusal = "-MISCONF Errors writing to the append-only file. " ++
        "No data can be changed until that works.\r\n";
    try exchange(
        client,
        "GET a\r\nSET b 2\r\nGET c\r\nINCR n\r\nPING\r\n",
        "$1\r\n1\r\n" ++ refusal ++ "$-1\r\n" ++ refusal ++ "+PONG\r\n",
    );
    // Now that it is known, no command that could change something runs at all
    try exchange(client, "DEL nothing\r\nGET a\r\n", refusal ++ "$1\r\n1\r\n");
    Disk.set(.works);
    try exchange(client, "SET d 4\r\n", "+OK\r\n");
    try testing.expect(try logged.holds("wal-", "d"));
}

test "a write to the log that fails when others have gone on is known to all who need it" {
    var logged: Logged = undefined;
    try logged.start();
    defer logged.deinit();
    var clients: [4]Io.net.Stream = undefined;
    for (&clients) |*client| client.* = try logged.running.connect();
    defer for (clients) |client| client.close(testing.io);
    const first, const second, const reader, const other = clients;
    try running_server.speak_resp3(second);
    try exchange(second, "SUBSCRIBE news\r\n", ">3\r\n$9\r\nsubscribe\r\n$4\r\nnews\r\n:1\r\n");

    const write_count = Disk.write_count.load(.monotonic);
    Disk.set(.stuck);
    try logged.runCommand(first, "SET a 1\r\n");
    try Disk.waitFor(&Disk.write_count, write_count + 1);
    try logged.runCommand(second, "INCR a\r\n");
    try logged.runCommand(reader, "GET a\r\n");
    try write_all(other, "PUBLISH news x\r\n");
    try expectNothing(other);
    Disk.set(.full);

    const refusal = "-MISCONF Errors writing to the append-only file. " ++
        "No data can be changed until that works.\r\n";
    const message = ">3\r\n$7\r\nmessage\r\n$4\r\nnews\r\n$1\r\nx\r\n";
    try expect_reply(first, refusal);
    try expect_reply(second, refusal ++ message);
    // It is so, and will be when the log has it
    try expect_reply(reader, "$1\r\n2\r\n");
    try expect_reply(other, ":1\r\n");
    try exchange(first, "INCR a\r\nGET a\r\n", refusal ++ "$1\r\n2\r\n");
    Disk.set(.works);
    try exchange(first, "INCR a\r\n", ":3\r\n");
    try testing.expect(!logged.isFailing());
    try testing.expect(try logged.holds("wal-", "INCR"));
}

test "a disk that fails now and then loses nothing that a client has heard of" {
    var logged: Logged = undefined;
    try logged.start();
    defer logged.deinit();
    const setter = try logged.running.connect();
    defer setter.close(testing.io);
    var prng: std.Random.DefaultPrng = .init(testing.random_seed);
    const random = prng.random();
    var is_over: std.atomic.Value(bool) = .init(false);
    var counters: [8]Counter = undefined;
    var counting: [counters.len]Io.Future(anyerror!void) = undefined;
    for (&counters, &counting, 0..) |*counter, *task, i| {
        counter.* = .{ .name = 'a' + @as(u8, @intCast(i)), .is_over = &is_over };
        task.* = try testing.io.concurrent(Counter.run, .{ counter, &logged.running });
    }
    for (0..60) |_| {
        try testing.io.sleep(.fromMilliseconds(random.uintLessThan(u32, 5)), .awake);
        Disk.set(random.enumValue(Disk.State));
        try testing.io.sleep(.fromMilliseconds(random.uintLessThan(u32, 5)), .awake);
        Disk.set(.works);
        const mode = if (random.boolean()) "always" else "everysec";
        try write_all(setter, "CONFIG SET appendfsync ");
        try write_all(setter, mode);
        try exchange(setter, "\r\n", "+OK\r\n");
    }
    is_over.store(true, .monotonic);
    for (&counting) |*task| try task.await(testing.io);
    // Something that failed last may still be only in memory
    try exchange(setter, "SET last v\r\n", "+OK\r\n");
    try testing.expect(!logged.isFailing());

    const database = &logged.running.server.databases[0];
    const restored = try logged.restore();
    defer restored.deinit();
    var refused_count: u64 = 0;
    for (counters) |counter| {
        errdefer std.debug.print("{any}\n", .{counter});
        const text = (try session.textOf(database, &.{counter.name})).?;
        const restored_text = try session.textOf(&restored.databases[0], &.{counter.name});
        try testing.expectEqualStrings(text, restored_text.?);
        try testing.expect(counter.told <= try std.fmt.parseInt(u64, text, 10));
        try testing.expect(counter.told > 0);
        refused_count += counter.refused_count;
    }
    try testing.expect(refused_count > 0);
}

/// A client that counts, and looks how far others have come.
const Counter = struct {
    name: u8,
    is_over: *const std.atomic.Value(bool),
    /// The highest number that anyone has heard of this counter.
    told: u64 = 0,
    refused_count: u64 = 0,

    fn run(self: *Counter, running: *Running) anyerror!void {
        while (!self.is_over.load(.monotonic)) {
            const client = try running.connect();
            defer client.close(testing.io);
            self.count(client) catch |err| switch (err) {
                // The log could not be synced
                error.EndOfStream, error.ReadFailed, error.WriteFailed => {},
                else => return err,
            };
        }
    }

    fn count(self: *Counter, client: Io.net.Stream) !void {
        var buffer: [256]u8 = undefined;
        var reader = client.reader(testing.io, &buffer);
        while (!self.is_over.load(.monotonic)) {
            try write_all(client, &.{ 'I', 'N', 'C', 'R', ' ', self.name, '\r', '\n' });
            const reply = try reader.interface.takeDelimiterExclusive('\n');
            reader.interface.toss(1);
            if (reply[0] == '-') {
                try testing.expect(std.mem.startsWith(u8, reply, "-MISCONF"));
                self.refused_count += 1;
                continue;
            }
            const value = try std.fmt.parseInt(u64, reply[1 .. reply.len - 1], 10);
            try testing.expect(value > self.told);
            self.told = value;
        }
    }
};

test "a snapshot for the log needs no room of the data, and gives way to a newer one" {
    var logged: Logged = undefined;
    try logged.start();
    defer logged.deinit();
    const server = logged.running.server;
    const aof = server.aof.?;
    const client = try logged.running.connect();
    defer client.close(testing.io);
    const value: [1 << 20]u8 = @splat('v');
    try write_all(client, "*3\r\n$3\r\nSET\r\n$3\r\nbig\r\n$1048576\r\n");
    try write_all(client, &value);
    try exchange(client, "\r\n", "+OK\r\n");
    var begun = begun: {
        server.turn.takeUncancelable();
        defer server.turn.pass();
        // Otherwise keys would have to go for it, if `maxmemory` says so
        const used = server.state.memory.used();
        const begun = try aof.beginRewrite(server.databases);
        try testing.expect(server.state.memory.used() < used + (1 << 16));
        break :begun begun;
    };
    defer begun.deinit();
    try exchange(client, "SET late 1\r\n", "+OK\r\n");
    try aof.writeRewrite(&begun);
    try testing.expect(begun.snapshot.len > value.len);

    server.turn.takeUncancelable();
    defer server.turn.pass();
    try testing.expect(try aof.finishRewrite(&begun));
    try testing.expect(try logged.holds("snapshot-", "big"));
    try testing.expect(!try logged.holds("snapshot-", "late"));
    try testing.expect(try logged.holds("wal-", "late"));

    var old = try aof.beginRewrite(server.databases);
    defer old.deinit();
    try aof.rewrite(server.databases);
    try aof.writeRewrite(&old);
    try testing.expect(!try aof.finishRewrite(&old));
    try testing.expect(try logged.holds("snapshot-", "late"));
    try testing.expect(!try logged.holds("wal-", "late"));
}
