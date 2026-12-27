//! When a change is in the log and, by the setting `appendfsync`, on the disk, and what happens if
//! the disk fails.
//!
//! The disk of these tests is the real one, but it can be told to fail, or to take its time.

const std = @import("std");
const testing = std.testing;
const running_server = @import("running_server.zig");

const Io = std.Io;
const Running = running_server.Running;
const exchange = running_server.exchange;
const expect_disconnected = running_server.expect_disconnected;
const expect_reply = running_server.expect_reply;
const write_all = running_server.write_all;

/// Upper bound on 1 ms polls while waiting for something in the server.
const poll_count_max = 20_000;

const Disk = struct {
    /// `waits` and `fails` are about syncs. A full disk takes no writes either.
    const State = enum(u8) { works, waits, fails, full };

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
        if (state.load(.monotonic) == .full) return error.NoSpaceLeft;
        return testing.io.vtable.fileWritePositional(userdata, file, header, data, splat, offset);
    }

    fn set(new: State) void {
        state.store(new, .monotonic);
    }

    /// Wait until so many syncs have begun.
    fn waitForSyncs(count: u32) !void {
        for (0..poll_count_max) |_| {
            if (sync_count.load(.monotonic) >= count) return;
            try testing.io.sleep(.fromMilliseconds(1), .awake);
        }
        return error.NoSync;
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

    fn isFailing(self: *Logged) bool {
        const server = self.running.server;
        server.turn.takeUncancelable();
        defer server.turn.pass();
        return server.aof.?.failing;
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
        "GET a\r\nSET b 2\r\nGET c\r\nDEL nothing\r\nINCR n\r\nPING\r\n",
        "$1\r\n1\r\n" ++ refusal ++ "$-1\r\n" ++ ":0\r\n" ++ refusal ++ "+PONG\r\n",
    );
    Disk.set(.works);
    try exchange(client, "SET d 4\r\n", "+OK\r\n");
    try testing.expect(try logged.holds("wal-", "d"));
}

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
