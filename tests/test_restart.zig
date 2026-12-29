//! What a client has written is there after the server process is killed and started again:
//! the values, when they expire, and in which database they are.
//!
//! These tests run the real program in a directory of their own, as the way from a command into
//! the file and back starts in `main`.

const std = @import("std");
const testing = std.testing;
const stored_data = @import("stored_data.zig");
const write_script = @import("write_script.zig");

const Io = std.Io;

const log_dir_path = "appendonlydir";
/// The log of a server that has not started it again.
const log_path = log_dir_path ++ "/wal-00000001.log";
/// What older versions had instead.
const aof_path = "appendonly.aof";
const rdb_path = "dump.rdb";

/// Upper bound on 10 ms polls while waiting for the server to listen.
const poll_count_max = 2000;

/// How many ports a server tries.
const start_count_max = 10;

/// A command line that ends the server instead of being sent to it.
const Stop = enum { kill, term, shutdown_nosave, shutdown_save };

test "every write command survives a crash, in every database" {
    var server: Process = undefined;
    try server.init();
    defer server.deinit();

    for ([_][]const u8{ "SELECT 0", "SELECT 3" }) |select| {
        try server.run(select);
        var lines: write_script.DataLines = .{};
        while (lines.next()) |line| try server.run(line);
    }
    try server.expectSameAfter(.kill);
    // Reading a snapshot that has all of this is another way than running the commands
    try server.run("BGREWRITEAOF");
    try server.waitForLog("the log starts again with a snapshot");
    try server.expectSameAfter(.kill);
    // The log goes on where the restart found its end
    try server.run("SELECT 3");
    try server.run("APPEND s:5 more");
    try server.expectSameAfter(.kill);
}

test "data is the same after each way to stop, also next to SAVE and BGREWRITEAOF" {
    // `>` ends a line that the next one depends on in time: it waits until keys have expired
    const cases = [_]struct { stop: Stop, lines: []const []const u8 }{
        // A counter that had expired starts at 0 again
        .{ .stop = .kill, .lines = &.{ "SET n 5 PX 1", ">", "INCR n" } },
        .{ .stop = .kill, .lines = &.{ "SETEX a 100 v", "SET b v EX 100", "EXPIRE a 200" } },
        .{ .stop = .kill, .lines = &.{ "XADD x * f v", "XADD x * f v" } },
        // The condition does not hold, so nothing is written
        .{ .stop = .kill, .lines = &.{ "SET k first", "SET k second NX", "SETNX k third" } },
        .{ .stop = .kill, .lines = &.{ "SET k first", "GETSET new v", "SET other v GET" } },
        .{ .stop = .kill, .lines = &.{ "SADD t a b c d e f g h", "SPOP t", "SPOP t 3" } },
        .{ .stop = .kill, .lines = &.{ "SELECT 2", "MULTI", "INCR n", "RPUSH l a", "EXEC" } },
        .{ .stop = .kill, .lines = &.{
            "SELECT 2",
            "EVAL redis.call('INCR',KEYS[1])redis.call('RPUSH',KEYS[2],'a')return(1) 2 n l",
        } },
        // After the script the client goes on in the database that it has selected itself
        .{ .stop = .kill, .lines = &.{
            "SELECT 2",
            "EVAL redis.call('SELECT',5)redis.call('INCR',KEYS[1])redis.call('SELECT',2)" ++
                "redis.call('INCR',KEYS[1])redis.call('SELECT',7)redis.call('INCR',KEYS[1]) 1 n",
            "INCR n",
        } },
        // An error in a script does not undo what it did before
        .{ .stop = .kill, .lines = &.{
            "SET s text", "!EVAL redis.call('INCR',KEYS[1])redis.call('INCR',KEYS[2]) 2 n s",
        } },
        .{ .stop = .kill, .lines = &.{ "RPUSH l a b c", "SAVE", "RPUSH l d", "SET k v" } },
        .{ .stop = .kill, .lines = &.{ "SELECT 9", "RPUSH l a", "SELECT 0", "BGREWRITEAOF" } },
        .{ .stop = .kill, .lines = &.{
            "RPUSH l a b c", "SETEX a 100 v", "BGREWRITEAOF", "SELECT 1", "RPUSH l d", "INCR n",
        } },
        .{ .stop = .kill, .lines = &.{ "SET k v", "MULTI", "INCR n", "BGREWRITEAOF", "EXEC" } },
        // Keys that had to go do not come back
        .{ .stop = .kill, .lines = &.{
            "SET k v",                 "SELECT 2",
            "RPUSH l a",               "CONFIG SET maxmemory-policy allkeys-lru",
            "CONFIG SET maxmemory 1b", "!SET k v",
            "CONFIG SET maxmemory 0",  "SET other v",
        } },
        .{ .stop = .kill, .lines = &.{ "SELECT 1", "SET k v", "FLUSHDB", "SET other v" } },
        .{ .stop = .kill, .lines = &.{ "SET a v", "SELECT 1", "SET b v", "SWAPDB 0 1", "INCR n" } },
        .{ .stop = .kill, .lines = &.{
            "FUNCTION LOAD #!lua^name=a|redis.register_function('f',function()end)",
            "FUNCTION LOAD #!lua^name=b|redis.register_function('g',function()end)",
            "BGREWRITEAOF",
            "FUNCTION LOAD REPLACE #!lua^name=a|redis.register_function('h',function()end)",
            "FUNCTION DELETE b",
        } },
        .{ .stop = .shutdown_save, .lines = &.{
            "FUNCTION LOAD #!lua^name=a|redis.register_function('f',function()end)",
            "FUNCTION FLUSH",
            "FUNCTION LOAD #!lua^name=b|redis.register_function('f',function()end)",
        } },
        .{ .stop = .term, .lines = &.{ "INCR n", "RPUSH l a b c", "SETEX a 100 v" } },
        .{ .stop = .shutdown_nosave, .lines = &.{ "INCR n", "RPUSH l a b c" } },
        .{ .stop = .shutdown_save, .lines = &.{ "INCR n", "RPUSH l a b c", "SETEX a 100 v" } },
    };
    for (cases) |case| {
        errdefer std.debug.print("after `{s}`\n", .{case.lines[0]});
        var server: Process = undefined;
        try server.init();
        defer server.deinit();
        for (case.lines) |line| {
            if (line[0] != '>') try server.run(line) else {
                try testing.io.sleep(.fromMilliseconds(20), .awake);
            }
        }
        // Twice, as reading the log must not change it
        try server.expectSameAfter(case.stop);
        try server.expectSameAfter(.kill);
    }
}

test "nothing remains of a script that SHUTDOWN NOSAVE has ended" {
    var server: Process = undefined;
    try server.init();
    defer server.deinit();
    for ([_][]const u8{ "CONFIG SET lua-time-limit 10", "SET k before" }) |line| {
        try server.run(line);
    }
    const before = try stored_data.read(server.client);
    defer testing.allocator.free(before);

    const other = try server.connect();
    defer other.close(testing.io);
    var writer = other.writer(testing.io, &.{});
    try writer.interface.writeAll("EVAL \"redis.call('SET', 'k', 'half') while true do end\" 0\r\n");
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    while (try stored_data.send(server.client, arena_state.allocator(), "PING") != .error_string) {
        try testing.io.sleep(.fromMilliseconds(5), .awake);
    }
    try server.stop(.shutdown_nosave);
    try server.start();
    try server.expectState(before);
}

test "a replica that has become a primary keeps its data after a crash" {
    var primary: Process = undefined;
    try primary.init();
    defer primary.deinit();
    try primary.run("SET from primary");
    try primary.run("SELECT 3");
    try primary.run("RPUSH l a b");

    var replica: Process = undefined;
    try replica.init();
    defer replica.deinit();
    try replica.run("SET own lost");
    try replica.stop(.kill);
    replica.primary_port = primary.port;
    const data = try stored_data.read(primary.client);
    defer testing.allocator.free(data);
    for (0..2) |_| {
        try replica.start();
        try replica.waitForData();
        try replica.expectState(data);
        try replica.stop(.kill);
    }
    try replica.start();
    try replica.waitForData();

    // Without its primary it still has the data, but takes no writes that would be replaced later
    try primary.stop(.kill);
    try replica.expectSameAfter(.kill);
    try replica.run("!SET more 1");
    try replica.run("REPLICAOF NO ONE");
    try replica.run("SET more 1");
    replica.primary_port = null;
    try replica.expectSameAfter(.kill);
}

test "a key that MIGRATE has moved to another server does not come back" {
    var source: Process = undefined;
    try source.init();
    defer source.deinit();
    var target: Process = undefined;
    try target.init();
    defer target.deinit();
    // It serves one connection at a time
    target.client.close(testing.io);

    try source.run("MSET moved 1 copied 2 kept 3");
    var line_buf: [64]u8 = undefined;
    const format = "MIGRATE 127.0.0.1 {d} {s} 0 5000";
    try source.run(try std.fmt.bufPrint(&line_buf, format, .{ target.port, "moved" }));
    try source.run(try std.fmt.bufPrint(&line_buf, format ++ " COPY", .{ target.port, "copied" }));
    target.client = try target.connect();

    try source.stop(.kill);
    try source.start();
    try source.expectState("0 copied -1 string 2\n0 kept -1 string 3\n");
    try target.stop(.kill);
    try target.start();
    try target.expectState("0 copied -1 string 2\n0 moved -1 string 1\n");
}

test "a server that was killed while it wrote loses that command and nothing else" {
    var server: Process = undefined;
    try server.init();
    defer server.deinit();
    try server.run("INCR n");
    // A transaction is one frame, of which any part may be there
    for ([_]usize{ 1, 16, 17, 40, 100 }) |kept_len| {
        const before = try stored_data.read(server.client);
        defer testing.allocator.free(before);
        const len_before = (try server.dir.dir.statFile(testing.io, log_path, .{})).size;
        for ([_][]const u8{ "MULTI", "INCR n", "RPUSH l a b c d e f", "EXEC" }) |line| {
            try server.run(line);
        }
        try server.stop(.kill);
        const data = try server.read(log_path);
        defer testing.allocator.free(data);
        try testing.expect(data.len > len_before + kept_len);
        try server.write(log_path, &.{data[0 .. len_before + kept_len]});
        try server.start();
        try server.expectState(before);
        // What follows does not end up behind the part that was cut
        try server.run("INCR n");
        try server.expectSameAfter(.kill);
    }
}

test "damaged files stop the server and stay as they are" {
    var server: Process = undefined;
    try server.init();
    defer server.deinit();
    // The log notes first how far it is on the disk, in 25 bytes
    const start = (try server.dir.dir.statFile(testing.io, log_path, .{})).size + 25;
    try server.run("SET before v");
    // What has come to the disk must be there. Anything later may only be half written
    try server.run("WAITAOF 1 0 0");
    try server.run("SET after v");
    try server.stop(.kill);

    const data = try server.read(log_path);
    defer testing.allocator.free(data);
    data[std.mem.find(u8, data, "before").?] = 'x';
    try server.write(log_path, &.{data});
    var message_buf: [100]u8 = undefined;
    try server.expectNoStart(try std.fmt.bufPrint(&message_buf, "{s} is damaged after byte {d},", .{
        log_path, start,
    }));
    try server.expectFile(log_path, data);
    // The way out that the message tells of
    try server.write(log_path, &.{data[0..@intCast(start)]});
    try server.start();
    try server.expectState("");
    try server.run("SET k v");
    try server.expectSameAfter(.kill);
    try server.stop(.kill);

    // Nor does it start without data that it cannot read
    const snapshot_path = log_dir_path ++ "/snapshot-0000000000000001.rdb";
    const snapshot = try server.read(snapshot_path);
    defer testing.allocator.free(snapshot);
    try server.write(snapshot_path, &.{snapshot[0 .. snapshot.len - 1]});
    try server.expectNoStart("appendonlydir has a damaged snapshot");
    try server.dir.dir.deleteFile(testing.io, snapshot_path);
    try server.expectNoStart("appendonlydir has a snapshot that cannot be read");
    try server.dir.dir.deleteTree(testing.io, log_dir_path);
    try server.write(rdb_path, &.{"ZOLTRAAK"});
    try server.expectNoStart("could not load dump.rdb");
}

test "a server that ended before its new directory was done begins again" {
    var server: Process = undefined;
    try server.init();
    defer server.deinit();
    try server.run("SET k v");
    try server.stop(.shutdown_save);
    const snapshot_path = log_dir_path ++ "/snapshot-0000000000000001.rdb";
    const log = try server.read(log_path);
    defer testing.allocator.free(log);
    // A frame has 17 bytes before what is in it, and the file 24 before the first one
    const start_len = 24 + 17 + std.mem.readInt(u32, log[24..28], .little);
    for (0..start_len + 1) |len| {
        for ([_]?[]const u8{ null, "", "ZOLTRAAK" }) |snapshot| {
            // Each start of a server takes a while, so not every length has every snapshot
            if (snapshot != null and len % 7 != 0 and len != start_len) continue;
            if (snapshot == null and len % 3 != 0) continue;
            try server.write(log_path, &.{log[0..len]});
            server.dir.dir.deleteFile(testing.io, snapshot_path) catch |err| switch (err) {
                error.FileNotFound => {},
                else => return err,
            };
            if (snapshot) |bytes| try server.write(snapshot_path, &.{bytes});
            errdefer std.debug.print("{d} bytes of log, snapshot {?s}\n", .{ len, snapshot });
            try server.start();
            try server.expectState("0 k -1 string v\n");
            try server.stop(.kill);
        }
    }
    try server.start();
    try server.expectState("0 k -1 string v\n");
}

test "a log that has grown long starts again with a snapshot" {
    var server: Process = undefined;
    try server.init();
    defer server.deinit();
    const line = "SET k " ++ @as([1000]u8, @splat('v'));
    for (0..50) |_| try server.run(line);
    try server.run("RPUSH l a b");
    try server.run("CONFIG SET auto-aof-rewrite-min-size 20kb");
    try server.waitForLog("the log starts again with a snapshot");
    // What came before is gone
    try testing.expectError(error.FileNotFound, server.read(log_path));
    try server.run("RPUSH l c");
    try server.expectSameAfter(.kill);
}

test "users come from their file, and none is let in when it is wrong" {
    var server: Process = undefined;
    try server.init();
    defer server.deinit();
    try server.run("!ACL SAVE");
    try server.run("!ACL LOAD");
    try server.run("ACL SETUSER lost on nopass ~* +@all");
    try server.stop(.kill);

    server.users_path = "users.acl";
    try server.expectNoStart("users.acl");
    try server.write("users.acl", &.{ "user default on nopass ~* &* +@all\n", users_line });
    try server.start();
    try server.expectUsers(&.{ "alice", "default" });
    try server.run("!AUTH alice wrong");
    try server.run("AUTH alice foo");
    try server.run("SET s:1 1");
    try server.run("!SET t:1 1");
    try server.run("AUTH default x");
    // ACL SAVE is what keeps a change
    try server.run("ACL SETUSER bob on >pw ~b* %R~c* &news.* -@all +@read -get (+set ~x)");
    try server.run("ACL SAVE");
    try server.run("ACL DELUSER alice");
    try server.run("ACL LOAD");
    try server.expectUsers(&.{ "alice", "bob", "default" });
    try server.run("ACL SETUSER lost on nopass ~* +@all");
    const saved = try server.read("users.acl");
    defer testing.allocator.free(saved);
    try server.stop(.kill);
    try server.start();
    try server.expectUsers(&.{ "alice", "bob", "default" });
    try server.run("ACL SAVE");
    try server.expectFile("users.acl", saved);

    // A line that is wrong changes nothing, and the server does not start with it
    try server.write("users.acl", &.{ users_line, "user bob on +nope\n" });
    try server.run("!ACL LOAD");
    try server.expectUsers(&.{ "alice", "bob", "default" });
    try server.run("!CONFIG SET aclfile other.acl");
    try server.stop(.kill);
    try server.expectNoStart("users.acl:2");
}

test "settings come from their file, which CONFIG REWRITE brings up to date" {
    var server: Process = undefined;
    try server.init();
    defer server.deinit();
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const dir_path = try server.dir.dir.realPathFileAlloc(testing.io, ".", arena);
    try server.run("!CONFIG REWRITE");
    try server.run("CONFIG SET requirepass lost");
    try server.stop(.kill);

    server.settings_path = "my.toml";
    try server.expectNoStart("could not read my.toml");
    // The port in the command line counts more
    const lines = "# Mine\nmaxmemory = '1gb' # enough\nport = 1\nrequirepass = \"one\"\n";
    try server.write("my.toml", &.{lines});
    const only_mine: Io.File.Permissions = .fromMode(0o600);
    try server.dir.dir.setFilePermissions(testing.io, "my.toml", only_mine, .{});
    try server.start();
    try server.run("!PING");
    try server.run("AUTH one");
    try server.run("CONFIG SET requirepass two timeout 9");
    try server.run("CONFIG REWRITE");
    const expected = try std.fmt.allocPrint(arena, "# Mine\nmaxmemory = '1gb' # enough\n" ++
        "port = {d}\nrequirepass = \"two\"\n\n# Generated by CONFIG REWRITE\n" ++
        "timeout = 9\ndir = \"{s}\"\n", .{ server.port, dir_path });
    try server.expectFile("my.toml", expected);
    const stat = try server.dir.dir.statFile(testing.io, "my.toml", .{});
    try testing.expectEqual(0o600, stat.permissions.toMode() & 0o777);
    try server.stop(.kill);
    try server.start();
    try server.run("!AUTH one");
    try server.run("AUTH two");

    // A file that somebody has damaged stays as it is, and no server starts with it
    try server.write("my.toml", &.{ "timeout = 1\nmaxmemry = 1\n", lines });
    try server.run("!CONFIG REWRITE");
    try server.expectFile("my.toml", "timeout = 1\nmaxmemry = 1\n" ++ lines);
    try server.stop(.kill);
    try server.expectNoStart("my.toml:2:1: there is no setting 'maxmemry'");
}

/// The password is foo.
const users_line = "user alice on #2c26b46b68ffc68ff99b453c1d30413413422d706483bfa0f98a5e886266e7ae" ++
    " ~s:* +get +set +auth\n";

test "a second server in the same directory does not start" {
    var server: Process = undefined;
    try server.init();
    defer server.deinit();
    try server.expectNoStart("is in use by another server");
    try server.run("BGREWRITEAOF");
    try server.expectNoStart("is in use by another server");
    try server.run("SET k v");
    try server.expectSameAfter(.kill);
}

test "a port belongs to one server, and may be any that there is" {
    var server: Process = undefined;
    try server.init();
    defer server.deinit();
    var other: Process = undefined;
    try other.init();
    defer other.deinit();
    try other.stop(.kill);

    var port_buf: [8]u8 = undefined;
    const port_taken = try std.fmt.bufPrint(&port_buf, "{d}", .{server.port});
    try other.expectNoStartAt(port_taken, "another server listens there");
    for ([_][]const u8{ "65536", "99999", "-1" }) |port| {
        try other.expectNoStartAt(port, "--port: argument must be between 0 and 65535");
    }
    try other.expectNoStartAt("x", "--port: argument couldn't be parsed into an integer");
    // Over this, a port plus 10000 is none. A cluster would have used it to talk to other nodes
    other.port_min = 55_536;
    try other.start();
    try other.run("SET k v");
}

test "files of an older version are converted" {
    const old_aof = "*4\r\n$5\r\nRPUSH\r\n$1\r\nl\r\n$1\r\na\r\n$1\r\nb\r\n" ++
        "*2\r\n$4\r\nINCR\r\n$1\r\nn\r\n" ++
        "*4\r\n$3\r\nSET\r\n$1\r\nn\r\n$1\r\n9\r\n$2\r\nNX\r\n" ++
        "*3\r\n$3\r\nSET\r\n$4\r\ngone\r\n$1\r\nv\r\n" ++
        "*2\r\n$3\r\nDEL\r\n$4\r\ngone\r\n" ++
        "*2\r\n$4\r\nDUMP\r\n$4\r\nonly\r\n";
    const Case = struct { aof_first: bool, snapshot: []const []const u8, state: []const u8 };
    const cases = [_]Case{
        .{ .aof_first = true, .snapshot = &.{}, .state =
        \\0 l -1 list (a b)
        \\0 n -1 string 1
        \\
        },
        // SAVE came last, so the snapshot has the present value of every key that it has
        .{
            .aof_first = true,
            .snapshot = &.{ "RPUSH l a b c", "SET only v", "SELECT 4", "SET other v" },
            .state =
            \\0 l -1 list (a b c)
            \\0 n -1 string 1
            \\0 only -1 string v
            \\4 other -1 string v
            \\
            ,
        },
        // Commands came after SAVE. They start with an empty list, so `l` must not be there twice.
        // DUMP was logged, though it changes nothing.
        .{
            .aof_first = false,
            .snapshot = &.{ "RPUSH l a", "SET gone v", "SET only v", "SELECT 4", "SET l v" },
            .state =
            \\0 l -1 list (a b)
            \\0 n -1 string 1
            \\0 only -1 string v
            \\4 l -1 string v
            \\
            ,
        },
    };
    for (cases) |case| {
        var server: Process = undefined;
        try server.init();
        defer server.deinit();
        for (case.snapshot) |line| try server.run(line);
        try server.stop(if (case.snapshot.len > 0) .shutdown_save else .kill);
        try server.dir.dir.deleteTree(testing.io, log_dir_path);

        if (case.aof_first) try server.write(aof_path, &.{old_aof});
        try testing.io.sleep(.fromMilliseconds(20), .awake);
        if (case.snapshot.len > 0) {
            const snapshot = try server.read(rdb_path);
            defer testing.allocator.free(snapshot);
            try server.write(rdb_path, &.{snapshot});
            try testing.io.sleep(.fromMilliseconds(20), .awake);
        }
        if (!case.aof_first) try server.write(aof_path, &.{old_aof});

        try server.start();
        try server.expectState(case.state);
        try server.expectFile(aof_path ++ ".v1", old_aof);
        try testing.expectError(error.FileNotFound, server.read(aof_path));
        try server.run("RPUSH l d");
        try server.expectSameAfter(.kill);
    }
}

/// What the files in `tests/files` have, but for a string of 200 letters.
const state_of_redis =
    \\0 hash -1 hash (1 (-1)) (2 (-1)) (a b)
    \\0 list -1 list (a b 3)
    \\0 long -1 string {s}
    \\0 number 33177117420000 string 1234
    \\0 numbers -1 set (1 2 3)
    \\0 set -1 set (a b)
    \\0 sorted -1 zset (b -inf a 1.5)
    \\0 stream -1 stream ((name group consumers 1 pending 1 last-delivered-id 1-1 entries-read 1 lag 1)) (1-1 reader 1) ((1-1 (a b)) (2-1 (c d)))
    \\0 text -1 string hello
    \\9 text -1 string other
    \\[library_name lib engine LUA functions [[name f description nil flags []]] library_code #!lua name=lib
    \\redis.register_function('f', function() return 7 end)]
    \\
;

test "a server goes on with the data of a Redis" {
    const long: [200]u8 = @splat('x');
    const state = try std.fmt.allocPrint(testing.allocator, state_of_redis, .{&long});
    defer testing.allocator.free(state);
    for ([_][]const u8{
        @embedFile("files/redis-7.0.15.rdb"), @embedFile("files/valkey-7.2.14.rdb"),
    }) |file| {
        var server: Process = undefined;
        try server.init();
        defer server.deinit();
        try server.stop(.kill);
        try server.dir.dir.deleteTree(testing.io, log_dir_path);
        try server.write(rdb_path, &.{file});
        // The one that a Redis had here before stays as well
        try server.write(rdb_path ++ ".redis", &.{"older"});
        try server.start();
        try server.expectState(state);
        try server.run("SAVE");
        try server.expectSameAfter(.kill);
        try server.expectFile(rdb_path ++ ".redis2", file);
        try server.expectFile(rdb_path ++ ".redis", "older");

        // Its own file is not one of a Redis
        try server.stop(.kill);
        try server.dir.dir.deleteTree(testing.io, log_dir_path);
        try server.start();
        try server.expectState(state);
        try server.expectNoFile(rdb_path ++ ".redis3");
    }
}

test "a file has values of every type" {
    var server: Process = undefined;
    try server.init();
    defer server.deinit();
    for ([_][]const u8{
        "SET string v",
        "RPUSH list a b c",
        "SADD set a b c",
        "SADD numbers 1 2 3",
        "ZADD sorted 1.5 a -inf b",
        "HSET hash a 1 b 2",
        "HPEXPIREAT hash 33177117420000 FIELDS 1 a",
        "PFADD log a b c",
        "XADD stream 1-1 a b",
        "XADD produced IDMP producer message * a b",
        "SELECT 9",
        "JSON.SET json $ {\"a\":[1,2.5,null]}",
        "PEXPIREAT json 33177117420000",
        "TS.ADD series 1 2.5",
        "BF.ADD bloom a",
        "CF.ADD cuckoo a",
        "CMS.INITBYDIM counts 20 3",
        "TOPK.RESERVE top 3",
        "TDIGEST.CREATE digest",
        "VADD vectors VALUES 3 1 2 3 a",
        "SELECT 15",
        "SET short v PX 30",
        "FUNCTION LOAD #!lua^name=a|redis.register_function('f',function()end)",
        "SAVE",
    }) |line| try server.run(line);
    try testing.io.sleep(.fromMilliseconds(40), .awake);
    const state = try stored_data.read(server.client);
    defer testing.allocator.free(state);
    try server.stop(.kill);
    try server.dir.dir.deleteTree(testing.io, log_dir_path);
    try server.start();
    try server.expectState(state);
}

test "the log of a Redis is not taken for one of Zoltraak" {
    var server: Process = undefined;
    try server.init();
    defer server.deinit();
    try server.stop(.kill);
    const dir = server.dir.dir;
    try dir.deleteTree(testing.io, log_dir_path);
    try dir.createDirPath(testing.io, log_dir_path);
    const manifest_path = log_dir_path ++ "/appendonly.aof.manifest";
    try server.write(manifest_path, &.{"file appendonly.aof.1.incr.aof seq 1 type i\n"});
    try server.write(rdb_path, &.{@embedFile("files/redis-7.0.15.rdb")});
    try server.expectNoStart("appendonlydir is the log of a Redis, which cannot be read");
    try server.expectNoFile(log_dir_path ++ "/lock");

    // That of a Redis before 7.0, with and without a snapshot in front
    try dir.deleteTree(testing.io, log_dir_path);
    const command = "*2\r\n$6\r\nSELECT\r\n$1\r\n0\r\n*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n";
    for ([_][]const u8{ @embedFile("files/redis-7.0.15.rdb"), command }) |log| {
        try server.write(aof_path, &.{log});
        try server.expectNoStart("appendonly.aof is the log of a Redis, which cannot be read");
        try server.expectFile(aof_path, log);
    }
    try dir.deleteFile(testing.io, aof_path);
    try server.start();
    try server.run("SELECT 9");
    try server.run("RENAME text k");

    // Version 0.3.0 has begun its own log there
    try server.write(manifest_path, &.{""});
    try server.expectSameAfter(.kill);
}

test "a file from before the log is converted, once" {
    var server: Process = undefined;
    try server.init();
    defer server.deinit();
    try server.stop(.kill);
    try server.dir.dir.deleteTree(testing.io, log_dir_path);

    // SELECT 3, RPUSH l a, SET n 5, SAVE in 0.3.0. The file for the log had a snapshot like that
    const digits = "5a4f4c545241414b03fe030000010000006e01000000350100010000006c010000000100000061ff" ++
        "69b40407";
    var snapshot: [digits.len / 2]u8 = undefined;
    _ = try std.fmt.hexToBytes(&snapshot, digits);
    try server.write(rdb_path, &.{&snapshot});
    try server.start();
    try server.expectState("3 l -1 list (a)\n3 n -1 string 5\n");
    try server.stop(.kill);
    try server.dir.dir.deleteTree(testing.io, log_dir_path);
    try server.dir.dir.deleteFile(testing.io, rdb_path);

    var head_buf: [100]u8 = undefined;
    const head = try std.fmt.bufPrint(&head_buf, "#ZOLTRAAK-AOF:2\r\n#TS:1\r\n#BASE:{d}\r\n", .{
        snapshot.len,
    });
    const commands = "\r\n#TS:2\r\n*2\r\n$6\r\nSELECT\r\n$1\r\n3\r\n" ++
        "*1\r\n$5\r\nMULTI\r\n*2\r\n$4\r\nINCR\r\n$1\r\nn\r\n*1\r\n$4\r\nEXEC\r\n";
    const cut = "*1\r\n$5\r\nMULTI\r\n*2\r\n$4\r\nINCR\r\n$1\r\nn\r\n";
    try server.write(aof_path, &.{ head, &snapshot, commands, cut });
    const old = try server.read(aof_path);
    defer testing.allocator.free(old);
    try server.start();
    try server.expectState("3 l -1 list (a)\n3 n -1 string 6\n");
    try testing.expectError(error.FileNotFound, server.read(aof_path));
    try server.expectFile(aof_path ++ ".v1", old);
    try server.run("SET k v");
    const after = try stored_data.read(server.client);
    defer testing.allocator.free(after);
    try server.stop(.kill);

    // As if the server had stopped before it could delete the file
    try server.write(aof_path, &.{old});
    try server.start();
    try server.expectState(after);
    try testing.expectError(error.FileNotFound, server.read(aof_path));
    // An older version has run here since then
    try server.stop(.kill);
    try server.write(aof_path, &.{ old, "#TS:3\r\n" });
    try server.expectNoStart("appendonly.aof and appendonlydir both have data");
}

test "the data of a server that stood alone is the first of a group" {
    var server: Process = undefined;
    try server.init();
    defer server.deinit();
    for ([_][]const u8{ "SELECT 0", "SELECT 3" }) |select| {
        try server.run(select);
        var lines: write_script.DataLines = .{};
        while (lines.next()) |line| try server.run(line);
    }
    const alone = try stored_data.read(server.client);
    defer testing.allocator.free(alone);
    try server.run("SET soon v PX 50");
    try server.stop(.kill);
    try testing.io.sleep(.fromMilliseconds(50), .awake);
    server.raft = .{ .number = 1, .port = try freePort(0) };
    try server.start();
    try server.expectState(alone);

    // From now on only the log of the group counts
    try server.run("SELECT 3");
    try server.run("SET more v");
    try server.expectSameAfter(.kill);
    try server.expectNoFile(log_dir_path);
    try server.expectFile(log_dir_path ++ ".before-group/lock", "");

    // Another one gets what was there before the group, too
    var other: Process = undefined;
    try other.init();
    defer other.deinit();
    try other.stop(.kill);
    try other.dir.dir.deleteTree(testing.io, log_dir_path);
    var buffers: [2][64]u8 = undefined;
    const raft = &server.raft.?;
    other.raft = .{ .number = 2, .port = try freePort(0), .others = try std.fmt.bufPrint(
        &buffers[0],
        "1=127.0.0.1:{d}@{d},",
        .{ server.port, raft.port },
    ) };
    try other.start();
    try server.run(try std.fmt.bufPrint(&buffers[1], "RAFT ADD 2 127.0.0.1:{d}@{d}", .{
        other.port, other.raft.?.port,
    }));
    try other.waitForLog("loaded a snapshot of the group");
    try other.run("READONLY");
    const data = try stored_data.read(server.client);
    defer testing.allocator.free(data);
    try other.expectStateSoon(data);
}

test "a group begins with the data of one server only when that is all of it" {
    var server: Process = undefined;
    try server.init();
    defer server.deinit();
    try server.run("SET k v");
    try server.stop(.kill);
    server.raft = .{ .number = 1, .port = try freePort(0), .others = "2=127.0.0.1:1@2,", .sign = "" };
    try server.expectNoStart("appendonlydir has data that the others of the group do not have");

    // It can end at any moment before the log of the group has the data, and begin again
    server.raft.?.others = "";
    try server.dir.dir.createDirPath(testing.io, "raftdir");
    try server.start();
    try server.expectState("0 k -1 string v\n");
    try server.stop(.kill);
    for ([_][]const u8{ "raftdir/log", "raftdir/snapshots" }) |path| {
        try server.dir.dir.deleteTree(testing.io, path);
    }
    const dir = server.dir.dir;
    try dir.rename(log_dir_path ++ ".before-group", dir, log_dir_path, testing.io);
    try server.start();
    try server.expectState("0 k -1 string v\n");
    try server.run("SELECT 0");
    try server.run("SET k new");
    try server.stop(.kill);

    // Or before the old log has its new name, for which there can already be another one
    try dir.createDirPath(testing.io, log_dir_path);
    try server.start();
    try server.expectState("0 k -1 string new\n");
    try server.expectNoFile(log_dir_path);
    try dir.access(testing.io, log_dir_path ++ ".before-group/lock", .{});
    try dir.access(testing.io, log_dir_path ++ ".before-group2", .{});

    // Alone again, it does not go back to what it had before the group
    try server.run("SAVE");
    try server.stop(.kill);
    try dir.deleteTree(testing.io, "raftdir");
    server.raft = null;
    try server.start();
    try server.expectState("0 k -1 string new\n");
}

/// The server program, and one connection to it.
const Process = struct {
    exe_path: [:0]const u8,
    dir: testing.TmpDir,
    child: std.process.Child,
    /// The server starts as a replica of the one at this port, if it is not null.
    primary_port: ?u16 = null,
    /// Its port is not under this.
    port_min: u16 = 0,
    /// The server starts with this file of users, if it is not null.
    users_path: ?[]const u8 = null,
    /// The server starts with this file of settings, if it is not null.
    settings_path: ?[]const u8 = null,
    /// The server is one of a group, if this is not null.
    raft: ?Raft = null,
    port: u16,
    client: Io.net.Stream,

    const Raft = struct {
        number: u8,
        /// For the others.
        port: u16,
        /// With a comma after each.
        others: []const u8 = "",
        /// It comes into a group that is there.
        sign: []const u8 = "+",
    };

    fn init(self: *Process) !void {
        self.primary_port = null;
        self.port_min = 0;
        self.users_path = null;
        self.settings_path = null;
        self.raft = null;
        const cwd = Io.Dir.cwd();
        const path = @import("build_options").zoltraak_path;
        self.exe_path = try cwd.realPathFileAlloc(testing.io, path, testing.allocator);
        errdefer testing.allocator.free(self.exe_path);
        self.dir = testing.tmpDir(.{});
        errdefer self.dir.cleanup();
        try self.start();
    }

    fn deinit(self: *Process) void {
        if (self.child.id != null) self.client.close(testing.io);
        self.child.kill(testing.io);
        self.dir.cleanup();
        testing.allocator.free(self.exe_path);
    }

    fn start(self: *Process) !void {
        for (0..start_count_max) |_| {
            try self.spawn();
            errdefer self.child.kill(testing.io);
            errdefer self.printLog();
            if (try self.isListening()) {
                const is_alone = if (self.raft) |*raft| raft.others.len == 0 else false;
                if (is_alone) try self.waitForLog("this server leads the group now");
                self.client = try self.connect();
                return;
            }
            _ = try self.child.wait(testing.io);
        }
        return error.NoFreePort;
    }

    /// Wait until the server listens. Returns false if another program took its port after
    /// `freePort` had found it, which ends the server.
    fn isListening(self: *Process) !bool {
        for (0..poll_count_max) |_| {
            const log = try self.read("log");
            defer testing.allocator.free(log);
            if (std.mem.find(u8, log, "Ready to accept connections") != null) return true;
            if (std.mem.find(u8, log, "another server listens there") != null) return false;
            try testing.io.sleep(.fromMilliseconds(10), .awake);
        }
        return error.ServerNotListening;
    }

    /// Wait until the data of the primary has replaced that of this server.
    fn waitForData(self: *Process) !void {
        return self.waitForLog("bytes of data from the primary");
    }

    /// Wait until the server has written `message` to its log since it started.
    fn waitForLog(self: *Process, message: []const u8) !void {
        for (0..poll_count_max) |_| {
            const log = try self.read("log");
            defer testing.allocator.free(log);
            if (std.mem.find(u8, log, message) != null) return;
            try testing.io.sleep(.fromMilliseconds(10), .awake);
        }
        return error.NotInLog;
    }

    fn spawn(self: *Process) !void {
        self.port = try freePort(self.port_min);
        const log = try self.dir.dir.createFile(testing.io, "log", .{});
        defer log.close(testing.io);
        var port_buf: [8]u8 = undefined;
        const port_text = try std.fmt.bufPrint(&port_buf, "{d}", .{self.port});
        var primary_buf: [32]u8 = undefined;
        const primary = try std.fmt.bufPrint(&primary_buf, "127.0.0.1:{d}", .{
            self.primary_port orelse 0,
        });
        var argv_buf: [12][]const u8 = undefined;
        var argv = std.ArrayList([]const u8).initBuffer(&argv_buf);
        argv.appendAssumeCapacity(self.exe_path);
        if (self.settings_path) |path| argv.appendAssumeCapacity(path);
        argv.appendSliceAssumeCapacity(&.{ "--port", port_text });
        if (self.primary_port != null) argv.appendSliceAssumeCapacity(&.{ "--replicaof", primary });
        if (self.users_path) |path| argv.appendSliceAssumeCapacity(&.{ "--aclfile", path });
        var raft_buf: [256]u8 = undefined;
        argv.appendSliceAssumeCapacity(&try self.raftWords(port_text, &raft_buf));
        self.child = try std.process.spawn(testing.io, .{
            .argv = argv.items,
            .cwd = .{ .dir = self.dir.dir },
            .stdin = .ignore,
            .stdout = .{ .file = log },
            .stderr = .{ .file = log },
        });
    }

    /// The settings for a server of a group. Those of one that stands alone say the same as none.
    fn raftWords(self: *const Process, port: []const u8, buffer: *[256]u8) ![4][]const u8 {
        const raft = self.raft orelse return .{ "--raft-id", "0", "--raft-nodes", "" };
        const number = try std.fmt.bufPrint(buffer[0..8], "{d}", .{raft.number});
        const nodes = try std.fmt.bufPrint(buffer[8..], "{s}{s}{d}=127.0.0.1:{s}@{d}", .{
            raft.others, if (raft.others.len > 0) raft.sign else "", raft.number, port, raft.port,
        });
        return .{ "--raft-id", number, "--raft-nodes", nodes };
    }

    fn connect(self: *Process) !Io.net.Stream {
        const address: Io.net.IpAddress = .{ .ip4 = .loopback(self.port) };
        return address.connect(testing.io, .{ .mode = .stream });
    }

    fn printLog(self: *Process) void {
        const log = self.read("log") catch return;
        defer testing.allocator.free(log);
        std.debug.print("{s}", .{log});
    }

    fn stop(self: *Process, how: Stop) !void {
        switch (how) {
            .kill => try std.posix.kill(self.child.id.?, .KILL),
            .term => try std.posix.kill(self.child.id.?, .TERM),
            .shutdown_nosave => try self.run("SHUTDOWN NOSAVE"),
            .shutdown_save => try self.run("SHUTDOWN SAVE"),
        }
        _ = try self.child.wait(testing.io);
        self.client.close(testing.io);
    }

    /// Start another server in the directory, which has to end by itself with `message`.
    fn expectNoStart(self: *Process, message: []const u8) !void {
        var port_buf: [8]u8 = undefined;
        const port = try std.fmt.bufPrint(&port_buf, "{d}", .{try freePort(0)});
        return self.expectNoStartAt(port, message);
    }

    fn expectNoStartAt(self: *Process, port: []const u8, message: []const u8) !void {
        var raft_buf: [256]u8 = undefined;
        const users = [_][]const u8{ "--port", port, "--aclfile", self.users_path orelse "" } ++
            try self.raftWords(port, &raft_buf);
        const all_words = .{ self.exe_path, self.settings_path orelse "" } ++ users;
        const words = .{self.exe_path} ++ users;
        const result = try std.process.run(testing.allocator, testing.io, .{
            .argv = if (self.settings_path != null) &all_words else &words,
            .cwd = .{ .dir = self.dir.dir },
            .timeout = .{ .duration = .{ .raw = .fromSeconds(20), .clock = .awake } },
        });
        defer testing.allocator.free(result.stdout);
        defer testing.allocator.free(result.stderr);
        errdefer std.debug.print("{s}", .{result.stderr});
        try testing.expectEqual(std.process.Child.Term{ .exited = 1 }, result.term);
        try testing.expect(std.mem.find(u8, result.stderr, message) != null);
    }

    fn read(self: *Process, path: []const u8) ![]u8 {
        return self.dir.dir.readFileAlloc(testing.io, path, testing.allocator, .unlimited);
    }

    fn write(self: *Process, path: []const u8, parts: []const []const u8) !void {
        const data = try std.mem.concat(testing.allocator, u8, parts);
        defer testing.allocator.free(data);
        try self.dir.dir.writeFile(testing.io, .{ .sub_path = path, .data = data });
    }

    /// Run one line of a script. It has to fail if it starts with `!`.
    fn run(self: *Process, line: []const u8) !void {
        var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
        defer arena_state.deinit();
        const command = std.mem.trimStart(u8, line, "!");
        const reply = try stored_data.send(self.client, arena_state.allocator(), command);
        errdefer std.debug.print("unexpected reply to `{s}`\n", .{line});
        try testing.expectEqual(command.len != line.len, reply == .error_string);
    }

    fn expectUsers(self: *Process, names: []const []const u8) !void {
        var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
        defer arena_state.deinit();
        const reply = try stored_data.send(self.client, arena_state.allocator(), "ACL USERS");
        try testing.expectEqual(names.len, reply.array.len);
        for (names, reply.array) |name, user| {
            try testing.expectEqualStrings(name, user.bulk_string);
        }
    }

    fn expectFile(self: *Process, path: []const u8, expected: []const u8) !void {
        const actual = try self.read(path);
        defer testing.allocator.free(actual);
        try testing.expectEqualStrings(expected, actual);
    }

    fn expectNoFile(self: *Process, path: []const u8) !void {
        try testing.expectError(error.FileNotFound, self.dir.dir.access(testing.io, path, .{}));
    }

    /// Wait until the server has that data and no other.
    fn expectStateSoon(self: *Process, expected: []const u8) !void {
        for (0..poll_count_max) |_| {
            const actual = try stored_data.read(self.client);
            defer testing.allocator.free(actual);
            if (std.mem.eql(u8, actual, expected)) return;
            try testing.io.sleep(.fromMilliseconds(10), .awake);
        }
        return self.expectState(expected);
    }

    fn expectSameAfter(self: *Process, how: Stop) !void {
        const before = try stored_data.read(self.client);
        defer testing.allocator.free(before);
        try self.stop(how);
        try self.start();
        try self.expectState(before);
    }

    fn expectState(self: *Process, expected: []const u8) !void {
        const actual = try stored_data.read(self.client);
        defer testing.allocator.free(actual);
        errdefer self.printLog();
        try testing.expectEqualStrings(expected, actual);
    }
};

/// A port that nobody has now. Somebody else may have it a moment later.
fn freePort(port_min: u16) !u16 {
    for (0..poll_count_max) |_| {
        // Not every system chooses from all ports, but each of them can be asked for
        const wanted = if (port_min == 0) 0 else random: {
            const source: std.Random.IoSource = .{ .io = testing.io };
            break :random source.interface().intRangeAtMost(u16, port_min, std.math.maxInt(u16));
        };
        const address: Io.net.IpAddress = .{ .ip4 = .loopback(wanted) };
        var listener = address.listen(testing.io, .{}) catch |err| switch (err) {
            error.AddressInUse => continue,
            else => return err,
        };
        defer listener.deinit(testing.io);
        return listener.socket.address.getPort();
    }
    return error.NoFreePort;
}
