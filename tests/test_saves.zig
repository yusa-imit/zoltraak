//! SAVE and BGSAVE while other clients change the data.

const std = @import("std");
const testing = std.testing;
const answers = @import("answers.zig");
const running_server = @import("running_server.zig");
const stored_data = @import("stored_data.zig");
const streams = @import("stream_helpers.zig");
const zoltraak = @import("zoltraak");
const Databases = @import("databases.zig").Databases;

const Io = std.Io;
const Running = running_server.Running;

/// A server that has a directory of its own, which is that of the whole test meanwhile.
const Saver = struct {
    dir: testing.TmpDir,
    old_dir: Io.Dir,
    running: Running,
    client: Io.net.Stream,

    /// `self` must stay where it is.
    fn init(self: *Saver) !void {
        self.dir = testing.tmpDir(.{});
        errdefer self.dir.cleanup();
        self.old_dir = try Io.Dir.cwd().openDir(testing.io, ".", .{});
        errdefer self.old_dir.close(testing.io);
        try std.process.setCurrentDir(testing.io, self.dir.dir);
        try self.running.start();
        errdefer self.running.deinit();
        try self.running.allowDebug();
        self.client = try self.running.connect();
    }

    fn deinit(self: *Saver) void {
        self.client.close(testing.io);
        self.running.deinit();
        std.process.setCurrentDir(testing.io, self.old_dir) catch @panic("no way back");
        self.old_dir.close(testing.io);
        self.dir.cleanup();
    }

    fn expect(self: *Saver, line: []const u8, answer: []const u8) !void {
        return answers.expect(self.client, &.{.{ line, answer }});
    }

    fn number(self: *Saver, line: []const u8) !i64 {
        var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
        defer arena_state.deinit();
        const reply = try stored_data.send(self.client, arena_state.allocator(), line);
        return if (reply == .integer) reply.integer else try std.fmt.parseInt(i64, reply.bulk_string, 10);
    }

    /// Wait until nothing is being written.
    fn awaitFile(self: *Saver) !void {
        const server = self.running.server;
        for (0..20_000) |_| {
            {
                server.turn.takeUncancelable();
                defer server.turn.pass();
                if (server.state.saving.under_way == null) return;
            }
            try testing.io.sleep(.fromMilliseconds(1), .awake);
        }
        return error.StillSaving;
    }

    /// What the file has for `a` and `b`, which has to be the same.
    fn readFile(self: *Saver) !i64 {
        const gpa = testing.allocator;
        const file = try self.dir.dir.readFileAlloc(testing.io, "dump.rdb", gpa, .unlimited);
        defer gpa.free(file);
        var databases: Databases = undefined;
        try databases.init();
        defer databases.deinit();
        _ = try zoltraak.redis_file.load(&databases.all, file);
        const texts = .{ databases.all[0].get("a").?, databases.all[0].get("b").? };
        try testing.expectEqualStrings(texts[0], texts[1]);
        return std.fmt.parseInt(i64, texts[0], 10);
    }

    fn expectNoOtherFile(self: *Saver) !void {
        const other = self.dir.dir.access(testing.io, "dump.rdb.new", .{});
        try testing.expectError(error.FileNotFound, other);
    }
};

/// Change `a` and `b` together until it is over.
fn count(client: Io.net.Stream, is_over: *const std.atomic.Value(bool)) !void {
    const lines = "MULTI\r\nINCR a\r\nINCR b\r\nEXEC\r\n";
    while (!is_over.load(.monotonic)) {
        try running_server.write_all(client, lines);
        var ends_count: usize = 0;
        while (ends_count < 6) {
            var buffer: [100]u8 = undefined;
            const len = try streams.read_some(client, &buffer);
            if (len == 0) return error.ConnectionClosed;
            ends_count += std.mem.countScalar(u8, buffer[0..len], '\n');
        }
    }
}

test "a file has the data of one moment, and others go on meanwhile" {
    var saver: Saver = undefined;
    try saver.init();
    defer saver.deinit();
    try saver.expect("DEBUG POPULATE 10000 key 100", "OK");
    try saver.expect("MSET a 0 b 0", "OK");
    const other = try saver.running.connect();
    defer other.close(testing.io);
    var is_over: std.atomic.Value(bool) = .init(false);
    var counting = try testing.io.concurrent(count, .{ other, &is_over });
    defer counting.await(testing.io) catch {};
    defer is_over.store(true, .monotonic);
    for (0..3) |_| {
        const first = try saver.number("GET a");
        try saver.expect("SAVE", "OK");
        const last = try saver.number("GET a");
        const saved = try saver.readFile();
        try testing.expect(first <= saved and saved <= last);
        if (zoltraak.data_copy.can_fork) try testing.expect(saved < last);
    }

    const first = try saver.number("GET a");
    saver.running.server.state.last_save_time_s = 0;
    try saver.expect("BGSAVE", "Background saving started");
    try answers.expect(saver.client, &.{
        .{ "BGSAVE", "ERR Background save already in progress" },
        .{ "BGSAVE SCHEDULE", "ERR Background save already in progress" },
        .{ "SAVE", "ERR Background save already in progress" },
        .{ "BGSAVE LATER", "ERR syntax error" },
    });
    try saver.awaitFile();
    const saved = try saver.readFile();
    try testing.expect(first <= saved);
    try saver.expectNoOtherFile();
    // What has changed since then has not been saved
    try testing.expect(saver.running.server.state.dirty_count.load(.monotonic) > 0);
    try testing.expect(try saver.number("LASTSAVE") > 0);
}

test "SAVE says when there is no file, and one within a transaction keeps the turn" {
    var saver: Saver = undefined;
    try saver.init();
    defer saver.deinit();
    try saver.expect("MSET a 1 b 1", "OK");
    // Nothing can be written there
    try saver.dir.dir.createDirPath(testing.io, "dump.rdb.new");
    try saver.expect("SAVE", "ERR SAVE failed, see the log");
    try testing.expectError(error.FileNotFound, saver.readFile());
    try saver.expect("BGSAVE", "Background saving started");
    try saver.awaitFile();
    try testing.expectEqual(2, saver.running.server.state.saving.failed);
    // As if the last one had been when the server was started
    const started_s = saver.running.server.state.start_time_s;
    try testing.expectEqual(started_s, try saver.number("LASTSAVE"));
    try saver.dir.dir.deleteDir(testing.io, "dump.rdb.new");
    try saver.expect("SAVE", "OK");
    try testing.expectEqual(1, try saver.readFile());

    try answers.expect(saver.client, &.{
        .{ "MULTI", "OK" },
        .{ "INCR a", "QUEUED" },
        .{ "INCR b", "QUEUED" },
        .{ "SAVE", "QUEUED" },
        .{ "EXEC", "[2 2 OK]" },
    });
    try testing.expectEqual(2, try saver.readFile());
    try testing.expectEqual(0, saver.running.server.state.dirty_count.load(.monotonic));
}

test "what BGSAVE writes does not replace the newer file of SHUTDOWN" {
    for ([_][]const u8{ "SHUTDOWN SAVE\r\n", "SHUTDOWN NOSAVE\r\n" }) |line| {
        var saver: Saver = undefined;
        try saver.init();
        defer saver.deinit();
        try saver.expect("DEBUG POPULATE 10000 key 100", "OK");
        try saver.expect("MSET a 1 b 1", "OK");
        try saver.expect("SAVE", "OK");
        try saver.expect("MSET a 2 b 2", "OK");
        try saver.expect("BGSAVE", "Background saving started");
        try saver.expect("MSET a 3 b 3", "OK");
        try running_server.write_all(saver.client, line);
        try saver.running.expect_stopped();
        const expected: i64 = if (std.mem.find(u8, line, "NOSAVE") != null) 1 else 3;
        try testing.expectEqual(expected, try saver.readFile());
        try saver.expectNoOtherFile();
    }
}
