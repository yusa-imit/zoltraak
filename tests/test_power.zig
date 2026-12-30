//! What is left of the append-only log when the power goes off, or the disk is full, or it fails.
//!
//! A server runs commands on a disk that is a model (`power_cut` of strata). At any change of a
//! file the power can go off. Of what no sync had covered, each sector and name then is there or
//! not. From whatever is left a server must start, with every command that was on the disk for
//! sure, and without a part of any other. Only if the power goes off while a server makes up for a
//! sync that has failed, two faults at once, it may refuse to.

const std = @import("std");
const strata = @import("strata");
const testing = std.testing;
const zoltraak = @import("zoltraak");

const Aof = zoltraak.aof.Aof;
const Rewrite = zoltraak.aof.Rewrite;
const Directory = zoltraak.aof_directory.Directory;
const Io = std.Io;
const RespValue = zoltraak.protocol.RespValue;
const Server = zoltraak.server.Server;
const fault_io = strata.testing.fault_io;
const power_cut = strata.testing.power_cut;

/// That of the tests would take three times as long. Those of `test_sync.zig` look for leaks.
const gpa = std.heap.c_allocator;

const seed_count = 1000;
/// Each round starts with what the cut of the one before has left.
const round_count = 2;
/// How often a server is killed and started again before the power goes off.
const kill_count_max = 2;
const image_count = 3;
const command_count_max = 16;
const database_count = 3;
/// Changes of files that a command makes, roughly, and that a start of a server makes.
const changes_per_command = 3;
const changes_per_start = 14;
/// The directory of the log in the model.
const log_path = "log";

const Stats = struct {
    image_count: u32 = 0,
    /// Images without the last commands, which no sync had covered.
    short_count: u32 = 0,
    rewrite_count: u32 = 0,
    /// Those with commands of clients in between.
    background_count: u32 = 0,
    sync_failure_count: u32 = 0,
    full_count: u32 = 0,
    refused_count: u32 = 0,
    /// Cuts after which no image is good: a failed sync had left a hole in the log for good, and
    /// the snapshot that makes up for it was not done.
    hole_count: u32 = 0,
};

/// Must not move: the disk that fails has its address.
const Run = struct {
    tmp: testing.TmpDir,
    prng: std.Random.DefaultPrng,
    disk: power_cut.Disk,
    fio: fault_io.FaultIo,
    /// Syncs say that all is well, and do nothing.
    syncs_lie: bool,
    /// How many commands there have been, and how many of them are in the log.
    run_count: u32 = 0,
    logged_count: u32 = 0,
    /// So many of them are on the disk for sure.
    safe_count: u32 = 0,
    /// A sync has failed, and the snapshot that makes up for it is not done.
    is_in_doubt: bool = false,
    /// There may be a whole snapshot with commands that are not in the log.
    is_rewriting: bool = false,
    /// A rewrite that others do not wait for, and whether its snapshot is written.
    begun: ?Rewrite = null,
    is_written: bool = false,
    base: u32 = 0,
    stats: *Stats,

    fn init(self: *Run, seed: u64, syncs_lie: bool, stats: *Stats) void {
        self.* = .{
            .tmp = testing.tmpDir(.{}),
            .prng = .init(seed),
            .disk = undefined,
            .fio = undefined,
            .syncs_lie = syncs_lie,
            .stats = stats,
        };
    }

    fn deinit(self: *Run) void {
        self.tmp.cleanup();
    }

    fn openLogDir(self: *Run, name: []const u8) !Io.Dir {
        var path_buf: [32]u8 = undefined;
        const path = try std.fmt.bufPrint(&path_buf, "{s}/" ++ log_path, .{name});
        return self.tmp.dir.createDirPathOpen(testing.io, path, .{
            .open_options = .{ .iterate = true },
        });
    }

    fn round(self: *Run) !void {
        const random = self.prng.random();
        var name_buf: [16]u8 = undefined;
        const name = try std.fmt.bufPrint(&name_buf, "base{d}", .{self.base});
        const dir = try self.openLogDir(name);
        defer dir.close(testing.io);
        self.disk.init(gpa);
        defer self.disk.deinit();
        try self.disk.adopt(testing.io, dir, log_path);
        self.fio.init(testing.io, .{
            .write = .none,
            .read = .none,
            .after_calls = 0,
            .disk = &self.disk,
        });
        self.fio.vtable.swapCancelProtection = swapCancelProtection;
        if (self.syncs_lie) self.fio.vtable.fileSync = lie;

        // After the last stop the power is off. Before it, the disk goes on.
        for (0..random.uintAtMost(u32, kill_count_max) + 1) |_| {
            const span: u32 = if (random.boolean())
                changes_per_start
            else
                command_count_max * changes_per_command;
            self.disk.cut_after = self.disk.calls + random.uintLessThan(u32, span);
            try self.live(name);
            if (self.is_in_doubt) break;
        }
        for (0..image_count) |_| {
            _ = try self.checkImage("image");
            try self.tmp.dir.deleteTree(testing.io, "image");
        }
        self.base += 1;
        const refused_count = self.stats.refused_count;
        const next_name = try std.fmt.bufPrint(&name_buf, "base{d}", .{self.base});
        const count = for (0..100) |_| {
            if (try self.checkImage(next_name)) |count| break count;
            try self.tmp.dir.deleteTree(testing.io, next_name);
        } else {
            self.stats.refused_count = refused_count;
            self.stats.hole_count += 1;
            return error.AlwaysRefused;
        };
        self.is_in_doubt = false;
        self.is_rewriting = false;
        self.run_count = count;
        self.logged_count = count;
        self.safe_count = count;
    }

    fn lie(_: ?*anyopaque, _: Io.File) Io.File.SyncError!void {}

    fn swapCancelProtection(_: ?*anyopaque, new: Io.CancelProtection) Io.CancelProtection {
        return testing.io.swapCancelProtection(new);
    }

    /// From the start of a server until it is killed or the disk is off.
    fn live(self: *Run, name: []const u8) !void {
        const server = try Server.init(gpa, testing.io, .{});
        defer server.deinit();
        const io = self.fio.io();
        defer self.fio.plan.write = .none;
        start(server, io, try self.openLogDir(name), .fsync) catch |err| return self.excuse(err);
        // To kill a server loses nothing
        const count = try countCommands(server);
        const has_snapshot = self.is_rewriting and count == self.run_count;
        if (count != self.logged_count and !has_snapshot) return error.LostByKill;
        self.is_rewriting = false;
        self.run_count = count;
        self.logged_count = count;
        self.safe_count = count;
        const aof = server.aof.?;
        defer self.dropRewrite();
        for (0..self.prng.random().uintAtMost(u32, command_count_max)) |_| {
            self.act(server, aof) catch |err| return self.excuse(err);
        }
        self.disk.cut_after = self.disk.calls;
    }

    /// Only a disk that is off may be the reason of an error.
    fn excuse(self: *const Run, err: anyerror) !void {
        if (!self.disk.is_off()) return err;
    }

    fn act(self: *Run, server: *Server, aof: *Aof) !void {
        const random = self.prng.random();
        switch (random.uintLessThan(u32, 16)) {
            0...3 => {
                const count = self.logged_count;
                try aof.syncTo(aof.end());
                self.safe_count = count;
            },
            4 => {
                self.is_rewriting = true;
                aof.rewrite(server.databases) catch |err| {
                    if (self.fio.plan.write == .none) return err;
                    self.fio.plan.write = .none;
                    return;
                };
                self.is_rewriting = false;
                self.logged_count = self.run_count;
                self.safe_count = self.run_count;
                self.stats.rewrite_count += 1;
            },
            5 => {
                self.fio.plan.sync_fail_after = self.fio.sync_calls;
                const result = aof.syncTo(aof.end());
                self.fio.plan.sync_fail_after = null;
                result catch {
                    self.is_in_doubt = true;
                    self.is_rewriting = true;
                    // As `Server.syncChanges` does
                    aof.invalidate();
                    while (true) {
                        aof.commit(server.databases) catch |err| {
                            // The disk may be full, until it is not
                            if (self.disk.is_off()) return err;
                            self.fio.plan.write = .none;
                            continue;
                        };
                        break;
                    }
                    self.is_in_doubt = false;
                    self.is_rewriting = false;
                    self.logged_count = self.run_count;
                    self.stats.sync_failure_count += 1;
                };
                self.safe_count = self.logged_count;
            },
            6 => {
                // The disk is full after some more writes, for a while
                self.fio.plan.after_calls = self.fio.write_calls + random.uintLessThan(u32, 4);
                self.fio.plan.write = .zero;
            },
            7...9 => self.stepRewrite(server, aof) catch |err| {
                self.dropRewrite();
                if (self.fio.plan.write == .none) return err;
                self.fio.plan.write = .none;
            },
            else => try self.runNext(server, aof),
        }
    }

    /// Do a third of a rewrite, as `Server.rewriteLogOnce` does while clients go on.
    fn stepRewrite(self: *Run, server: *Server, aof: *Aof) !void {
        if (self.begun == null) {
            if (aof.failing or aof.stale) return;
            self.begun = try aof.beginRewrite(server.databases);
            self.is_written = false;
            return;
        }
        const begun = &self.begun.?;
        if (!self.is_written) {
            try aof.writeRewrite(begun);
            self.is_written = true;
            return;
        }
        const is_used = try aof.finishRewrite(begun);
        self.dropRewrite();
        if (!is_used) return;
        self.safe_count = self.logged_count;
        self.stats.background_count += 1;
    }

    fn dropRewrite(self: *Run) void {
        if (self.begun) |*begun| begun.deinit();
        self.begun = null;
    }

    fn runNext(self: *Run, server: *Server, aof: *Aof) !void {
        if (self.prng.random().uintLessThan(u32, 3) == 0) self.fio.plan.write = .none;
        if (aof.failing) aof.commit(server.databases) catch {}; // As `Server.runCommand` does
        if (!aof.failing) self.logged_count = self.run_count;
        self.run_count += 1;
        try runCommand(server, self.run_count);
        if (!aof.failing) self.logged_count = self.run_count;
        if (self.disk.is_off()) return error.PowerOff;
        if (aof.failing) self.stats.full_count += 1;
    }

    /// Write what the cut may have left into directory `name` and start a server with it. Returns
    /// how many commands it has, or null if the server does not start and need not.
    fn checkImage(self: *Run, name: []const u8) !?u32 {
        const seed = self.prng.random().int(u64);
        errdefer if (!self.syncs_lie) std.debug.print("{s} {x}, cut at {d}\n", .{
            name, seed, self.disk.calls,
        });
        var prng: std.Random.DefaultPrng = .init(seed);
        const dir = try self.openLogDir(name);
        {
            const out = try self.tmp.dir.openDir(testing.io, name, .{});
            defer out.close(testing.io);
            try self.disk.survive(testing.io, out, .{ .random = .{
                .source = prng.random(),
                .stale = seed & 1 == 0,
                .only = null,
            } });
        }
        const server = try Server.init(gpa, testing.io, .{});
        defer server.deinit();
        start(server, testing.io, dir, .none) catch |err| {
            if (!self.is_in_doubt) return err;
            self.stats.refused_count += 1;
            return null;
        };
        const count = try countCommands(server);
        try testing.expect(count >= self.safe_count);
        try testing.expect(count <= self.run_count);
        self.stats.image_count += 1;
        self.stats.short_count += @intFromBool(count < self.logged_count);
        // It goes on from there
        try runCommand(server, count + 1);
        try testing.expect(!server.aof.?.failing);
        try testing.expectEqual(count + 1, try countCommands(server));
        return count + 1;
    }
};

/// Bring back the data of the log in `dir`, which belongs to `server` afterwards.
fn start(server: *Server, io: Io, dir: Io.Dir, policy: strata.file.file.SyncPolicy) !void {
    const options: zoltraak.aof_directory.Options = .{
        .sync_policy = policy,
        .segment_bytes_max = 1500,
    };
    var try_count: u32 = 0;
    const directory = while (true) : (try_count += 1) {
        break Directory.take(io, dir, options) catch |err| {
            // The process that writes a snapshot begins with all open files of this one. So for a
            // moment it has the locks of the other tasks too.
            if (err == error.WouldBlock and try_count < 1000) {
                try testing.io.sleep(.fromMilliseconds(1), .awake);
                continue;
            }
            dir.close(testing.io);
            return err;
        };
    };
    errdefer directory.close(io);
    var problem: Io.Writer.Allocating = .init(gpa);
    defer problem.deinit();
    if (try zoltraak.restore.restoreLog(server, io, directory, &problem.writer)) return;
    server.aof = try Aof.begin(gpa, io, directory, server.databases);
}

/// One client that may write while the log fails.
const Client = struct {
    server: *Server,
    id: u64,
    tx: zoltraak.commands.TxState,

    fn init(server: *Server) !Client {
        const id = try server.client_registry.registerPrimaryLink("127.0.0.1", 0, "");
        return .{ .server = server, .id = id, .tx = .init(gpa) };
    }

    fn deinit(self: *Client) void {
        self.server.client_registry.unregisterClient(self.id);
        self.tx.deinit();
    }

    fn run(self: *Client, arena: std.mem.Allocator, words: []const []const u8) ![]const u8 {
        const values = try arena.alloc(RespValue, words.len);
        for (values, words) |*value, word| value.* = .{ .bulk_string = word };
        const command: RespValue = .{ .array = values };
        return self.server.applyCommand(arena, command, &self.tx, self.id, null);
    }
};

/// The commands are a transaction, of which there must be all or nothing.
fn runCommand(server: *Server, number: u32) !void {
    var arena_state: std.heap.ArenaAllocator = .init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var client: Client = try .init(server);
    defer client.deinit();
    const text = try std.fmt.allocPrint(arena, "{d}", .{number});
    const database = try std.fmt.allocPrint(arena, "{d}", .{number % database_count});
    const filler: [600]u8 = @splat('x');
    const len = number * 97 % filler.len;
    for ([_][]const []const u8{
        &.{ "SELECT", database },
        &.{"MULTI"},
        &.{ "INCR", "n" },
        &.{ "RPUSH", "l", text },
        &.{ "SET", "last", filler[0..len] },
        &.{"EXEC"},
    }) |words| {
        const reply = try client.run(arena, words);
        errdefer std.debug.print("{s}: {s}\n", .{ words[0], reply });
        try testing.expect(reply[0] != '-');
    }
}

/// Check that the data is what the first so many commands make, and return how many.
fn countCommands(server: *Server) !u32 {
    var arena_state: std.heap.ArenaAllocator = .init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var client: Client = try .init(server);
    defer client.deinit();
    var total: u32 = 0;
    var lists: [database_count][]const u8 = undefined;
    for (0..database_count) |database| {
        const text = try std.fmt.allocPrint(arena, "{d}", .{database});
        _ = try client.run(arena, &.{ "SELECT", text });
        const reply = try client.run(arena, &.{ "LLEN", "l" });
        const len = try std.fmt.parseInt(u32, reply[1 .. reply.len - 2], 10);
        const digits = reply[1 .. reply.len - 2];
        const expected = if (len == 0)
            "$-1\r\n"
        else
            try std.fmt.allocPrint(arena, "${d}\r\n{s}\r\n", .{ digits.len, digits });
        try testing.expectEqualStrings(expected, try client.run(arena, &.{ "GET", "n" }));
        lists[database] = try client.run(arena, &.{ "LRANGE", "l", "0", "-1" });
        total += len;
    }
    for (lists, 0..) |list, database| {
        var expected: Io.Writer.Allocating = .init(arena);
        var len: u32 = 0;
        for (1..total + 1) |number| len += @intFromBool(number % database_count == database);
        try expected.writer.print("*{d}\r\n", .{len});
        for (1..total + 1) |number| {
            if (number % database_count != database) continue;
            const digits = std.fmt.count("{d}", .{number});
            try expected.writer.print("${d}\r\n{d}\r\n", .{ digits, number });
        }
        try testing.expectEqualStrings(expected.written(), list);
    }
    return total;
}

fn runSeed(seed: u64, syncs_lie: bool, stats: *Stats) !void {
    var run: Run = undefined;
    run.init(seed, syncs_lie, stats);
    defer run.deinit();
    for (0..round_count) |_| run.round() catch |err| {
        // There is nothing to go on from then
        if (err == error.AlwaysRefused and run.is_in_doubt) return;
        return err;
    };
}

/// Every so many of the seeds.
fn runSeeds(first: usize, step: usize, stats: *Stats) anyerror!void {
    var seed = first;
    while (seed <= seed_count) : (seed += step) {
        errdefer std.debug.print("seed {d}\n", .{seed});
        try runSeed(seed, false, stats);
    }
}

test "a power cut takes nothing that was on the disk for sure" {
    testing.log_level = .err; // Each failure of the disk is worth a warning
    var parts: [4]Stats = @splat(.{});
    var tasks: [parts.len]Io.Future(anyerror!void) = undefined;
    for (&tasks, &parts, 0..) |*task, *part, place| {
        errdefer for (tasks[0..place]) |*other| other.cancel(testing.io) catch {};
        task.* = try testing.io.concurrent(runSeeds, .{ place + 1, parts.len, part });
    }
    var result: anyerror!void = {};
    for (&tasks) |*task| task.await(testing.io) catch |err| {
        result = err;
    };
    try result;
    var stats: Stats = .{};
    for (parts) |part| inline for (@typeInfo(Stats).@"struct".field_names) |name| {
        @field(stats, name) += @field(part, name);
    };
    errdefer std.debug.print("{any}\n", .{stats});
    // The cases that the test is about have come up
    // How many depends on when the task that syncs gets its turn: on a busy machine fewer.
    try testing.expect(stats.short_count > seed_count / 2);
    try testing.expect(stats.rewrite_count > seed_count / 10);
    try testing.expect(stats.background_count > seed_count / 20);
    try testing.expect(stats.sync_failure_count > seed_count / 20);
    try testing.expect(stats.full_count > seed_count / 10);
    try testing.expect(stats.refused_count < stats.image_count / 4);
    try testing.expect(stats.hole_count < seed_count / 5);
}

test "a disk that only says that it has synced is found out" {
    testing.log_level = .err;
    var stats: Stats = .{};
    var loss_count: u32 = 0;
    for (1..51) |seed| {
        runSeed(seed, true, &stats) catch {
            loss_count += 1;
        };
    }
    try testing.expect(loss_count > 10);
}

test "a disk that stays full does not use up the files of the log" {
    testing.log_level = .err;
    var tmp = testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();
    var fio: fault_io.FaultIo = undefined;
    fio.init(testing.io, .{ .write = .none, .read = .none, .after_calls = 0 });
    fio.vtable.swapCancelProtection = Run.swapCancelProtection;
    const server = try Server.init(gpa, testing.io, .{});
    defer server.deinit();
    const dir = try tmp.dir.createDirPathOpen(testing.io, log_path, .{
        .open_options = .{ .iterate = true },
    });
    try start(server, fio.io(), dir, .fsync);
    const aof = server.aof.?;
    try runCommand(server, 1);
    const index = aof.place.files.log.current.index;

    aof.invalidate();
    fio.plan.write = .zero;
    for (0..10) |n| {
        // There is still room for a start, but for no snapshot. The first one is in a new file
        fio.plan.after_calls = fio.write_calls + @as(u32, if (n == 0) 2 else 1);
        try testing.expectError(error.NoSpaceLeft, aof.commit(server.databases));
        try testing.expectEqual(index + 1, aof.place.files.log.current.index);
    }
    fio.plan.write = .none;
    try aof.commit(server.databases);
    try testing.expect(!aof.failing);
    try testing.expectEqual(index + 1, aof.place.files.log.current.index);
    try runCommand(server, 2);

    const next = try Server.init(gpa, testing.io, .{});
    defer next.deinit();
    aof.close();
    server.aof = null;
    try start(next, testing.io, try tmp.dir.openDir(testing.io, log_path, .{
        .iterate = true,
    }), .fsync);
    try testing.expectEqual(2, try countCommands(next));
}
