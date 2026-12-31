//! The real program in a directory of its own, for tests of what `main` does.

const std = @import("std");
const testing = std.testing;
const running_server = @import("running_server.zig");
const stored_data = @import("stored_data.zig");

const Io = std.Io;

/// Upper bound on 10 ms polls while waiting for the server to listen.
pub const poll_count_max = 2000;

/// How many ports a server tries.
const start_count_max = 10;

/// A command line that ends the server instead of being sent to it.
pub const Stop = enum { kill, term, shutdown_nosave, shutdown_save };

/// The server program, and one connection to it.
pub const Process = struct {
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

    pub const Raft = struct {
        number: u8,
        /// For the others.
        port: u16,
        /// With a comma after each.
        others: []const u8 = "",
        /// It comes into a group that is there.
        sign: []const u8 = "+",
    };

    pub fn init(self: *Process) !void {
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

    pub fn deinit(self: *Process) void {
        if (self.child.id != null) self.client.close(testing.io);
        self.child.kill(testing.io);
        self.dir.cleanup();
        testing.allocator.free(self.exe_path);
    }

    pub fn start(self: *Process) !void {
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
    pub fn waitForData(self: *Process) !void {
        return self.waitForLog("bytes of data from the primary");
    }

    /// Wait until the server has written `message` to its log since it started.
    pub fn waitForLog(self: *Process, message: []const u8) !void {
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

    pub fn connect(self: *Process) !Io.net.Stream {
        const address: Io.net.IpAddress = .{ .ip4 = .loopback(self.port) };
        return address.connect(testing.io, .{ .mode = .stream });
    }

    fn printLog(self: *Process) void {
        const log = self.read("log") catch return;
        defer testing.allocator.free(log);
        std.debug.print("{s}", .{log});
    }

    pub fn stop(self: *Process, how: Stop) !void {
        switch (how) {
            .kill => try std.posix.kill(self.child.id.?, .KILL),
            .term => try std.posix.kill(self.child.id.?, .TERM),
            .shutdown_nosave => try running_server.write_all(self.client, "SHUTDOWN NOSAVE\r\n"),
            .shutdown_save => try running_server.write_all(self.client, "SHUTDOWN SAVE\r\n"),
        }
        _ = try self.child.wait(testing.io);
        self.client.close(testing.io);
    }

    /// Start another server in the directory, which has to end by itself with `message`.
    pub fn expectNoStart(self: *Process, message: []const u8) !void {
        var port_buf: [8]u8 = undefined;
        const port = try std.fmt.bufPrint(&port_buf, "{d}", .{try freePort(0)});
        return self.expectNoStartAt(port, message);
    }

    pub fn expectNoStartAt(self: *Process, port: []const u8, message: []const u8) !void {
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

    /// Run the program in the directory with `option` alone, which starts no server. It has to end
    /// with `code`. The caller owns what it says.
    pub fn runTool(self: *Process, option: []const u8, code: u8) ![]u8 {
        const result = try std.process.run(testing.allocator, testing.io, .{
            .argv = &.{ self.exe_path, option },
            .cwd = .{ .dir = self.dir.dir },
            .timeout = .{ .duration = .{ .raw = .fromSeconds(20), .clock = .awake } },
        });
        defer testing.allocator.free(result.stderr);
        errdefer testing.allocator.free(result.stdout);
        errdefer std.debug.print("{s}{s}", .{ result.stdout, result.stderr });
        try testing.expectEqual(std.process.Child.Term{ .exited = code }, result.term);
        return result.stdout;
    }

    pub fn read(self: *Process, path: []const u8) ![]u8 {
        return self.dir.dir.readFileAlloc(testing.io, path, testing.allocator, .unlimited);
    }

    pub fn write(self: *Process, path: []const u8, parts: []const []const u8) !void {
        const data = try std.mem.concat(testing.allocator, u8, parts);
        defer testing.allocator.free(data);
        try self.dir.dir.writeFile(testing.io, .{ .sub_path = path, .data = data });
    }

    /// Run one line of a script. It has to fail if it starts with `!`.
    pub fn run(self: *Process, line: []const u8) !void {
        var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
        defer arena_state.deinit();
        const command = std.mem.trimStart(u8, line, "!");
        const reply = try stored_data.send(self.client, arena_state.allocator(), command);
        errdefer std.debug.print("unexpected reply to `{s}`\n", .{line});
        try testing.expectEqual(command.len != line.len, reply == .error_string);
    }

    pub fn expectUsers(self: *Process, names: []const []const u8) !void {
        var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
        defer arena_state.deinit();
        const reply = try stored_data.send(self.client, arena_state.allocator(), "ACL USERS");
        try testing.expectEqual(names.len, reply.array.len);
        for (names, reply.array) |name, user| {
            try testing.expectEqualStrings(name, user.bulk_string);
        }
    }

    pub fn expectFile(self: *Process, path: []const u8, expected: []const u8) !void {
        const actual = try self.read(path);
        defer testing.allocator.free(actual);
        try testing.expectEqualStrings(expected, actual);
    }

    pub fn expectNoFile(self: *Process, path: []const u8) !void {
        try testing.expectError(error.FileNotFound, self.dir.dir.access(testing.io, path, .{}));
    }

    /// Wait until the server has that data and no other.
    pub fn expectStateSoon(self: *Process, expected: []const u8) !void {
        for (0..poll_count_max) |_| {
            const actual = try stored_data.read(self.client);
            defer testing.allocator.free(actual);
            if (std.mem.eql(u8, actual, expected)) return;
            try testing.io.sleep(.fromMilliseconds(10), .awake);
        }
        return self.expectState(expected);
    }

    pub fn expectSameAfter(self: *Process, how: Stop) !void {
        const before = try stored_data.read(self.client);
        defer testing.allocator.free(before);
        try self.stop(how);
        try self.start();
        try self.expectState(before);
    }

    pub fn expectState(self: *Process, expected: []const u8) !void {
        const actual = try stored_data.read(self.client);
        defer testing.allocator.free(actual);
        errdefer self.printLog();
        try testing.expectEqualStrings(expected, actual);
    }
};

/// A port that nobody has now. Somebody else may have it a moment later.
pub fn freePort(port_min: u16) !u16 {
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
