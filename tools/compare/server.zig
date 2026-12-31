//! Starts the servers that are compared.

const std = @import("std");
const Connection = @import("connection.zig").Connection;

const Allocator = std.mem.Allocator;
const Io = std.Io;

/// A redis-server or a zoltraak in a directory of its own.
pub const Server = struct {
    port: u16,
    child: std.process.Child,
    dir_path: []const u8,
    connection: Connection,

    pub const dump_name = "dump.rdb";

    /// `self` must stay where it is.
    pub fn start(self: *Server, io: Io, arena: Allocator, port: u16, argv: []const []const u8) !void {
        return self.startWith(io, arena, port, argv, null);
    }

    /// Start a server that finds a file in its directory, if there is one.
    pub fn startWith(
        self: *Server,
        io: Io,
        arena: Allocator,
        port: u16,
        argv: []const []const u8,
        file: ?Io.Dir.WriteFileOptions,
    ) !void {
        const cwd = Io.Dir.cwd();
        self.port = port;
        self.dir_path = try std.fmt.allocPrint(arena, ".zig-cache/tmp/compare-{d}", .{port});
        try cwd.createDirPath(io, self.dir_path);
        var dir = try cwd.openDir(io, self.dir_path, .{});
        defer dir.close(io);
        if (file) |options| try dir.writeFile(io, options);
        const log = try dir.createFile(io, "log", .{});
        defer log.close(io);
        const port_text = try std.fmt.allocPrint(arena, "{d}", .{port});
        self.child = try std.process.spawn(io, .{
            .argv = try std.mem.concat(arena, []const u8, &.{ argv, &.{ "--port", port_text } }),
            .cwd = .{ .dir = dir },
            .stdin = .ignore,
            .stdout = .{ .file = log },
            .stderr = .{ .file = log },
        });
        errdefer self.child.kill(io);
        for (0..1000) |_| {
            if (self.connection.open(io, port)) |_| return else |_| {}
            try io.sleep(.fromMilliseconds(10), .awake);
        }
        return error.ServerNotListening;
    }

    /// Let it save its file, and return that.
    pub fn save(self: *Server, io: Io, arena: Allocator) ![]const u8 {
        // It may still have a transaction, or be in another database
        _ = try self.connection.ask(arena, &.{"RESET"});
        const reply = try self.connection.ask(arena, &.{"SAVE"});
        if (reply != .status) return error.NotSaved;
        const path = try std.fs.path.join(arena, &.{ self.dir_path, dump_name });
        return Io.Dir.cwd().readFileAlloc(io, path, arena, .unlimited);
    }

    pub fn writeLog(self: *Server, io: Io, arena: Allocator, writer: *Io.Writer) !void {
        const path = try std.fs.path.join(arena, &.{ self.dir_path, "log" });
        const log = try Io.Dir.cwd().readFileAlloc(io, path, arena, .limited(1 << 24));
        try writer.print("Its log ends so:\n{s}\n", .{log[log.len -| 4096..]});
    }

    pub fn kill(self: *Server, io: Io) void {
        self.connection.close();
        self.child.kill(io);
    }

    pub fn stop(self: *Server, io: Io) void {
        self.kill(io);
        Io.Dir.cwd().deleteTree(io, self.dir_path) catch {};
    }
};

/// It is none of those that the system gives to clients, which could have it a moment later.
pub fn freePort(io: Io) !u16 {
    while (true) {
        var number: u16 = undefined;
        io.random(std.mem.asBytes(&number));
        const port = 20_000 + number % 12_000;
        const address: Io.net.IpAddress = .{ .ip4 = .loopback(port) };
        var listener = address.listen(io, .{}) catch |err| {
            if (err == error.AddressInUse) continue;
            return err;
        };
        listener.deinit(io);
        return port;
    }
}
