//! All data as it is at one moment, to be read while others go on and change it.
//!
//! Where a process can fork, a child writes it into a pipe. Both of them have the same memory at
//! first, and the system copies a page of it when the server changes something there. So the
//! others wait only while the system makes the child, some 10 ms for each GB. Where that cannot be,
//! or the system refuses, they wait until all data has been written into memory: a third of a
//! second for a million keys.
//!
//! The child has only the task that has made it. If another one had a lock at that moment, nobody
//! gives it back in the child. So the child does not touch anything with a lock: no allocator of
//! the server, no log, no `Io`. It asks the system itself. It must not keep the files of the server
//! open either: a client would not learn that its connection is closed, and the next server could
//! not have the port and the lock of the data.
//!
//! Allocation: `std.heap.page_allocator`. If a copy counted for `maxmemory`, keys would have to go
//! for it.

const std = @import("std");
const builtin = @import("builtin");
const clock = @import("../utils/clock.zig");
const memory = @import("memory.zig");
const persistence = @import("persistence.zig");
const redis_file = @import("redis_file.zig");

const Io = std.Io;
const Persistence = persistence.Persistence;
const Storage = memory.Storage;
const assert = std.debug.assert;
const c = std.c;

pub const can_fork = builtin.link_libc and switch (builtin.os.tag) {
    .linux, .macos, .freebsd, .netbsd, .openbsd, .dragonfly => true,
    else => false,
};

pub const Form = enum {
    /// The bytes are those of `Persistence.saveToBytes`.
    snapshot,
    /// Those of `redis_file.save`.
    redis_file,
};

pub const DataCopy = struct {
    source: union(enum) {
        child: if (can_fork) Child else noreturn,
        bytes: []u8,
    },
    form: Form,
    /// That of the server, whatever the copy is written to.
    io: Io,
    /// How much of it has been read.
    len: u64 = 0,

    const allocator = std.heap.page_allocator;

    pub const ReadError = Io.File.ReadStreamingError || error{CopyFailed};

    /// For whoever has the turn.
    pub fn take(databases: []Storage, form: Form) !DataCopy {
        if (!can_fork) return takeBytes(databases, form);
        const child = Child.begin(databases, form) catch |err| {
            std.log.warn("could not fork, so that all wait until the data is copied: {t}", .{err});
            return takeBytes(databases, form);
        };
        return .{ .source = .{ .child = child }, .form = form, .io = databases[0].io };
    }

    /// The same without a child.
    pub fn takeBytes(databases: []Storage, form: Form) !DataCopy {
        const bytes = switch (form) {
            .snapshot => try Persistence.collect(databases, allocator),
            .redis_file => bytes: {
                const saved = try redis_file.save(databases, allocator);
                saved.counts.log();
                break :bytes saved.bytes;
            },
        };
        return .{ .source = .{ .bytes = bytes }, .form = form, .io = databases[0].io };
    }

    /// Read the next part of it, and return how long that is: 0 if there is no more. Nobody needs
    /// the turn for that.
    pub fn read(self: *DataCopy, buffer: []u8) ReadError!usize {
        assert(buffer.len > 0);
        const len = switch (self.source) {
            .child => |*child| try child.read(self.io, buffer),
            .bytes => |bytes| len: {
                if (self.len == 0 and self.form == .snapshot) Persistence.seal(bytes);
                const rest = bytes[@intCast(self.len)..];
                const len = @min(rest.len, buffer.len);
                @memcpy(buffer[0..len], rest[0..len]);
                break :len len;
            },
        };
        self.len += len;
        return len;
    }

    pub fn deinit(self: *DataCopy) void {
        switch (self.source) {
            .child => |*child| child.end(self.io),
            .bytes => |bytes| allocator.free(bytes),
        }
        self.* = undefined;
    }
};

const Child = struct {
    pid: c.pid_t,
    pipe: Io.File,
    has_ended: bool = false,

    /// What the child has its end of the pipe as. The three before it are the usual ones.
    const pipe_of_child = 3;
    const part_len = 256 * 1024;

    fn begin(databases: []Storage, form: Form) error{ NoPipe, NoProcess }!Child {
        var ends: [2]c.fd_t = undefined;
        if (c.pipe(&ends) != 0) return error.NoPipe;
        defer _ = c.close(ends[1]);
        errdefer _ = c.close(ends[0]);
        // Whoever has started the server may have asked not to hear of the end of a child
        setDefault(.CHLD);

        const server = databases[0].server;
        const begun_us = clock.awake_us(server.io);
        Persistence.lockAll(databases);
        const pid = c.fork();
        if (pid == 0) run(databases, form, ends[1]);
        Persistence.unlockAll(databases);
        if (pid < 0) return error.NoProcess;
        server.forks_count += 1;
        server.last_fork_us = @intCast(clock.awake_us(server.io) - begun_us);
        return .{
            .pid = @intCast(pid),
            .pipe = .{ .handle = ends[0], .flags = .{ .nonblocking = false } },
        };
    }

    fn read(self: *Child, io: Io, buffer: []u8) DataCopy.ReadError!usize {
        if (self.has_ended) return 0;
        while (true) {
            const len = self.pipe.readStreaming(io, &.{buffer}) catch |err| switch (err) {
                error.EndOfStream => break,
                else => return err,
            };
            if (len > 0) return len;
        }
        // It could have ended for any reason
        if (self.wait() != 0) return error.CopyFailed;
        return 0;
    }

    fn end(self: *Child, io: Io) void {
        self.pipe.close(io);
        if (self.has_ended) return;
        _ = c.kill(self.pid, .KILL);
        _ = self.wait();
    }

    /// Returns what the system says of its end: 0 if all went well.
    fn wait(self: *Child) c_int {
        assert(!self.has_ended);
        self.has_ended = true;
        var status: c_int = undefined;
        while (c.waitpid(self.pid, &status, 0) < 0) {
            if (c.errno(@as(c_int, -1)) != .INTR) return -1;
        }
        return status;
    }

    // ---- in the child --------------------------------------------------------------------------

    fn run(databases: []Storage, form: Form, pipe: c.fd_t) noreturn {
        // Ctrl-C comes to the child too, and the server has its own way to end
        for ([_]c.SIG{ .INT, .TERM, .PIPE }) |signal| setDefault(signal);
        if (pipe != pipe_of_child and c.dup2(pipe, pipe_of_child) < 0) c._exit(1);
        closeFrom(pipe_of_child + 1);
        const result = switch (form) {
            .snapshot => writeAll(std.hash.Crc32, databases),
            .redis_file => writeAll(redis_file.Checksum, databases),
        };
        result catch c._exit(1);
        c._exit(0);
    }

    /// Each form has a checksum of its own at the end.
    fn writeAll(comptime Checksum: type, databases: []Storage) !void {
        const gpa = std.heap.page_allocator;
        var arena: std.heap.ArenaAllocator = .init(gpa);
        const scratch = arena.allocator();
        var parts: Parts(Checksum) = .{ .arena = &arena };
        var list: std.ArrayList(u8) = .empty;
        try list.ensureTotalCapacity(gpa, 2 * part_len);
        if (Checksum == redis_file.Checksum) {
            const counts = try redis_file.write(databases, &list, gpa, scratch, &parts);
            tell(counts);
        } else try Persistence.write(databases, &list, gpa, scratch, &parts);
        parts.checksum.update(list.items);
        try writeOut(list.items);
        const checksum = parts.checksum.final();
        try writeOut(&std.mem.toBytes(std.mem.nativeToLittle(@TypeOf(checksum), checksum)));
    }

    /// What the server would write to its log, without the lock of that.
    fn tell(counts: redis_file.Counts) void {
        var buffer: [200]u8 = undefined;
        var writer: Io.Writer = .fixed(&buffer);
        if (counts.own_keys == 0) return;
        writer.print("info: {f}\n", .{counts}) catch return;
        _ = c.write(std.posix.STDERR_FILENO, writer.buffered().ptr, writer.buffered().len);
    }

    /// Hears of each part that is done, such as a key.
    fn Parts(comptime Checksum: type) type {
        return struct {
            arena: *std.heap.ArenaAllocator,
            checksum: Checksum = .init(),

            pub fn partIsDone(self: *@This(), list: *std.ArrayList(u8)) !void {
                _ = self.arena.reset(.{ .retain_with_limit = part_len });
                if (list.items.len < part_len) return;
                self.checksum.update(list.items);
                try writeOut(list.items);
                list.clearRetainingCapacity();
            }
        };
    }

    fn writeOut(bytes: []const u8) !void {
        var rest = bytes;
        while (rest.len > 0) {
            const len = c.write(pipe_of_child, rest.ptr, rest.len);
            if (len > 0) {
                rest = rest[@intCast(len)..];
            } else if (c.errno(len) != .INTR) return error.WriteFailed;
        }
    }

    fn closeFrom(first: c.fd_t) void {
        if (builtin.os.tag == .linux) {
            const flags: std.os.linux.CLOSE_RANGE = @bitCast(@as(u32, 0));
            const result = std.os.linux.close_range(first, std.math.maxInt(c.fd_t), flags);
            if (std.os.linux.errno(result) == .SUCCESS) return;
        }
        var limit: c.rlimit = undefined;
        const files_max = 1 << 20;
        const count = if (c.getrlimit(.NOFILE, &limit) == 0)
            @min(limit.cur, files_max)
        else
            files_max;
        var file = first;
        while (file < count) : (file += 1) _ = c.close(file);
    }

    fn setDefault(signal: c.SIG) void {
        const action: c.Sigaction = .{
            .handler = .{ .handler = c.SIG.DFL },
            .mask = std.mem.zeroes(c.sigset_t),
            .flags = 0,
        };
        _ = c.sigaction(signal, &action, null);
    }
};
