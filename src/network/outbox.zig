//! What the server still has to send to one peer, in the order in which it came about.
//!
//! The reply to a command and the messages that other clients cause for a peer all go through
//! here. Adding to it and sending never wait for the peer, so a peer that reads slowly holds up
//! nobody else: what its socket does not take at once is sent by a task of its own, which only
//! exists while there is something left.
//!
//! Any task may call any function except `create` and `destroy`.
//!
//! Allocation: the bytes that have not been sent yet.

const std = @import("std");
const assert = std.debug.assert;
const stream_io = @import("stream_io.zig");

const Allocator = std.mem.Allocator;
const Io = std.Io;
const Stream = Io.net.Stream;

/// Memory that is kept while there is nothing to send.
const idle_len_max = 16 * 1024;

pub const Outbox = struct {
    gpa: Allocator,
    io: Io,
    stream: Stream,
    /// Held for all below, and never while waiting for the peer.
    mutex: Io.Mutex = .init,
    /// What nobody has begun to send. Its first `sent` bytes are done.
    waiting: std.ArrayList(u8) = .empty,
    sent: usize = 0,
    /// How much the sending task has taken out of `waiting` and is sending now.
    taken: usize = 0,
    /// Whether the sending task runs. Until it ends, nobody else may send.
    sending: bool = false,
    /// The peer is gone or was cut off. Nothing more is sent.
    broken: bool = false,
    /// Holds the sending task.
    tasks: Io.Group = .init,

    /// The outbox closes `stream` when it is destroyed.
    pub fn create(gpa: Allocator, io: Io, stream: Stream) Allocator.Error!*Outbox {
        const self = try gpa.create(Outbox);
        self.* = .{ .gpa = gpa, .io = io, .stream = stream };
        return self;
    }

    /// Drop what has not been sent and close the connection.
    pub fn destroy(self: *Outbox) void {
        self.tasks.cancel(self.io);
        assert(!self.sending);
        self.stream.close(self.io);
        self.waiting.deinit(self.gpa);
        self.gpa.destroy(self);
    }

    /// Put `bytes` after all that has to be sent. `flush` sends it. If more than `len_max` bytes
    /// are waiting then, the peer is cut off: it does not read as fast as others write to it, and
    /// must not miss a part.
    pub fn append(self: *Outbox, bytes: []const u8, len_max: ?u64) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (self.broken) return;
        if (len_max) |max| if (self.backlog() + bytes.len > max) {
            std.log.warn("Disconnected a peer that has not read {d} bytes", .{self.backlog()});
            return self.breakOff();
        };
        self.waiting.appendSlice(self.gpa, bytes) catch {
            std.log.warn("Disconnected a peer: no memory for what it has to get", .{});
            self.breakOff();
        };
    }

    /// Send what the socket takes now and leave the rest to the sending task.
    pub fn flush(self: *Outbox) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (self.broken or self.sending or self.waiting.items.len == 0) return;

        const rest = self.waiting.items[self.sent..];
        self.sent += stream_io.write_ready(self.stream, rest) catch return self.breakOff();
        if (self.sent == self.waiting.items.len) return self.clear();

        self.sending = true;
        self.tasks.concurrent(self.io, send, .{self}) catch |err| switch (err) {
            error.ConcurrencyUnavailable => {
                self.sending = false;
                std.log.warn("Disconnected a slow peer: no task to send to it", .{});
                self.breakOff();
            },
        };
    }

    /// Wait until everything is sent or the peer is gone.
    pub fn finish(self: *Outbox) Io.Cancelable!void {
        self.flush();
        return self.tasks.await(self.io);
    }

    /// How many bytes the peer has yet to get.
    pub fn backlogLen(self: *Outbox) u64 {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        return self.backlog();
    }

    /// Whether the peer can still get anything.
    pub fn isBroken(self: *Outbox) bool {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        return self.broken;
    }

    /// End the connection. Whoever waits for the peer finds out.
    pub fn disconnect(self: *Outbox) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (!self.broken) self.breakOff();
    }

    fn backlog(self: *const Outbox) u64 {
        return self.waiting.items.len - self.sent + self.taken;
    }

    fn breakOff(self: *Outbox) void {
        self.broken = true;
        self.clear();
        // Wakes the task that reads from the peer and the one that sends to it
        const protection = self.io.swapCancelProtection(.blocked);
        defer _ = self.io.swapCancelProtection(protection);
        self.stream.shutdown(self.io, .both) catch {};
    }

    fn clear(self: *Outbox) void {
        self.sent = 0;
        if (self.waiting.capacity > idle_len_max) {
            self.waiting.clearAndFree(self.gpa);
        } else {
            self.waiting.clearRetainingCapacity();
        }
    }

    /// Send until nothing is waiting any more.
    fn send(self: *Outbox) Io.Cancelable!void {
        var batch = std.ArrayList(u8).empty;
        defer batch.deinit(self.gpa);
        while (true) {
            const start = self.takeBatch(&batch) orelse return;
            stream_io.write_all(self.io, self.stream, batch.items[start..]) catch |err| {
                self.mutex.lockUncancelable(self.io);
                defer self.mutex.unlock(self.io);
                self.taken = 0;
                self.sending = false;
                if (!self.broken) self.breakOff();
                return if (err == error.Canceled) error.Canceled;
            };
        }
    }

    /// Exchange the empty `batch` for what is waiting, and return how much of that is sent
    /// already. If nothing is waiting, the sending task has to end.
    fn takeBatch(self: *Outbox, batch: *std.ArrayList(u8)) ?usize {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        batch.clearRetainingCapacity();
        const start = self.sent;
        self.taken = self.waiting.items.len - start;
        self.sent = 0;
        if (self.taken == 0 or self.broken) {
            self.taken = 0;
            self.sending = false;
            return null;
        }
        std.mem.swap(std.ArrayList(u8), batch, &self.waiting);
        return start;
    }
};

const testing = std.testing;

const Pair = struct {
    near: *Outbox,
    far: Stream,

    fn open() !Pair {
        const io = testing.io;
        const address: Io.net.IpAddress = .{ .ip4 = .loopback(0) };
        var server = try address.listen(io, .{});
        defer server.deinit(io);
        const far = try server.socket.address.connect(io, .{ .mode = .stream });
        errdefer far.close(io);
        const near = try server.accept(io);
        errdefer near.close(io);
        return .{ .near = try .create(testing.allocator, io, near), .far = far };
    }

    /// Read `len` bytes, which have to be the numbers that `appendNumbers` has written.
    fn expectNumbers(self: Pair, count: u32) !void {
        var buffer: [64 * 1024]u8 = undefined;
        var reader = self.far.reader(testing.io, &buffer);
        for (0..count) |i| {
            const number = try reader.interface.takeInt(u32, .little);
            try testing.expectEqual(@as(u32, @intCast(i)), number);
        }
    }
};

fn appendNumbers(outbox: *Outbox, start: u32, end: u32, len_max: ?u64) void {
    for (start..end) |i| {
        outbox.append(&std.mem.toBytes(std.mem.nativeToLittle(u32, @intCast(i))), len_max);
        if (i % 1000 == 0) outbox.flush();
    }
    outbox.flush();
}

test "a peer that reads late gets everything in order, and nobody waits for it" {
    const pair = try Pair.open();
    defer pair.far.close(testing.io);
    defer pair.near.destroy();
    // Much more than the sockets hold
    const count = 8 * 1024 * 1024;
    appendNumbers(pair.near, 0, count / 2, null);
    try testing.expect(pair.near.backlogLen() > 0);

    var writing = try testing.io.concurrent(appendNumbers, .{ pair.near, count / 2, count, null });
    defer writing.await(testing.io);
    try pair.expectNumbers(count);
}

test "finish sends the rest" {
    const pair = try Pair.open();
    defer pair.far.close(testing.io);
    defer pair.near.destroy();
    const count = 4 * 1024 * 1024;
    appendNumbers(pair.near, 0, count, null);
    var reading = try testing.io.concurrent(Pair.expectNumbers, .{ pair, count });
    try pair.near.finish();
    try testing.expectEqual(@as(u64, 0), pair.near.backlogLen());
    try reading.await(testing.io);
}

test "a peer that has too much to read is disconnected" {
    const pair = try Pair.open();
    defer pair.far.close(testing.io);
    defer pair.near.destroy();
    var number: u32 = 0;
    while (!pair.near.isBroken()) : (number += 10_000) {
        try testing.expect(number < 64 * 1024 * 1024);
        appendNumbers(pair.near, number, number + 10_000, 1024 * 1024);
    }
    try testing.expectEqual(@as(usize, 0), pair.near.waiting.items.len);
    // The other direction ends as well
    var buffer: [8]u8 = undefined;
    const len = try stream_io.read_some(testing.io, pair.near.stream, &buffer);
    try testing.expectEqual(@as(usize, 0), len);
}

test "an outbox whose peer never reads can be destroyed" {
    const pair = try Pair.open();
    defer pair.far.close(testing.io);
    appendNumbers(pair.near, 0, 8 * 1024 * 1024, null);
    try testing.expect(pair.near.backlogLen() > 0);
    pair.near.destroy();
}
