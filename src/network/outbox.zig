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
const clock = @import("../utils/clock.zig");
const stream_io = @import("stream_io.zig");
const Flow = @import("traffic.zig").Flow;
const Limit = @import("output_limits.zig").Limit;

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
    /// Since when more has been waiting than the soft limit allows.
    over_since_ms: ?i64 = null,
    /// Nothing goes to the peer until `release`: it may not know yet what is in `waiting`.
    held: bool = false,
    /// Where what goes to the peer is counted.
    flow: ?*Flow = null,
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

    /// Put `bytes` after all that has to be sent. `flush` sends it. If more is waiting then than
    /// `limit` allows, the peer is cut off: it does not read as fast as others write to it, and
    /// must not miss a part.
    pub fn append(self: *Outbox, bytes: []const u8, limit: Limit) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.appendLocked(bytes, limit);
    }

    fn appendLocked(self: *Outbox, bytes: []const u8, limit: Limit) void {
        if (self.broken) return;
        // The peer has read what was too much. Nobody may have looked since.
        if (self.backlog() <= limit.soft) self.over_since_ms = null;
        if (!limit.isNone() and self.exceeds(limit, self.backlog() + bytes.len)) {
            return self.breakOff();
        }
        self.waiting.appendSlice(self.gpa, bytes) catch {
            std.log.warn("Disconnected a peer: no memory for what it has to get", .{});
            self.breakOff();
        };
    }

    /// `hold`, and then `append` without a limit. Returns where the bytes begin, for `replaceHeld`.
    pub fn appendHeld(self: *Outbox, bytes: []const u8) usize {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.held = true;
        // Nobody sends anything now, so until `release` more can only come behind these bytes
        const start = self.waiting.items.len;
        self.appendLocked(bytes, .none);
        return start;
    }

    /// Put `bytes` in the place of those that `appendHeld` has put at `start`, before `release`.
    pub fn replaceHeld(self: *Outbox, start: usize, len: usize, bytes: []const u8) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (self.broken) return;
        assert(self.held);
        self.waiting.replaceRange(self.gpa, start, len, bytes) catch self.breakOff();
    }

    /// Count what goes to the peer from now on.
    pub fn countIn(self: *Outbox, flow: *Flow) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.flow = flow;
    }

    /// Keep back what follows, and what has not been sent, until `release`.
    pub fn hold(self: *Outbox) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.held = true;
    }

    pub fn release(self: *Outbox) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.held = false;
    }

    /// `hold`, and take out what nobody has begun to send. The caller puts something behind it,
    /// which may take long, and gives it back. What others add meanwhile has to follow it.
    pub fn takeHeld(self: *Outbox) std.ArrayList(u8) {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.held = true;
        var bytes = self.waiting;
        const rest_len = bytes.items.len - self.sent;
        std.mem.copyForwards(u8, bytes.items[0..rest_len], bytes.items[self.sent..]);
        bytes.shrinkRetainingCapacity(rest_len);
        self.waiting = .empty;
        self.sent = 0;
        return bytes;
    }

    /// Put `bytes` before all that has come since `takeHeld`, and `release`. They have their memory
    /// from `gpa`, and are empty after that.
    pub fn giveBack(self: *Outbox, bytes: *std.ArrayList(u8)) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        assert(self.held and self.sent == 0);
        self.held = false;
        defer bytes.clearAndFree(self.gpa);
        if (self.broken) return;
        bytes.appendSlice(self.gpa, self.waiting.items) catch return self.breakOff();
        std.mem.swap(std.ArrayList(u8), &self.waiting, bytes);
    }

    /// Send what the socket takes now and leave the rest to the sending task.
    pub fn flush(self: *Outbox) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (self.broken or self.sending or self.held or self.waiting.items.len == 0) return;

        const rest = self.waiting.items[self.sent..];
        const len = stream_io.write_ready(self.stream, rest) catch return self.breakOff();
        self.sent += len;
        if (self.flow) |flow| flow.add(len);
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

    /// Cut the peer off if more is waiting than `limit` allows.
    pub fn enforce(self: *Outbox, limit: Limit) void {
        if (limit.isNone()) return;
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (!self.broken and self.exceeds(limit, self.backlog())) self.breakOff();
    }

    fn exceeds(self: *Outbox, limit: Limit, len: u64) bool {
        const is_over = limit.soft > 0 and len > limit.soft;
        const now_ms = if (is_over) clock.awake_ms(self.io) else 0;
        self.over_since_ms = if (is_over) self.over_since_ms orelse now_ms else null;
        const is_late = is_over and now_ms - self.over_since_ms.? > @as(i64, limit.soft_s) * 1000;
        if (!is_late and (limit.hard == 0 or len <= limit.hard)) return false;
        std.log.warn("Disconnected a peer that has not read {d} bytes", .{self.backlog()});
        return true;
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

    /// Take nothing more from the peer. What there is for it still goes out.
    pub fn stopReading(self: *Outbox) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (self.broken) return;
        // Wakes the task that reads from the peer
        const protection = self.io.swapCancelProtection(.blocked);
        defer _ = self.io.swapCancelProtection(protection);
        self.stream.shutdown(self.io, .recv) catch {};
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
        self.over_since_ms = null;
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
    /// already. If nothing is waiting or it may not go, the sending task has to end.
    fn takeBatch(self: *Outbox, batch: *std.ArrayList(u8)) ?usize {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        batch.clearRetainingCapacity();
        const start = self.sent;
        self.taken = 0;
        if (self.waiting.items.len == start or self.broken or self.held) {
            self.sending = false;
            return null;
        }
        self.taken = self.waiting.items.len - start;
        // The peer may ask how much it was as soon as it has all
        if (self.flow) |flow| flow.add(self.taken);
        self.sent = 0;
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

fn appendNumbers(outbox: *Outbox, start: u32, end: u32, limit: Limit) void {
    for (start..end) |i| {
        outbox.append(&std.mem.toBytes(std.mem.nativeToLittle(u32, @intCast(i))), limit);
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
    appendNumbers(pair.near, 0, count / 2, .none);
    try testing.expect(pair.near.backlogLen() > 0);

    var writing = try testing.io.concurrent(appendNumbers, .{ pair.near, count / 2, count, .none });
    defer writing.await(testing.io);
    try pair.expectNumbers(count);
}

test "a peer that may say nothing more still gets what there is for it" {
    const pair = try Pair.open();
    defer pair.far.close(testing.io);
    defer pair.near.destroy();
    var reading = try testing.io.concurrent(countBytes, .{pair.near.stream});
    defer _ = reading.cancel(testing.io) catch 0;
    pair.near.stopReading();
    try testing.expectEqual(0, try reading.await(testing.io));
    appendNumbers(pair.near, 0, 1000, .none);
    try testing.expect(!pair.near.isBroken());
    try pair.expectNumbers(1000);
}

fn countBytes(stream: Stream) !usize {
    var buffer: [16]u8 = undefined;
    return stream_io.read_some(testing.io, stream, &buffer);
}

test "what takes long to make goes before all that has come since" {
    const pair = try Pair.open();
    defer pair.far.close(testing.io);
    defer pair.near.destroy();
    // More than the sockets hold, so that some of it has been sent
    const count = 6 * 1024 * 1024;
    appendNumbers(pair.near, 0, count / 3, .none);
    var bytes = pair.near.takeHeld();
    var writing = try testing.io.concurrent(appendNumbers, .{
        pair.near, 2 * count / 3, count, .none,
    });
    for (count / 3..2 * count / 3) |i| {
        const number = std.mem.nativeToLittle(u32, @intCast(i));
        try bytes.appendSlice(testing.allocator, std.mem.asBytes(&number));
    }
    pair.near.giveBack(&bytes);
    try testing.expectEqual(0, bytes.capacity);
    writing.await(testing.io);
    pair.near.flush();
    try pair.expectNumbers(count);

    bytes = pair.near.takeHeld();
    try bytes.appendSlice(testing.allocator, "never read");
    pair.near.disconnect();
    pair.near.giveBack(&bytes);
    try testing.expectEqual(0, bytes.capacity);
}

test "finish sends the rest" {
    const pair = try Pair.open();
    defer pair.far.close(testing.io);
    defer pair.near.destroy();
    const count = 4 * 1024 * 1024;
    appendNumbers(pair.near, 0, count, .none);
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
        appendNumbers(pair.near, number, number + 10_000, .{ .hard = 1024 * 1024 });
    }
    try testing.expectEqual(@as(usize, 0), pair.near.waiting.items.len);
    // The other direction ends as well
    var buffer: [8]u8 = undefined;
    const len = try stream_io.read_some(testing.io, pair.near.stream, &buffer);
    try testing.expectEqual(@as(usize, 0), len);
}

test "a peer that has much to read for too long is disconnected" {
    const io = testing.io;
    const pair = try Pair.open();
    defer pair.far.close(io);
    defer pair.near.destroy();
    const limit: Limit = .{ .soft = 1, .soft_s = 1 };
    // Much more than the sockets hold
    const bytes = try testing.allocator.alloc(u8, 32 * 1024 * 1024);
    defer testing.allocator.free(bytes);
    @memset(bytes, 'x');

    // The peer reads late, but it reads everything
    pair.near.append(bytes, limit);
    pair.near.flush();
    try io.sleep(.fromMilliseconds(1100), .awake);
    var reading = try io.concurrent(skip, .{ pair.far, bytes.len });
    try pair.near.finish();
    try reading.await(io);
    try testing.expect(!pair.near.isBroken());

    // So the time counts anew
    const start_ms = clock.awake_ms(io);
    pair.near.append(bytes, limit);
    while (!pair.near.isBroken()) {
        try testing.expect(clock.awake_ms(io) - start_ms < 60_000);
        try io.sleep(.fromMilliseconds(10), .awake);
        pair.near.enforce(limit);
    }
    try testing.expect(clock.awake_ms(io) - start_ms >= 1000);
}

fn skip(stream: Stream, len: usize) !void {
    var buffer: [64 * 1024]u8 = undefined;
    var reader = stream.reader(testing.io, &buffer);
    try reader.interface.discardAll(len);
}

test "an outbox whose peer never reads can be destroyed" {
    const pair = try Pair.open();
    defer pair.far.close(testing.io);
    appendNumbers(pair.near, 0, 8 * 1024 * 1024, .none);
    try testing.expect(pair.near.backlogLen() > 0);
    pair.near.destroy();
}
