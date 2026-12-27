//! The replies to the commands that a client has run in one turn, until what these have changed is
//! in the log. Only then does the client get them, all at once.
//!
//! Allocation: the replies. A client that has nothing on the way keeps little of it.

const std = @import("std");

const Allocator = std.mem.Allocator;

/// Memory that is kept from one batch to the next.
const bytes_kept_max = 16 * 1024;

pub const ReplyBatch = struct {
    gpa: Allocator,
    bytes: std.ArrayList(u8) = .empty,
    /// The replies to commands that have changed data, in their order.
    changes: std.ArrayList(Place) = .empty,
    /// How many commands have run since the last `clear`.
    count: u32 = 0,

    /// Where a reply is in `bytes`.
    const Place = struct { start: usize, end: usize };

    pub fn init(gpa: Allocator) ReplyBatch {
        return .{ .gpa = gpa };
    }

    pub fn deinit(self: *ReplyBatch) void {
        self.bytes.deinit(self.gpa);
        self.changes.deinit(self.gpa);
    }

    /// A command has run. Its reply is empty if the client wants none.
    pub fn add(self: *ReplyBatch, reply: []const u8, has_changed: bool) Allocator.Error!void {
        self.count += 1;
        const start = self.bytes.items.len;
        if (has_changed) try self.changes.ensureUnusedCapacity(self.gpa, 1);
        try self.bytes.appendSlice(self.gpa, reply);
        if (!has_changed or reply.len == 0) return;
        self.changes.appendAssumeCapacity(.{ .start = start, .end = start + reply.len });
    }

    /// Put `message` in the place of every reply to a command that has changed data.
    pub fn refuseChanges(self: *ReplyBatch, message: []const u8) Allocator.Error!void {
        var bytes: std.ArrayList(u8) = .empty;
        errdefer bytes.deinit(self.gpa);
        try bytes.ensureTotalCapacityPrecise(
            self.gpa,
            self.bytes.items.len + self.changes.items.len * message.len,
        );
        var end: usize = 0;
        for (self.changes.items) |place| {
            bytes.appendSliceAssumeCapacity(self.bytes.items[end..place.start]);
            bytes.appendSliceAssumeCapacity(message);
            end = place.end;
        }
        bytes.appendSliceAssumeCapacity(self.bytes.items[end..]);
        self.bytes.deinit(self.gpa);
        self.bytes = bytes;
        self.changes.clearRetainingCapacity();
    }

    pub fn clear(self: *ReplyBatch) void {
        self.count = 0;
        clearList(u8, &self.bytes, self.gpa);
        clearList(Place, &self.changes, self.gpa);
    }

    fn clearList(comptime T: type, list: *std.ArrayList(T), gpa: Allocator) void {
        if (list.capacity * @sizeOf(T) > bytes_kept_max) {
            list.clearAndFree(gpa);
        } else {
            list.clearRetainingCapacity();
        }
    }
};

const testing = std.testing;

test "only the replies to changes are replaced" {
    var batch: ReplyBatch = .init(testing.allocator);
    defer batch.deinit();
    try batch.add("$1\r\na\r\n", false);
    try batch.add("+OK\r\n", true);
    try batch.add("", true);
    try batch.add(":1\r\n", true);
    try batch.add("$-1\r\n", false);
    try testing.expectEqual(@as(u32, 5), batch.count);
    try testing.expectEqualStrings("$1\r\na\r\n+OK\r\n:1\r\n$-1\r\n", batch.bytes.items);

    try batch.refuseChanges("-NO\r\n");
    try testing.expectEqualStrings("$1\r\na\r\n-NO\r\n-NO\r\n$-1\r\n", batch.bytes.items);
}

test "a batch starts anew and keeps little memory" {
    var batch: ReplyBatch = .init(testing.allocator);
    defer batch.deinit();
    for (0..10_000) |_| try batch.add("+OK\r\n", true);
    batch.clear();
    try testing.expectEqual(@as(usize, 0), batch.bytes.capacity);
    try testing.expectEqual(@as(usize, 0), batch.changes.capacity);
    try testing.expectEqual(@as(u32, 0), batch.count);

    try batch.add("+PONG\r\n", false);
    try batch.refuseChanges("-NO\r\n");
    try testing.expectEqualStrings("+PONG\r\n", batch.bytes.items);
}
