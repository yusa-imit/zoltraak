//! The reply to a command, written value by value.
//!
//! What an array, a set or a map says is only how many values follow. They are written after it
//! like any other value, so whoever writes the length has to write that many.
//!
//! Allocation: the bytes are allocated with `gpa`, and belong to whoever takes them.

const std = @import("std");
const numbers = @import("../utils/numbers.zig");

const Allocator = std.mem.Allocator;

pub const Reply = struct {
    gpa: Allocator,
    /// Whether the client speaks RESP3, which knows more kinds of values.
    is_resp3: bool,
    bytes: std.ArrayList(u8) = .empty,

    pub fn deinit(self: *Reply) void {
        self.bytes.deinit(self.gpa);
    }

    pub fn take(self: *Reply) Allocator.Error![]const u8 {
        return self.bytes.toOwnedSlice(self.gpa);
    }

    /// Forget what is there and answer with an error, which is always one line.
    pub fn refuse(self: *Reply, message: []const u8) Allocator.Error!void {
        self.bytes.clearRetainingCapacity();
        try self.bytes.print(self.gpa, "-{s}\r\n", .{message});
        for (self.bytes.items[0 .. self.bytes.items.len - 2]) |*byte| {
            if (byte.* == '\r' or byte.* == '\n') byte.* = ' ';
        }
    }

    pub fn ok(self: *Reply) Allocator.Error!void {
        try self.word("OK");
    }

    /// A word that the server itself has chosen.
    pub fn word(self: *Reply, value: []const u8) Allocator.Error!void {
        try self.bytes.print(self.gpa, "+{s}\r\n", .{value});
    }

    /// An integer of any type that fits into 64 bits.
    pub fn integer(self: *Reply, value: anytype) Allocator.Error!void {
        try self.bytes.print(self.gpa, ":{d}\r\n", .{value});
    }

    /// 1 or 0.
    pub fn yes(self: *Reply, value: bool) Allocator.Error!void {
        try self.integer(@intFromBool(value));
    }

    /// Whether something is so, for which RESP2 has only 1 and 0.
    pub fn boolean(self: *Reply, value: bool) Allocator.Error!void {
        if (!self.is_resp3) return self.yes(value);
        try self.bytes.appendSlice(self.gpa, if (value) "#t\r\n" else "#f\r\n");
    }

    pub fn text(self: *Reply, value: []const u8) Allocator.Error!void {
        try self.bytes.print(self.gpa, "${d}\r\n", .{value.len});
        try self.bytes.appendSlice(self.gpa, value);
        try self.bytes.appendSlice(self.gpa, "\r\n");
    }

    /// A text for people to read as it is.
    pub fn verbatim(self: *Reply, value: []const u8) Allocator.Error!void {
        if (!self.is_resp3) return self.text(value);
        try self.bytes.print(self.gpa, "={d}\r\ntxt:{s}\r\n", .{ value.len + "txt:".len, value });
    }

    pub fn double(self: *Reply, value: f64) Allocator.Error!void {
        var buffer: [numbers.double_text_max]u8 = undefined;
        const digits = numbers.formatDouble(&buffer, value);
        if (!self.is_resp3) return self.text(digits);
        try self.bytes.print(self.gpa, ",{s}\r\n", .{digits});
    }

    /// A number with up to 17 digits after the point.
    pub fn longDouble(self: *Reply, value: numbers.LongFloat) Allocator.Error!void {
        var buffer: [numbers.long_text_max]u8 = undefined;
        const digits = numbers.formatLong(&buffer, value);
        if (!self.is_resp3) return self.text(digits);
        try self.bytes.print(self.gpa, ",{s}\r\n", .{digits});
    }

    /// There is no value, where there could be a text.
    pub fn nothing(self: *Reply) Allocator.Error!void {
        try self.bytes.appendSlice(self.gpa, if (self.is_resp3) "_\r\n" else "$-1\r\n");
    }

    /// There is no value, where there could be an array.
    pub fn noArray(self: *Reply) Allocator.Error!void {
        try self.bytes.appendSlice(self.gpa, if (self.is_resp3) "_\r\n" else "*-1\r\n");
    }

    pub fn array(self: *Reply, len: u64) Allocator.Error!void {
        try self.bytes.print(self.gpa, "*{d}\r\n", .{len});
    }

    /// An array that the client has not asked for with a command, or that says it listens now.
    pub fn push(self: *Reply, len: u64) Allocator.Error!void {
        const kind: u8 = if (self.is_resp3) '>' else '*';
        try self.bytes.print(self.gpa, "{c}{d}\r\n", .{ kind, len });
    }

    pub fn set(self: *Reply, len: u64) Allocator.Error!void {
        const kind: u8 = if (self.is_resp3) '~' else '*';
        try self.bytes.print(self.gpa, "{c}{d}\r\n", .{ kind, len });
    }

    /// Twice as many values follow: a name and its value in turn.
    pub fn map(self: *Reply, len: u64) Allocator.Error!void {
        if (self.is_resp3) return self.bytes.print(self.gpa, "%{d}\r\n", .{len});
        try self.array(2 * len);
    }

    /// What has the form of a reply already.
    pub fn raw(self: *Reply, bytes: []const u8) Allocator.Error!void {
        try self.bytes.appendSlice(self.gpa, bytes);
    }

    pub fn texts(self: *Reply, values: []const []const u8) Allocator.Error!void {
        for (values) |value| try self.text(value);
    }
};

const testing = std.testing;

test "the two protocols have different words for the same" {
    for ([_][]const u8{
        "+OK\r\n:-5\r\n:1\r\n$4\r\na\r\nb\r\n$3\r\n1.5\r\n$-1\r\n*-1\r\n*1\r\n*1\r\n*2\r\n*2\r\n",
        "+OK\r\n:-5\r\n:1\r\n$4\r\na\r\nb\r\n,1.5\r\n_\r\n_\r\n*1\r\n>1\r\n~2\r\n%1\r\n",
    }, [_]bool{ false, true }) |bytes_expected, is_resp3| {
        var reply: Reply = .{ .gpa = testing.allocator, .is_resp3 = is_resp3 };
        defer reply.deinit();
        try reply.ok();
        try reply.integer(@as(i64, -5));
        try reply.yes(true);
        try reply.text("a\r\nb");
        try reply.double(1.5);
        try reply.nothing();
        try reply.noArray();
        try reply.array(1);
        try reply.push(1);
        try reply.set(2);
        try reply.map(1);
        try testing.expectEqualStrings(bytes_expected, reply.bytes.items);
        try reply.refuse("ERR no");
        const bytes = try reply.take();
        defer testing.allocator.free(bytes);
        try testing.expectEqualStrings("-ERR no\r\n", bytes);
    }
}
