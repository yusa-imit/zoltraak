//! How much may wait for a client that does not read as fast as the server writes to it: the
//! setting `client-output-buffer-limit`.

const std = @import("std");
const numbers = @import("../utils/numbers.zig");

pub const Limit = struct {
    /// The client is cut off as soon as more bytes than this wait. 0 stands for any number.
    hard: u64 = 0,
    /// The client is cut off when more bytes than this have been waiting for more than `soft_s`
    /// seconds. 0 stands for any number.
    soft: u64 = 0,
    soft_s: u32 = 0,

    pub const none: Limit = .{};

    pub fn isNone(self: Limit) bool {
        return self.hard == 0 and self.soft == 0;
    }

    /// The same limit for what comes on top of `len` bytes.
    pub fn above(self: Limit, len: u64) Limit {
        return .{
            .hard = if (self.hard == 0) 0 else self.hard +| len,
            .soft = if (self.soft == 0) 0 else self.soft +| len,
            .soft_s = self.soft_s,
        };
    }
};

/// The limits of each class of clients.
pub const OutputLimits = struct {
    normal: Limit = .none,
    slave: Limit = .{ .hard = 256 << 20, .soft = 64 << 20, .soft_s = 60 },
    pubsub: Limit = .{ .hard = 32 << 20, .soft = 8 << 20, .soft_s = 60 },

    pub const Error = error{ WrongCount, UnknownClass, InvalidLimit };

    /// Change the classes that `text` names: `<class> <hard> <soft> <soft seconds>` for each.
    pub fn change(self: *OutputLimits, text: []const u8) Error!void {
        var changed = self.*;
        var words = std.mem.tokenizeScalar(u8, text, ' ');
        while (words.next()) |class| {
            const hard = words.next() orelse return error.WrongCount;
            const soft = words.next() orelse return error.WrongCount;
            const soft_s = words.next() orelse return error.WrongCount;
            const limit = changed.find(class) orelse return error.UnknownClass;
            limit.* = .{
                .hard = numbers.parseSize(hard) catch return error.InvalidLimit,
                .soft = numbers.parseSize(soft) catch return error.InvalidLimit,
                .soft_s = numbers.parseInt(u31, soft_s) catch return error.InvalidLimit,
            };
        }
        self.* = changed;
    }

    fn find(self: *OutputLimits, class: []const u8) ?*Limit {
        const names = [_][]const u8{ "normal", "slave", "replica", "pubsub" };
        const limits = [_]*Limit{ &self.normal, &self.slave, &self.slave, &self.pubsub };
        for (names, limits) |name, limit| if (std.ascii.eqlIgnoreCase(class, name)) return limit;
        return null;
    }

    /// The text of the setting.
    pub fn format(self: OutputLimits, writer: *std.Io.Writer) !void {
        const names = [_][]const u8{ "normal", "slave", "pubsub" };
        for (names, [_]Limit{ self.normal, self.slave, self.pubsub }, 0..) |name, limit, i| {
            if (i > 0) try writer.writeByte(' ');
            try writer.print("{s} {d} {d} {d}", .{ name, limit.hard, limit.soft, limit.soft_s });
        }
    }
};

test "the setting changes the classes that it names" {
    var limits: OutputLimits = .{};
    var buffer: [128]u8 = undefined;
    const default = "normal 0 0 0 slave 268435456 67108864 60 pubsub 33554432 8388608 60";
    try std.testing.expectEqualStrings(default, try std.fmt.bufPrint(&buffer, "{f}", .{limits}));

    try limits.change("replica 1gb 2 3 PubSub 1mb 1k 1");
    const changed = "normal 0 0 0 slave 1073741824 2 3 pubsub 1048576 1000 1";
    try std.testing.expectEqualStrings(changed, try std.fmt.bufPrint(&buffer, "{f}", .{limits}));
    try limits.change("");

    try std.testing.expectError(error.WrongCount, limits.change("normal 5 5 5 pubsub 1 2"));
    try std.testing.expectError(error.UnknownClass, limits.change("normal 5 5 5 master 1 2 3"));
    try std.testing.expectError(error.InvalidLimit, limits.change("normal 5 5 5 pubsub a 2 3"));
    try std.testing.expectError(error.InvalidLimit, limits.change("normal 1 1 -1"));
    try std.testing.expectEqualStrings(changed, try std.fmt.bufPrint(&buffer, "{f}", .{limits}));
}
