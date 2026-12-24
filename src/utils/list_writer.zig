//! Writer over a `std.ArrayList(u8)` that appends straight to the list.
//!
//! Unlike `std.Io.Writer.Allocating` it has no buffer of its own: `list.items` is current after
//! every call, so reply builders can mix writer calls with direct appends and never flush.
//!
//! Allocation: grows the list with `gpa`; nothing else is retained.

const std = @import("std");
const Allocator = std.mem.Allocator;

pub const ListWriter = struct {
    list: *std.ArrayList(u8),
    gpa: Allocator,

    pub fn init(list: *std.ArrayList(u8), gpa: Allocator) ListWriter {
        return .{ .list = list, .gpa = gpa };
    }

    pub fn writeAll(self: ListWriter, bytes: []const u8) Allocator.Error!void {
        try self.list.appendSlice(self.gpa, bytes);
    }

    pub fn writeByte(self: ListWriter, byte: u8) Allocator.Error!void {
        try self.list.append(self.gpa, byte);
    }

    pub fn writeByteNTimes(self: ListWriter, byte: u8, count: u64) Allocator.Error!void {
        try self.list.appendNTimes(self.gpa, byte, @intCast(count));
    }

    pub fn writeInt(
        self: ListWriter,
        comptime T: type,
        value: T,
        endian: std.builtin.Endian,
    ) Allocator.Error!void {
        var bytes: [@divExact(@typeInfo(T).int.bits, 8)]u8 = undefined;
        std.mem.writeInt(T, &bytes, value, endian);
        try self.list.appendSlice(self.gpa, &bytes);
    }

    pub fn print(self: ListWriter, comptime fmt: []const u8, args: anytype) Allocator.Error!void {
        try self.list.print(self.gpa, fmt, args);
    }
};

test "ListWriter interleaves with direct appends in call order" {
    const gpa = std.testing.allocator;
    var list: std.ArrayList(u8) = .empty;
    defer list.deinit(gpa);

    const writer = ListWriter.init(&list, gpa);
    try writer.writeAll("*2\r\n");
    try list.appendSlice(gpa, "$1\r\na\r\n");
    try writer.print(":{d}", .{@as(u32, 42)});
    try writer.writeByte('\r');
    try writer.writeByteNTimes('\n', 1);
    try std.testing.expectEqualStrings("*2\r\n$1\r\na\r\n:42\r\n", list.items);
}

test "ListWriter.writeInt honours the byte order" {
    const gpa = std.testing.allocator;
    var list: std.ArrayList(u8) = .empty;
    defer list.deinit(gpa);

    const writer = ListWriter.init(&list, gpa);
    try writer.writeInt(u16, 0x1234, .little);
    try writer.writeInt(i32, -2, .big);
    try std.testing.expectEqualSlices(u8, &.{ 0x34, 0x12, 0xff, 0xff, 0xff, 0xfe }, list.items);
}

test "ListWriter reports OutOfMemory from the list allocator" {
    var list: std.ArrayList(u8) = .empty;
    const writer = ListWriter.init(&list, std.testing.failing_allocator);
    try std.testing.expectError(error.OutOfMemory, writer.writeAll("x"));
    try std.testing.expectError(error.OutOfMemory, writer.print("{d}", .{1}));
    try std.testing.expectEqual(@as(usize, 0), list.items.len);
}
