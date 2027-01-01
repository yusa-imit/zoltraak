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

    /// A line of RESP with a number, such as `:5`. `value` is an integer of up to 64 bits.
    pub fn writeNumber(self: ListWriter, kind: u8, value: anytype) Allocator.Error!void {
        // From its end to its start
        var line = "?-9223372036854775808\r\n".*;
        var start: usize = line.len - 2;
        var rest: u64 = @abs(value);
        while (true) {
            start -= 1;
            line[start] = '0' + @as(u8, @intCast(rest % 10));
            rest /= 10;
            if (rest == 0) break;
        }
        for ([_]u8{ '-', kind }, [_]bool{ value < 0, true }) |byte, is_there| if (is_there) {
            start -= 1;
            line[start] = byte;
        };
        try self.list.appendSlice(self.gpa, line[start..]);
    }

    /// A text as RESP has it, with its length before it.
    pub fn writeText(self: ListWriter, text: []const u8) Allocator.Error!void {
        try self.writeNumber('$', text.len);
        try self.list.ensureUnusedCapacity(self.gpa, text.len + 2);
        self.list.appendSliceAssumeCapacity(text);
        self.list.appendSliceAssumeCapacity("\r\n");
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

test "numbers and texts of RESP" {
    const gpa = std.testing.allocator;
    var list: std.ArrayList(u8) = .empty;
    defer list.deinit(gpa);
    const writer: ListWriter = .init(&list, gpa);
    try writer.writeNumber('*', 0);
    try writer.writeNumber(':', @as(i64, std.math.minInt(i64)));
    try writer.writeNumber(':', @as(u64, std.math.maxInt(u64)));
    try writer.writeText("");
    try writer.writeText("a\r\nbcdefghi");
    try std.testing.expectEqualStrings("*0\r\n:-9223372036854775808\r\n" ++
        ":18446744073709551615\r\n$0\r\n\r\n$11\r\na\r\nbcdefghi\r\n", list.items);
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
