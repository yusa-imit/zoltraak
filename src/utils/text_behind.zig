//! A thing and a text in one block of memory, which takes less of it than two blocks, and needs
//! no pointer from one to the other. The thing has a field `len` for the length of the text.

const std = @import("std");

const Allocator = std.mem.Allocator;

pub fn create(gpa: Allocator, thing: anytype, text: []const u8) Allocator.Error!*@TypeOf(thing) {
    const T = @TypeOf(thing);
    const len = std.math.cast(u32, text.len) orelse return error.OutOfMemory;
    const block = try gpa.alignedAlloc(u8, .of(T), @sizeOf(T) + text.len);
    const created: *T = @ptrCast(block);
    created.* = thing;
    created.len = len;
    @memcpy(block[@sizeOf(T)..], text);
    return created;
}

pub fn destroy(gpa: Allocator, thing: anytype) void {
    const T = @typeInfo(@TypeOf(thing)).pointer.child;
    const block: [*]align(@alignOf(T)) const u8 = @ptrCast(thing);
    gpa.free(block[0 .. @sizeOf(T) + @as(usize, thing.len)]);
}

/// The text behind a thing that `create` has made.
pub fn of(thing: anytype) []const u8 {
    const block: [*]const u8 = @ptrCast(thing);
    return block[@sizeOf(@TypeOf(thing.*))..][0..thing.len];
}

test "a thing has its text, whatever its length" {
    const gpa = std.testing.allocator;
    const Thing = struct { number: u16, len: u32 = 0 };
    var text: [300]u8 = undefined;
    for (&text, 0..) |*byte, i| byte.* = @truncate(i);
    for ([_]usize{ 0, 1, 3, 4, 7, 255, 300 }) |len| {
        const thing = try create(gpa, Thing{ .number = 7 }, text[0..len]);
        defer destroy(gpa, thing);
        thing.number += 1;
        try std.testing.expectEqual(8, thing.number);
        try std.testing.expectEqualStrings(text[0..len], of(thing));
    }
}
