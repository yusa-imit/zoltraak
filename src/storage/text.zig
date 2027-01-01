//! The text that a key has.
//!
//! Most are short: a number, a name, a word that says how something stands. Such a one is in the
//! `Text` itself, and a longer one in a block of its own. It may also be borrowed: from the block
//! of its key (`key_map.Pair`), or for a moment from whoever gives it to a database. No block is
//! so long that its length needs the highest bits, which say what it is.
//!
//! Allocation: with the allocator of its database, which every method takes. To free what is
//! borrowed is up to others.

const std = @import("std");
const assert = std.debug.assert;
const Allocator = std.mem.Allocator;

/// The longest that needs no block.
pub const short_max = @sizeOf(Long) - 1;
const short_mark = 0x80;
const borrowed_mark = 0x40;

const Short = extern struct {
    bytes: [short_max]u8,
    /// With `short_mark`.
    len: u8,
};

const Long = extern struct {
    ptr: [*]u8,
    /// The lowest byte first on every machine, so that the last one is the highest. That can have
    /// `borrowed_mark`.
    len_little: usize,
};

pub const Text = extern union {
    short: Short,
    long: Long,

    pub const empty: Text = .{ .short = .{ .bytes = undefined, .len = short_mark } };

    /// With a copy of `source`.
    pub fn init(gpa: Allocator, source: []const u8) Allocator.Error!Text {
        var text: Text = try .alloc(gpa, source.len);
        @memcpy(text.bytesToChange(), source);
        return text;
    }

    /// The caller has to fill it.
    pub fn alloc(gpa: Allocator, len: usize) Allocator.Error!Text {
        if (len > short_max) return .withBlock(try gpa.alloc(u8, len));
        var text: Text = .empty;
        text.short.len |= @intCast(len);
        return text;
    }

    fn withBlock(block: []u8) Text {
        assert(block.len > short_max);
        const text: Text = .{ .long = .{
            .ptr = block.ptr,
            .len_little = std.mem.nativeToLittle(usize, block.len),
        } };
        assert(text.hasBlock());
        return text;
    }

    /// Without a copy of `source`, unless that is short. It must stay as it is meanwhile.
    pub fn borrow(source: []const u8) Text {
        if (source.len <= short_max) {
            return init(undefined, source) catch unreachable; // proof: a short one needs no memory
        }
        var text: Text = .withBlock(@constCast(source));
        text.short.len |= borrowed_mark;
        return text;
    }

    pub fn deinit(self: *Text, gpa: Allocator) void {
        if (self.hasBlock()) gpa.free(self.bytesToChange());
        self.* = undefined;
    }

    pub fn isShort(self: *const Text) bool {
        return self.short.len & short_mark != 0;
    }

    /// Whether it has one of its own.
    pub fn hasBlock(self: *const Text) bool {
        return self.short.len & (short_mark | borrowed_mark) == 0;
    }

    /// Good until the text changes or moves, because a short one has them in itself.
    pub fn bytes(self: *const Text) []const u8 {
        return @constCast(self).bytesToChange();
    }

    /// The same for whoever writes into it, which has to be the one that it is borrowed from.
    pub fn bytesToChange(self: *Text) []u8 {
        if (self.isShort()) return self.short.bytes[0 .. self.short.len & ~@as(u8, short_mark)];
        var long_part = self.long;
        std.mem.asBytes(&long_part.len_little)[@sizeOf(usize) - 1] &= ~@as(u8, borrowed_mark);
        return long_part.ptr[0..std.mem.littleToNative(usize, long_part.len_little)];
    }

    /// How long its block is, or 0 if it has none.
    pub fn blockSize(self: *const Text) usize {
        return if (self.hasBlock()) self.bytes().len else 0;
    }

    /// Give it a copy of `source`, which is no part of it. After an error it is as it was.
    pub fn replace(self: *Text, gpa: Allocator, source: []const u8) Allocator.Error!void {
        if (self.bytes().len != source.len) {
            const other: Text = try .alloc(gpa, source.len);
            self.deinit(gpa);
            self.* = other;
        }
        @memcpy(self.bytesToChange(), source);
    }

    /// Make it longer, with zeros at the end, or shorter. After an error it is as it was.
    pub fn resize(self: *Text, gpa: Allocator, len: usize) Allocator.Error!void {
        const old = self.bytesToChange();
        if (self.hasBlock() and len > short_max) {
            self.* = .withBlock(try gpa.realloc(old, len));
        } else {
            var other: Text = try .alloc(gpa, len);
            const kept = @min(old.len, len);
            @memcpy(other.bytesToChange()[0..kept], old[0..kept]);
            self.deinit(gpa);
            self.* = other;
        }
        if (len > old.len) @memset(self.bytesToChange()[old.len..], 0);
    }
};

fn checkText(gpa: Allocator, random: std.Random) !void {
    var buffer: [64]u8 = undefined;
    var model: std.ArrayList(u8) = .initBuffer(&buffer);
    var text: Text = .empty;
    defer text.deinit(gpa);
    for (0..200) |_| {
        const len = random.uintAtMost(usize, if (random.boolean()) 17 else buffer.len);
        switch (random.uintLessThan(u32, 4)) {
            0 => {
                var source: [buffer.len]u8 = undefined;
                random.bytes(source[0..len]);
                try text.replace(gpa, source[0..len]);
                model.items.len = len;
                @memcpy(model.items, source[0..len]);
            },
            1 => {
                try text.resize(gpa, len);
                const len_before = model.items.len;
                model.items.len = len;
                if (len > len_before) @memset(model.items[len_before..], 0);
            },
            2 => {
                const copy: Text = try .init(gpa, model.items);
                text.deinit(gpa);
                text = copy;
            },
            else => if (model.items.len > 0) {
                const place = random.uintLessThan(usize, model.items.len);
                text.bytesToChange()[place] +%= 1;
                model.items[place] +%= 1;
            },
        }
        try std.testing.expectEqualStrings(model.items, text.bytes());
    }
}

test "a text is what was put into it, short or long" {
    var random: std.Random.DefaultPrng = .init(std.testing.random_seed);
    for (0..50) |_| try checkText(std.testing.allocator, random.random());
}

test "a short text needs no memory but its own, and none for changes that leave it short" {
    var failing: std.testing.FailingAllocator = .init(std.testing.allocator, .{ .fail_index = 0 });
    const gpa = failing.allocator();
    var text: Text = try .init(gpa, "fifteen letters");
    defer text.deinit(gpa);
    try text.replace(gpa, "1");
    try text.resize(gpa, short_max);
    const zeros: [14]u8 = @splat(0);
    try std.testing.expectEqualStrings("1" ++ zeros, text.bytes());
    try std.testing.expectEqual(0, text.blockSize());
    try std.testing.expectError(error.OutOfMemory, text.resize(gpa, short_max + 1));
}

test "what is borrowed is not freed, and a change that needs more takes a block" {
    const gpa = std.testing.allocator;
    var place = "a text that is not short".*;
    var text: Text = .borrow(&place);
    try std.testing.expectEqual(&place, text.bytes().ptr);
    try std.testing.expect(!text.isShort() and !text.hasBlock());
    try text.replace(gpa, "a text that is not long.");
    try std.testing.expectEqualStrings("a text that is not long.", &place);
    try text.resize(gpa, place.len + 1);
    try std.testing.expectEqualStrings("a text that is not long.\x00", text.bytes());
    try std.testing.expect(text.hasBlock());
    text.deinit(gpa);
    text = .borrow(&place);
    text.deinit(gpa);
    text = .borrow("short");
    try std.testing.expect(text.isShort());
}

test "a text stays as it was when there is no memory for another length" {
    const words = [_][]const u8{ "", "short", "one that is longer than a few bytes" };
    for (words) |before| for (words) |after| {
        const gpa = std.testing.allocator;
        var text: Text = try .init(gpa, before);
        defer text.deinit(gpa);
        var failing: std.testing.FailingAllocator = .init(gpa, .{ .fail_index = 0 });
        text.replace(failing.allocator(), after) catch {
            try std.testing.expectEqualStrings(before, text.bytes());
            continue;
        };
        try std.testing.expectEqualStrings(after, text.bytes());
    };
}
