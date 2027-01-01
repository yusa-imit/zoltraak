//! The text that a key has.
//!
//! Allocation: with the allocator of its database, which every method takes.

const std = @import("std");
const Allocator = std.mem.Allocator;

pub const Text = struct {
    content: []u8,

    pub const empty: Text = .{ .content = &.{} };

    /// With a copy of `source`.
    pub fn init(gpa: Allocator, source: []const u8) Allocator.Error!Text {
        var text: Text = try .alloc(gpa, source.len);
        @memcpy(text.bytesToChange(), source);
        return text;
    }

    /// The caller has to fill it.
    pub fn alloc(gpa: Allocator, len: usize) Allocator.Error!Text {
        return .{ .content = try gpa.alloc(u8, len) };
    }

    pub fn deinit(self: *Text, gpa: Allocator) void {
        gpa.free(self.content);
        self.* = undefined;
    }

    /// Good until the text changes.
    pub fn bytes(self: *const Text) []const u8 {
        return self.content;
    }

    /// The same for whoever writes into it.
    pub fn bytesToChange(self: *Text) []u8 {
        return self.content;
    }

    /// Give it a copy of `source`, which is no part of it. After an error it is as it was.
    pub fn replace(self: *Text, gpa: Allocator, source: []const u8) Allocator.Error!void {
        if (self.content.len != source.len) {
            const content = try gpa.alloc(u8, source.len);
            gpa.free(self.content);
            self.content = content;
        }
        @memcpy(self.content, source);
    }

    /// Make it longer, with zeros at the end, or shorter.
    pub fn resize(self: *Text, gpa: Allocator, len: usize) Allocator.Error!void {
        const len_before = self.content.len;
        self.content = try gpa.realloc(self.content, len);
        if (len > len_before) @memset(self.content[len_before..], 0);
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
