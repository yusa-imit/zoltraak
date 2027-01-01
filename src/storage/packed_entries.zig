//! A few entries of short texts, all of them in one block of memory.
//!
//! An allocator needs about 16 bytes more for each block, and a list or a map of texts has to say
//! where each of them is. Here that takes two or three bytes. But what comes or goes moves all
//! that is behind it. So there is a limit to what one of these can hold.
//!
//! An entry is as quick to find by its name as in a map: each name has a tag, which is a byte of
//! its hash, and the processor compares many tags at once.
//!
//! Allocation: the allocator is the same in all calls.

const std = @import("std");
const assert = std.debug.assert;
const SmallBlock = @import("small_block.zig").SmallBlock;

const Allocator = std.mem.Allocator;

/// What is in the block, in this order:
///
/// 1. how large it is, and how many entries there are, two bytes each
/// 2. the texts, those of an entry one after another
/// 3. nothing
/// 4. for each text, where it ends. It begins where the one before it ends.
/// 5. a tag for each entry
///
/// An entry has `width` texts. If they are named, the first one is the name, and there are tags.
pub fn PackedEntries(comptime width: usize, comptime kind: enum { named, unnamed }) type {
    const tag_len = @intFromBool(kind == .named);
    return struct {
        block: SmallBlock = .empty,

        const Packed = @This();

        pub const Entry = [width][]const u8;
        pub const empty: Packed = .{};

        /// To move so many bytes takes less time than to come upon memory that is not in a cache.
        pub const size_max = 4096;

        const head_len = SmallBlock.head_len + 2;
        /// How many bytes of the last two parts belong to an entry.
        const index_len = 2 * width + tag_len;

        pub fn deinit(self: *Packed, gpa: Allocator) void {
            self.block.deinit(gpa);
            self.* = undefined;
        }

        pub fn clone(self: *const Packed, gpa: Allocator) Allocator.Error!Packed {
            if (self.count() == 0) return .empty;
            return self.copyWith(gpa, 0);
        }

        /// A copy with room for so many bytes more.
        fn copyWith(self: *const Packed, gpa: Allocator, more: usize) Allocator.Error!Packed {
            const len = self.count();
            var copy: Packed = .{ .block = try .init(gpa, self.size() + more, size_max) };
            copy.setCount(len);
            if (len == 0) return copy;
            const index_all = index_len * len;
            const start = copy.block.capacity() - index_all;
            const start_old = self.block.capacity() - index_all;
            @memcpy(copy.bytes()[start..][0..index_all], self.bytes()[start_old..][0..index_all]);
            @memcpy(copy.texts(), self.texts()); // Now the copy knows how long they are
            return copy;
        }

        fn bytes(self: *const Packed) [*]u8 {
            return self.block.bytes.?;
        }

        /// How many bytes of the block are in use.
        fn size(self: *const Packed) usize {
            const len = self.count();
            if (len == 0) return head_len;
            return head_len + self.startOf(width * len) + index_len * len;
        }

        pub fn count(self: *const Packed) usize {
            const all = self.block.bytes orelse return 0;
            return std.mem.readInt(u16, all[SmallBlock.head_len..head_len], .native);
        }

        fn setCount(self: *Packed, entries_count: usize) void {
            const place = self.bytes()[SmallBlock.head_len..head_len];
            std.mem.writeInt(u16, place, @intCast(entries_count), .native);
        }

        /// All texts one after another.
        fn texts(self: *const Packed) []u8 {
            return self.bytes()[head_len..][0..self.startOf(width * self.count())];
        }

        fn tags(self: *const Packed) []u8 {
            const end = self.block.capacity();
            return self.bytes()[end - tag_len * self.count() .. end];
        }

        /// Where each text ends, from the start of all texts on.
        fn ends(self: *const Packed) []align(1) u16 {
            const len = self.count();
            const start = self.block.capacity() - index_len * len;
            return @ptrCast(self.bytes()[start..][0 .. 2 * width * len]);
        }

        /// Where a text begins, or after the last one, where they end.
        fn startOf(self: *const Packed, place: usize) usize {
            return if (place == 0) 0 else self.ends()[place - 1];
        }

        /// A text of an entry. It is good until something changes.
        pub fn at(self: *const Packed, index: usize, column: usize) []const u8 {
            assert(column < width);
            const place = width * index + column;
            return self.bytes()[head_len..][self.startOf(place)..self.ends()[place]];
        }

        /// The entry with a name, if there is one.
        pub fn find(self: *const Packed, name: []const u8) ?usize {
            comptime assert(kind == .named);
            if (self.count() == 0) return null;
            const tag = tagOf(name);
            var start: usize = 0;
            while (std.mem.findScalarPos(u8, self.tags(), start, tag)) |index| {
                if (std.mem.eql(u8, self.at(index, 0), name)) return index;
                start = index + 1;
            }
            return null;
        }

        fn tagOf(name: []const u8) u8 {
            return @truncate(std.hash.Wyhash.hash(0, name));
        }

        /// Whether the block would not be too large with one more entry.
        pub fn hasRoomFor(self: *const Packed, entry: Entry) bool {
            var wanted = self.size() + index_len;
            for (entry) |text| wanted += text.len;
            return wanted <= size_max;
        }

        /// The same for another text in place of one that is there.
        pub fn canReplace(self: *const Packed, index: usize, column: usize, text: []const u8) bool {
            return self.size() - self.at(index, column).len + text.len <= size_max;
        }

        /// Put an entry before the one at `index`. There has to be room for it, and none of its
        /// texts may be in here.
        pub fn insert(
            self: *Packed,
            gpa: Allocator,
            index: usize,
            entry: Entry,
        ) Allocator.Error!void {
            assert(self.hasRoomFor(entry));
            var added: usize = 0;
            for (entry) |text| added += text.len;
            try self.reserve(gpa, added + index_len);

            const len = self.count();
            const place = width * index;
            const from = if (len == 0) 0 else self.startOf(place);
            const texts_len = if (len == 0) 0 else self.startOf(width * len);
            move(self.bytes() + head_len, from, from + added, texts_len - from);
            // Make a gap in both of the last parts. They end where they did
            const all = self.bytes();
            const end = self.block.capacity();
            const ends_old = end - index_len * len;
            const ends_new = end - index_len * (len + 1);
            move(all, ends_old, ends_new, 2 * place);
            const ends_after = 2 * (width * len - place);
            move(all, ends_old + 2 * place, ends_new + 2 * (place + width), ends_after);
            move(all, end - tag_len * len, end - tag_len * (len + 1), tag_len * index);
            self.setCount(len + 1);

            if (tag_len == 1) self.tags()[index] = tagOf(entry[0]);
            const ends_all = self.ends();
            for (ends_all[place + width ..]) |*text_end| text_end.* += @intCast(added);
            var start = from;
            for (entry, ends_all[place..][0..width]) |text, *text_end| {
                @memcpy(all[head_len + start ..][0..text.len], text);
                start += text.len;
                text_end.* = @intCast(start);
            }
        }

        /// The old place may overlap the new one.
        fn move(all: [*]u8, from: usize, to: usize, len: usize) void {
            @memmove(all[to..][0..len], all[from..][0..len]);
        }

        /// Make room for so many bytes more.
        fn reserve(self: *Packed, gpa: Allocator, more: usize) Allocator.Error!void {
            if (self.size() + more <= self.block.capacity()) return;
            const larger = try self.copyWith(gpa, more);
            self.deinit(gpa);
            self.* = larger;
        }

        /// If most of the block is empty, go on with a smaller one.
        fn giveBack(self: *Packed, gpa: Allocator) void {
            if (!self.block.isTooLarge(self.size())) return;
            const smaller = self.copyWith(gpa, 0) catch return; // It can stay so large
            self.deinit(gpa);
            self.* = smaller;
        }

        /// Put another text in place of one. It may not be in here, and there has to be room.
        pub fn replace(
            self: *Packed,
            gpa: Allocator,
            index: usize,
            column: usize,
            text: []const u8,
        ) Allocator.Error!void {
            assert(kind == .unnamed or column > 0); // Else there would have to be another tag
            assert(self.canReplace(index, column, text));
            const len_old = self.at(index, column).len;
            if (text.len > len_old) try self.reserve(gpa, text.len - len_old);
            const place = width * index + column;
            const start = self.startOf(place);
            if (text.len != len_old) {
                const after = self.texts().len - start - len_old;
                move(self.bytes() + head_len, start + len_old, start + text.len, after);
                for (self.ends()[place..]) |*end| end.* = @intCast(end.* - len_old + text.len);
            }
            @memcpy(self.bytes()[head_len + start ..][0..text.len], text);
            self.giveBack(gpa);
        }

        /// Put a text of the same length in place of the last one of an entry. It may be in here.
        pub fn setLast(self: *Packed, index: usize, text: []const u8) void {
            const old = @constCast(self.at(index, width - 1));
            @memmove(old, text);
        }

        /// Move an entry to another index, which is the one that it has afterwards.
        pub fn relocate(self: *Packed, from: usize, to: usize) void {
            if (from == to) return;
            // The entries between the two indexes go round by so many
            const first = @min(from, to);
            const end = @max(from, to) + 1;
            const round = if (from < to) 1 else from - to;

            const start = self.startOf(width * first);
            const texts_moved = self.texts()[start..self.startOf(width * end)];
            std.mem.rotate(u8, texts_moved, self.startOf(width * (first + round)) - start);
            if (tag_len == 1) std.mem.rotate(u8, self.tags()[first..end], round);

            // Lengths can go round too, and ends cannot
            const ends_moved = self.ends()[width * first .. width * end];
            var before: u16 = @intCast(start);
            for (ends_moved) |*place| {
                const len = place.* - before;
                before = place.*;
                place.* = len;
            }
            std.mem.rotate(u8, std.mem.sliceAsBytes(ends_moved), 2 * width * round);
            before = @intCast(start);
            for (ends_moved) |*place| {
                place.* += before;
                before = place.*;
            }
        }

        /// Take away the entries from `index` on, so many of them.
        pub fn remove(self: *Packed, gpa: Allocator, index: usize, removed: usize) void {
            if (removed == 0) return;
            const len = self.count();
            const len_left = len - removed;
            if (len_left == 0) {
                self.deinit(gpa);
                self.* = .empty;
                return;
            }
            const place = width * index;
            const place_after = width * (index + removed);
            const from = self.startOf(place);
            const from_after = self.startOf(place_after);
            move(self.bytes() + head_len, from_after, from, self.texts().len - from_after);
            for (self.ends()[place_after..]) |*end| end.* -= @intCast(from_after - from);

            // Close the gap in both of the last parts
            const all = self.bytes();
            const end = self.block.capacity();
            move(all, end - tag_len * len, end - tag_len * len_left, tag_len * index);
            const ends_old = end - index_len * len;
            const ends_new = end - index_len * len_left;
            const ends_after = 2 * (width * len - place_after);
            move(all, ends_old + 2 * place_after, ends_new + 2 * place, ends_after);
            move(all, ends_old, ends_new, 2 * place);
            self.setCount(len_left);
            self.giveBack(gpa);
        }
    };
}

const testing = std.testing;

/// The same entries in the simplest way, to compare with.
fn Slow(comptime width: usize) type {
    return struct {
        entries: std.ArrayList([width][]const u8) = .empty,

        fn expectSame(
            self: *const @This(),
            entries: anytype,
            comptime is_found_by_name: bool,
        ) !void {
            try testing.expectEqual(self.entries.items.len, entries.count());
            for (self.entries.items, 0..) |entry, index| {
                for (entry, 0..) |text, column| {
                    try testing.expectEqualStrings(text, entries.at(index, column));
                }
                if (is_found_by_name) try testing.expectEqual(index, entries.find(entry[0]));
            }
        }
    };
}

test "entries come, go and change at any place" {
    try changeEntries(1, false);
    try changeEntries(1, true);
    try changeEntries(2, true);
}

fn changeEntries(comptime width: usize, comptime is_found_by_name: bool) !void {
    const gpa = testing.allocator;
    var arena_state: std.heap.ArenaAllocator = .init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var prng: std.Random.DefaultPrng = .init(20);
    const random = prng.random();
    const Entries = PackedEntries(width, if (is_found_by_name) .named else .unnamed);
    var entries: Entries = .empty;
    defer entries.deinit(gpa);
    var expected: Slow(width) = .{};
    const first_column: usize = @intFromBool(is_found_by_name);
    for (0..4000) |step| {
        const len = entries.count();
        // Now there are more and more, now fewer and fewer
        const is_more = random.uintLessThan(u8, 10) < @as(u8, if (step / 500 % 2 == 0) 8 else 2);
        const name = try std.fmt.allocPrint(arena, "{d}", .{step});
        if (len > 0 and random.uintLessThan(u8, 5) == 0) {
            const from = random.uintLessThan(usize, len);
            const to = random.uintLessThan(usize, len);
            entries.relocate(from, to);
            const entry = expected.entries.orderedRemove(from);
            try expected.entries.insert(arena, to, entry);
        } else if (is_more) {
            var entry: Entries.Entry = undefined;
            entry[0] = name;
            for (entry[1..]) |*text| text.* = try randomText(arena, random);
            if (!entries.hasRoomFor(entry)) continue;
            const index = random.uintAtMost(usize, len);
            try entries.insert(gpa, index, entry);
            try expected.entries.insert(arena, index, entry);
        } else if (len > 0 and (first_column == width or random.boolean())) {
            const index = random.uintLessThan(usize, len);
            const removed = random.uintAtMost(usize, @min(3, len - index));
            entries.remove(gpa, index, removed);
            for (0..removed) |_| _ = expected.entries.orderedRemove(index);
        } else if (len > 0) {
            const index = random.uintLessThan(usize, len);
            const column = random.intRangeLessThan(usize, first_column, width);
            const text = try randomText(arena, random);
            if (!entries.canReplace(index, column, text)) continue;
            try entries.replace(gpa, index, column, text);
            expected.entries.items[index][column] = text;
        }
        if (step % 8 == 0) try expected.expectSame(&entries, is_found_by_name);
        try testing.expect(entries.block.capacity() <= Entries.size_max + 16);
    }
    var copy = try entries.clone(gpa);
    defer copy.deinit(gpa);
    entries.remove(gpa, 0, entries.count());
    try expected.expectSame(&copy, is_found_by_name);
    try testing.expectEqual(0, entries.block.capacity());
}

fn randomText(arena: Allocator, random: std.Random) ![]const u8 {
    const len_max: usize = if (random.uintLessThan(u8, 20) == 0) 900 else 20;
    const text = try arena.alloc(u8, random.uintAtMost(usize, len_max));
    for (text) |*byte| byte.* = random.intRangeAtMost(u8, 'a', 'z');
    return text;
}

test "the block is as large as it may be, and no larger than it has to be" {
    const gpa = testing.allocator;
    const Entries = PackedEntries(2, .named);
    var entries: Entries = .empty;
    defer entries.deinit(gpa);
    const text: [Entries.size_max]u8 = @splat('x');
    try testing.expectEqual(null, entries.find(""));
    try entries.insert(gpa, 0, .{ "", "" });
    try testing.expectEqual(0, entries.find(""));
    try testing.expectEqual(24, entries.block.capacity());
    // The head, a tag, and two ends
    const longest = text[0 .. text.len - 9];
    try testing.expect(!entries.canReplace(0, 1, text[0 .. longest.len + 1]));
    try entries.replace(gpa, 0, 1, longest);
    try testing.expect(entries.canReplace(0, 1, longest));
    try testing.expect(!entries.hasRoomFor(.{ "", "" }));
    try entries.replace(gpa, 0, 1, text[0..10]);
    try testing.expectEqual(24, entries.block.capacity());
    try testing.expectEqualStrings(text[0..10], entries.at(0, 1));
}

test "without memory nothing changes" {
    const gpa = testing.allocator;
    var failing: testing.FailingAllocator =
        .init(gpa, .{ .fail_index = 0, .resize_fail_index = 0 });
    const none = failing.allocator();
    const Entries = PackedEntries(2, .named);
    var entries: Entries = .empty;
    defer entries.deinit(gpa);
    try testing.expectError(error.OutOfMemory, entries.insert(none, 0, .{ "a", "1" }));
    try testing.expectEqual(0, entries.count());
    for ([_][]const u8{ "a", "b", "c", "d" }) |name| {
        try entries.insert(gpa, entries.count(), .{ name, "a value of 20 bytes." });
    }
    const other = "one that is longer than what is there";
    try testing.expectError(error.OutOfMemory, entries.insert(none, 0, .{ "e", other }));
    try testing.expectError(error.OutOfMemory, entries.replace(none, 0, 1, other));
    try testing.expectError(error.OutOfMemory, entries.clone(none));
    const capacity = entries.block.capacity();
    entries.remove(none, 1, 3);
    try testing.expectEqual(capacity, entries.block.capacity());
    try testing.expectEqual(1, entries.count());
    try testing.expectEqualStrings("a value of 20 bytes.", entries.at(0, 1));
}
