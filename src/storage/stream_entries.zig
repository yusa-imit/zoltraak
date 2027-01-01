//! The entries of a stream, in the order of their IDs.
//!
//! They are in blocks of up to 4 KB, one after another. Most entries of a stream have the same
//! names, and come soon after one another. So a block has the names of its first entry once, and
//! an entry only how far its ID is from the one of the block, and its values. What has other names
//! has them too. What does not fit into a block has one of its own.
//!
//! To find an entry takes a binary search. What goes from the middle of a block moves the rest of
//! it, and what goes from its start nothing. So neither takes longer if there are many entries.
//!
//! Allocation: the allocator is the same in all calls. Names and values are copied into it.

const std = @import("std");
const assert = std.debug.assert;
const IdMap = @import("id_map.zig").IdMap;
const Order = @import("id_map.zig").Order;
const StreamId = @import("stream_id.zig").StreamId;

const Allocator = std.mem.Allocator;

/// The names and values of an entry in turn. They are good until the entries change.
pub const Fields = struct {
    /// Both together.
    count: u32,
    /// The names, if they stand at the start of the block.
    names: ?[]const u8,
    /// All that the block has for this entry alone.
    words: []const u8,

    pub fn iterator(self: Fields) Iterator {
        return .{ .fields = self };
    }

    pub const Iterator = struct {
        /// What is left.
        fields: Fields,

        pub fn next(self: *Iterator) ?[]const u8 {
            const left = &self.fields;
            if (left.count == 0) return null;
            defer left.count -= 1;
            if (left.count % 2 == 0) if (left.names) |*names| return takeWord(names);
            return takeWord(&left.words);
        }
    };
};

pub const Entry = struct { id: StreamId, fields: Fields };

pub const StreamEntries = struct {
    /// Each under the ID of the first entry that it ever had.
    blocks: IdMap(Block) = .empty,
    entries_count: usize = 0,

    pub const empty: StreamEntries = .{};

    pub fn deinit(self: *StreamEntries, gpa: Allocator) void {
        var it = self.blocks.all();
        while (it.next()) |block| gpa.free(block.item.bytes);
        self.blocks.deinit(gpa);
        self.* = undefined;
    }

    pub fn count(self: *const StreamEntries) usize {
        return self.entries_count;
    }

    pub fn first(self: *const StreamEntries) ?Entry {
        var it = self.all();
        return it.next();
    }

    pub fn last(self: *const StreamEntries) ?Entry {
        var it = self.range(.min, .max, .descending);
        return it.next();
    }

    pub fn get(self: *const StreamEntries, id: StreamId) ?Fields {
        var it = self.range(id, id, .ascending);
        return (it.next() orelse return null).fields;
    }

    /// Add an entry after all others. `words` are names and values in turn. After an error nothing
    /// has changed.
    pub fn append(
        self: *StreamEntries,
        gpa: Allocator,
        id: StreamId,
        words: []const []const u8,
    ) Allocator.Error!void {
        assert(words.len % 2 == 0);
        if (self.blocks.last()) |newest| {
            if (try newest.item.append(gpa, newest.id, id, words)) {
                self.entries_count += 1;
                return;
            }
            newest.item.giveBack(gpa);
        }
        const block: Block = try .init(gpa, words);
        errdefer gpa.free(block.bytes);
        try self.blocks.put(gpa, id, block);
        self.entries_count += 1;
    }

    /// Returns whether it was there.
    pub fn remove(self: *StreamEntries, gpa: Allocator, id: StreamId) bool {
        var it = self.range(id, id, .ascending);
        _ = it.next() orelse return false;
        const block = it.block.?;
        block.item.remove(it.low - 1);
        self.entries_count -= 1;
        if (block.item.count == 0) {
            gpa.free(self.blocks.remove(gpa, block.id).?.bytes);
        } else if (block.item.isMostlyEmpty()) block.item.giveBack(gpa);
        return true;
    }

    /// The entries whose ID is from `start` to `end`. It is good until something changes.
    pub fn range(self: *const StreamEntries, start: StreamId, end: StreamId, order: Order) Range {
        // The first one may be in a block that begins before it
        var before = self.blocks.range(.min, start, .descending);
        const from = if (before.next()) |block| block.id else start;
        return .{
            .blocks = self.blocks.range(from, end, order),
            .start = start,
            .end = end,
        };
    }

    pub fn all(self: *const StreamEntries) Range {
        return self.range(.min, .max, .ascending);
    }

    pub const Range = struct {
        /// Those that are to come.
        blocks: IdMap(Block).Range,
        start: StreamId,
        end: StreamId,
        /// Now it is about the entries of this one, from `low` up to the one before `high`.
        block: ?IdMap(Block).Entry = null,
        low: usize = 0,
        high: usize = 0,

        pub fn next(self: *Range) ?Entry {
            while (self.low == self.high) if (!self.enterNext()) return null;
            const index = switch (self.blocks.order) {
                .ascending => self.low,
                .descending => self.high - 1,
            };
            switch (self.blocks.order) {
                .ascending => self.low += 1,
                .descending => self.high -= 1,
            }
            return self.block.?.item.at(self.block.?.id, index);
        }

        /// Returns false if there is no block any more.
        fn enterNext(self: *Range) bool {
            const entry = self.blocks.next() orelse return false;
            self.block = entry;
            const block = entry.item;
            const is_split = entry.id.isBefore(self.start);
            self.low = if (is_split) block.findFrom(entry.id, self.start) else 0;
            const last_id = block.idAt(entry.id, block.count - 1);
            self.high = if (self.end.isBefore(last_id))
                // There is a next one, since another is higher
                @max(self.low, block.findFrom(entry.id, self.end.next().?))
            else
                block.count;
            return true;
        }

        /// How many are left, but no more than `limit`.
        pub fn count(self: Range, limit: usize) usize {
            var rest = self;
            var found = rest.high - rest.low;
            while (found < limit and rest.enterNext()) found += rest.high - rest.low;
            return @min(found, limit);
        }
    };
};

/// Some entries in a row. In `bytes` are, in this order:
///
/// 1. the names of the entry that came first
/// 2. the entries
/// 3. nothing
/// 4. where each entry begins, counted from the end of those names, in two bytes. The one for the
///    first entry is at the end, so that there is room for more before the last one.
///
/// An entry is:
///
/// 1. how many milliseconds its ID is after the one of the block
/// 2. the other number of the ID, or if it is in the same millisecond, how much higher that is
/// 3. 0 if it has the names of the block, and otherwise one more than it has names
/// 4. its values, or its names and values in turn
///
/// Before each text stands its length. A number takes a byte for every 7 bits.
const Block = struct {
    bytes: []u8,
    names_count: u32,
    names_len: usize,
    /// Where the last entry ends.
    len: usize,
    count: usize,
    /// So many have gone from the start, whose bytes are still there.
    gone_count: usize,

    /// With what an allocator has beside it, this is a page.
    const size_max = 4096 - 8;
    const count_max = 128;
    /// What the place of an entry takes.
    const place_len = 2;

    /// With one entry, whose ID is the one of the block.
    fn init(gpa: Allocator, words: []const []const u8) Allocator.Error!Block {
        var names_len: usize = 0;
        for (words, 0..) |word, index| {
            if (index % 2 == 0) names_len += sizeOfWord(word);
        }
        const size = names_len + sizeOf(0, 0, words, true) + place_len;
        var block: Block = .{
            .bytes = try gpa.alloc(u8, size),
            .names_count = @intCast(words.len / 2),
            .names_len = names_len,
            .len = 0,
            .count = 0,
            .gone_count = 0,
        };
        for (words, 0..) |word, index| {
            if (index % 2 == 0) block.putWord(word);
        }
        assert(block.len == names_len);
        block.put(0, 0, words, true);
        assert(block.len + place_len == size);
        return block;
    }

    /// Returns false if there is no room for it here.
    fn append(
        self: *Block,
        gpa: Allocator,
        block_id: StreamId,
        id: StreamId,
        words: []const []const u8,
    ) Allocator.Error!bool {
        assert(self.idAt(block_id, self.count - 1).isBefore(id));
        if (self.count == count_max) return false;
        const later_ms = id.ms - block_id.ms;
        const seq = if (later_ms == 0) id.seq - block_id.seq else id.seq;
        const has_names = self.hasNames(words);
        const size = sizeOf(later_ms, seq, words, has_names);
        const wanted = self.sizeInUse() + size + place_len;
        if (wanted > size_max) return false;
        const places_len = place_len * (self.gone_count + self.count + 1);
        if (self.len + size + places_len > self.bytes.len) {
            if (wanted <= self.bytes.len) {
                self.moveTo(self.bytes);
            } else try self.resize(gpa, @min(size_max, wanted + wanted / 2));
        }
        const end = self.len + size;
        self.put(later_ms, seq, words, has_names);
        assert(self.len == end);
        return true;
    }

    fn sizeInUse(self: *const Block) usize {
        const entries_len = self.len - self.startOf(0);
        return self.names_len + entries_len + place_len * self.count;
    }

    fn isMostlyEmpty(self: *const Block) bool {
        return self.bytes.len > 64 and self.sizeInUse() < self.bytes.len / 4;
    }

    /// Keep no more memory than is in use.
    fn giveBack(self: *Block, gpa: Allocator) void {
        const size = self.sizeInUse();
        if (size == self.bytes.len) return;
        self.resize(gpa, size) catch return; // It can stay so large
    }

    fn resize(self: *Block, gpa: Allocator, size: usize) Allocator.Error!void {
        const old = self.bytes;
        self.moveTo(try gpa.alloc(u8, size));
        gpa.free(old);
    }

    /// Go on in `target`, without what has gone. It may be where all is now.
    fn moveTo(self: *Block, target: []u8) void {
        const start = self.startOf(0);
        const entries = self.bytes[start..self.len];
        @memmove(target[0..self.names_len], self.bytes[0..self.names_len]);
        @memmove(target[self.names_len..][0..entries.len], entries);
        var moved = self.*;
        moved.bytes = target;
        moved.len = self.names_len + entries.len;
        moved.gone_count = 0;
        // From the end of the block on, where none is that has yet to move
        for (0..self.count) |index| {
            moved.place(index).* = @intCast(self.startOf(index) - start);
        }
        self.* = moved;
    }

    fn place(self: *const Block, index: usize) *align(1) u16 {
        const end = self.bytes.len - place_len * (self.gone_count + index);
        return @ptrCast(self.bytes[end - place_len .. end]);
    }

    /// Where an entry begins, or after the last one, where that ends.
    fn startOf(self: *const Block, index: usize) usize {
        if (index == self.count) return self.len;
        return self.names_len + self.place(index).*;
    }

    /// Whether these are in an entry with these words.
    fn hasNames(self: *const Block, words: []const []const u8) bool {
        if (words.len / 2 != self.names_count) return false;
        var names: []const u8 = self.bytes[0..self.names_len];
        for (words, 0..) |word, index| {
            if (index % 2 == 0 and !std.mem.eql(u8, word, takeWord(&names))) return false;
        }
        return true;
    }

    fn sizeOf(later_ms: u64, seq: u64, words: []const []const u8, has_names: bool) usize {
        const kind = if (has_names) 0 else words.len / 2 + 1;
        var size = sizeOfNumber(later_ms) + sizeOfNumber(seq) + sizeOfNumber(kind);
        for (words, 0..) |word, index| {
            if (!has_names or index % 2 == 1) size += sizeOfWord(word);
        }
        return size;
    }

    fn put(
        self: *Block,
        later_ms: u64,
        seq: u64,
        words: []const []const u8,
        has_names: bool,
    ) void {
        self.place(self.count).* = @intCast(self.len - self.names_len);
        self.count += 1;
        self.putNumber(later_ms);
        self.putNumber(seq);
        self.putNumber(if (has_names) 0 else words.len / 2 + 1);
        for (words, 0..) |word, index| {
            if (!has_names or index % 2 == 1) self.putWord(word);
        }
    }

    fn putNumber(self: *Block, number: u64) void {
        var rest = number;
        while (rest >= 0x80) : (rest >>= 7) {
            self.bytes[self.len] = @as(u8, @truncate(rest)) | 0x80;
            self.len += 1;
        }
        self.bytes[self.len] = @intCast(rest);
        self.len += 1;
    }

    fn putWord(self: *Block, word: []const u8) void {
        self.putNumber(word.len);
        @memcpy(self.bytes[self.len..][0..word.len], word);
        self.len += word.len;
    }

    fn at(self: *const Block, block_id: StreamId, index: usize) Entry {
        var rest: []const u8 = self.bytes[self.startOf(index)..self.startOf(index + 1)];
        const id = takeId(block_id, &rest);
        const kind: u32 = @intCast(takeNumber(&rest));
        const names_count = if (kind == 0) self.names_count else kind - 1;
        return .{ .id = id, .fields = .{
            .count = 2 * names_count,
            .names = if (kind == 0) self.bytes[0..self.names_len] else null,
            .words = rest,
        } };
    }

    fn idAt(self: *const Block, block_id: StreamId, index: usize) StreamId {
        var rest: []const u8 = self.bytes[self.startOf(index)..self.len];
        return takeId(block_id, &rest);
    }

    fn takeId(block_id: StreamId, rest: *[]const u8) StreamId {
        const later_ms = takeNumber(rest);
        const seq = takeNumber(rest);
        return .{
            .ms = block_id.ms + later_ms,
            .seq = if (later_ms == 0) block_id.seq + seq else seq,
        };
    }

    /// The first entry whose ID is `id` or higher, or how many there are.
    fn findFrom(self: *const Block, block_id: StreamId, id: StreamId) usize {
        var low: usize = 0;
        var high = self.count;
        while (low < high) {
            const middle = low + (high - low) / 2;
            if (self.idAt(block_id, middle).isBefore(id)) low = middle + 1 else high = middle;
        }
        return low;
    }

    fn remove(self: *Block, index: usize) void {
        if (index == 0) {
            self.gone_count += 1;
            self.count -= 1;
            return;
        }
        const start = self.startOf(index);
        const behind = self.bytes[self.startOf(index + 1)..self.len];
        const removed_len = self.len - behind.len - start;
        @memmove(self.bytes[start..][0..behind.len], behind);
        for (index + 1..self.count) |moved| {
            self.place(moved - 1).* = @intCast(self.place(moved).* - removed_len);
        }
        self.len -= removed_len;
        self.count -= 1;
    }
};

fn sizeOfNumber(number: u64) usize {
    return @max(1, std.math.divCeil(usize, 64 - @clz(number), 7) catch unreachable); // proof: 7 > 0
}

fn sizeOfWord(word: []const u8) usize {
    return sizeOfNumber(word.len) + word.len;
}

fn takeNumber(rest: *[]const u8) u64 {
    var number: u64 = 0;
    for (rest.*, 0..) |byte, index| {
        number |= @as(u64, byte & 0x7F) << @intCast(7 * index);
        if (byte & 0x80 != 0) continue;
        rest.* = rest.*[index + 1 ..];
        return number;
    }
    unreachable; // proof: each number that `putNumber` writes has an end
}

fn takeWord(rest: *[]const u8) []const u8 {
    const len: usize = @intCast(takeNumber(rest));
    defer rest.* = rest.*[len..];
    return rest.*[0..len];
}

const testing = std.testing;

/// The same entries in the simplest way, to compare with.
const Slow = struct {
    arena: Allocator,
    entries: std.ArrayList(struct { id: StreamId, words: []const []const u8 }) = .empty,

    fn expectSame(self: *const Slow, entries: *const StreamEntries, random: std.Random) !void {
        const all = self.entries.items;
        try testing.expectEqual(all.len, entries.count());
        try self.expectRange(entries, .min, .max);
        if (all.len == 0) return;
        for (0..8) |_| {
            var ids: [2]StreamId = undefined;
            for (&ids) |*id| {
                id.* = all[random.uintLessThan(usize, all.len)].id;
                // There may be no entry with this one
                if (random.boolean()) id.* = id.next() orelse .max;
                if (random.boolean()) id.* = id.previous() orelse .min;
            }
            try self.expectRange(entries, ids[0], ids[1]);
        }
        try testing.expectEqual(all[0].id, entries.first().?.id);
        try testing.expectEqual(all[all.len - 1].id, entries.last().?.id);
    }

    fn expectRange(
        self: *const Slow,
        entries: *const StreamEntries,
        start: StreamId,
        end: StreamId,
    ) !void {
        for ([_]Order{ .ascending, .descending }) |order| {
            const range = entries.range(start, end, order);
            var it = range;
            var found: usize = 0;
            for (0..self.entries.items.len) |step| {
                const all = self.entries.items;
                const expected = all[if (order == .ascending) step else all.len - 1 - step];
                if (expected.id.isBefore(start) or end.isBefore(expected.id)) continue;
                found += 1;
                const entry = it.next().?;
                try testing.expectEqual(expected.id, entry.id);
                try expectWords(expected.words, entry.fields);
            }
            try testing.expectEqual(null, it.next());
            for ([_]usize{ 0, 1, found / 2, found, found + 1, std.math.maxInt(usize) }) |limit| {
                try testing.expectEqual(@min(limit, found), range.count(limit));
            }
        }
    }

    fn expectWords(expected: []const []const u8, fields: Fields) !void {
        try testing.expectEqual(expected.len, fields.count);
        var words = fields.iterator();
        for (expected) |word| try testing.expectEqualStrings(word, words.next().?);
        try testing.expectEqual(null, words.next());
    }

    /// Mostly the same names, and sometimes a long value.
    fn makeWords(self: *const Slow, random: std.Random) ![]const []const u8 {
        const names = [_][]const u8{ "level", "message", "user", "" };
        const is_usual = random.uintLessThan(u32, 8) > 0;
        const names_count = if (is_usual) 2 else random.uintAtMost(usize, names.len);
        const words = try self.arena.alloc([]const u8, 2 * names_count);
        for (0..names_count) |index| {
            const len_max: usize = if (random.uintLessThan(u32, 300) == 0) 9000 else 20;
            const value = try self.arena.alloc(u8, random.uintAtMost(usize, len_max));
            random.bytes(value);
            const name = if (is_usual) index else random.uintLessThan(usize, names.len);
            words[2 * index] = names[name];
            words[2 * index + 1] = value;
        }
        return words;
    }
};

test "entries come, go and are found as in a simple list" {
    const gpa = testing.allocator;
    var arena_state: std.heap.ArenaAllocator = .init(gpa);
    defer arena_state.deinit();
    var source: std.Random.DefaultPrng = .init(testing.random_seed);
    const random = source.random();
    // How many of ten changes add one, and how many of the others take the first one
    for ([_][2]u32{ .{ 9, 0 }, .{ 6, 5 }, .{ 5, 9 }, .{ 7, 1 }, .{ 4, 5 } }) |case| {
        var slow: Slow = .{ .arena = arena_state.allocator() };
        var entries: StreamEntries = .empty;
        defer entries.deinit(gpa);
        var id: StreamId = .{ .ms = random.int(u40), .seq = random.int(u64) };
        for (0..3000) |step| {
            const all = &slow.entries;
            if (random.uintLessThan(u32, 10) < case[0]) {
                switch (random.uintLessThan(u32, 50)) {
                    0 => id = .{ .ms = id.ms + 1 + random.int(u48), .seq = random.int(u64) },
                    1...20 => id = .{ .ms = id.ms + 1 + random.int(u10), .seq = 0 },
                    else => {},
                }
                id = id.next().?;
                const words = try slow.makeWords(random);
                try all.append(slow.arena, .{ .id = id, .words = words });
                try entries.append(gpa, id, words);
            } else if (all.items.len > 0) {
                const is_first = random.uintLessThan(u32, 10) < case[1];
                const index = if (is_first) 0 else random.uintLessThan(usize, all.items.len);
                const removed = all.orderedRemove(index).id;
                try testing.expect(entries.remove(gpa, removed));
                try testing.expect(!entries.remove(gpa, removed));
                try testing.expectEqual(null, entries.get(removed));
            }
            if (step % 100 == 0) try slow.expectSame(&entries, random);
        }
        try slow.expectSame(&entries, random);
        for (slow.entries.items) |entry| {
            try Slow.expectWords(entry.words, entries.get(entry.id).?);
            try testing.expect(entries.remove(gpa, entry.id));
        }
        try testing.expectEqual(0, entries.blocks.count());
    }
}

test "IDs can be as far apart as there are any" {
    const gpa = testing.allocator;
    var entries: StreamEntries = .empty;
    defer entries.deinit(gpa);
    const high = std.math.maxInt(u64);
    const ids = [_]StreamId{
        .min,                   .{ .ms = 0, .seq = 1 },    .{ .ms = 0, .seq = high },
        .{ .ms = 1, .seq = 0 }, .{ .ms = high, .seq = 0 }, .{ .ms = high, .seq = high - 1 },
        .max,
    };
    for (ids) |id| try entries.append(gpa, id, &.{ "a", "1" });
    try testing.expectEqual(1, entries.blocks.count());
    var it = entries.all();
    for (ids) |id| try testing.expectEqual(id, it.next().?.id);
    try testing.expectEqual(null, it.next());
    for (ids) |id| try testing.expect(entries.get(id) != null);
}

/// How much memory the blocks have.
fn sizeOfAll(entries: *const StreamEntries) usize {
    var size: usize = 0;
    var it = entries.blocks.all();
    while (it.next()) |block| size += block.item.bytes.len + 8;
    return size;
}

test "an entry with the usual names takes little more than its values" {
    const gpa = testing.allocator;
    var entries: StreamEntries = .empty;
    defer entries.deinit(gpa);
    const words = [_][]const u8{ "temperature", "21.5", "humidity", "40" };
    const count = 10_000;
    for (0..count) |index| {
        try entries.append(gpa, .{ .ms = 1_700_000_000_000 + 10 * index, .seq = 0 }, &words);
    }
    // Six for the values, two for their lengths, six for the ID and what it is, and the names
    try testing.expect(sizeOfAll(&entries) < 15 * count);

    // With a few entries at a time, the memory stays as little
    for (0..count - 10) |_| try testing.expect(entries.remove(gpa, entries.first().?.id));
    for (0..count) |index| {
        try entries.append(gpa, .{ .ms = 1_800_000_000_000 + 10 * index, .seq = 0 }, &words);
        try testing.expect(entries.remove(gpa, entries.first().?.id));
        try testing.expect(sizeOfAll(&entries) < 1000);
    }
}

test "without memory an entry does not come, and the others stay" {
    const gpa = testing.allocator;
    const long: [5000]u8 = @splat('x');
    for ([_][]const u8{ long[0..40], &long }) |value| {
        var failures_count: usize = 0;
        for (0..4) |fail_index| {
            var entries: StreamEntries = .empty;
            defer entries.deinit(gpa);
            for (1..4) |ms| try entries.append(gpa, .{ .ms = ms, .seq = 0 }, &.{ "a", "1" });
            var failing: std.testing.FailingAllocator = .init(gpa, .{
                .fail_index = fail_index,
                .resize_fail_index = 0,
            });
            const words = [_][]const u8{ "b", value };
            entries.append(failing.allocator(), .{ .ms = 9, .seq = 0 }, &words) catch |err| {
                switch (err) {
                    error.OutOfMemory => failures_count += 1,
                }
                try testing.expectEqual(3, entries.count());
                try testing.expectEqual(3, entries.last().?.id.ms);
                continue;
            };
            try testing.expectEqual(4, entries.count());
            try Slow.expectWords(&words, entries.get(.{ .ms = 9, .seq = 0 }).?);
        }
        try testing.expect(failures_count > 0);
    }
}
