//! The commands that took long, for SLOWLOG: the last ones, up to `slowlog-max-len` of them.
//!
//! Allocation: each entry has a copy of the words, cut like those of Redis, so that a command with
//! large values takes little.

const std = @import("std");

const Allocator = std.mem.Allocator;
const testing = std.testing;

/// How many words of a command are kept. If there are more, the last one says how many.
const words_max = 32;

/// How many bytes of a word are kept. If there are more, its end says how many.
const word_len_max = 128;

pub const Entry = struct {
    /// Counts from the start of the server.
    id: u64,
    time_s: i64,
    elapsed_us: u64,
    words: []const []const u8,
    /// Address and name of the client.
    addr: []const u8,
    name: []const u8,
    /// Holds the texts.
    arena: std.heap.ArenaAllocator.State,
};

pub const SlowLog = struct {
    gpa: Allocator,
    /// The oldest first.
    entries: std.Deque(Entry) = .empty,
    next_id: u64 = 0,

    pub fn init(gpa: Allocator) SlowLog {
        return .{ .gpa = gpa };
    }

    pub fn deinit(self: *SlowLog) void {
        self.reset();
        self.entries.deinit(self.gpa);
    }

    /// `new` says all but the ID. It is copied.
    pub fn add(
        self: *SlowLog,
        len_max: usize,
        time_s: i64,
        elapsed_us: u64,
        words: []const []const u8,
        client: struct { addr: []const u8, name: []const u8 },
    ) Allocator.Error!void {
        var arena_state: std.heap.ArenaAllocator = .init(self.gpa);
        errdefer arena_state.deinit();
        const arena = arena_state.allocator();
        try self.entries.ensureUnusedCapacity(self.gpa, 1);
        var entry: Entry = .{
            .id = self.next_id,
            .time_s = time_s,
            .elapsed_us = elapsed_us,
            .words = try shorten(arena, words),
            .addr = try arena.dupe(u8, client.addr),
            .name = try arena.dupe(u8, client.name),
            .arena = undefined,
        };
        entry.arena = arena_state.state;
        self.entries.pushBackAssumeCapacity(entry);
        self.next_id += 1;
        self.trim(len_max);
    }

    /// Forget the oldest entries if there are more than `len_max`.
    pub fn trim(self: *SlowLog, len_max: usize) void {
        while (self.entries.len > len_max) {
            const oldest = self.entries.popFront().?;
            oldest.arena.promote(self.gpa).deinit();
        }
    }

    pub fn reset(self: *SlowLog) void {
        self.trim(0);
    }

    /// The entry before which there are `index` newer ones.
    pub fn newest(self: *const SlowLog, index: usize) *const Entry {
        return self.entries.atPtr(self.entries.len - 1 - index);
    }
};

fn shorten(arena: Allocator, words: []const []const u8) ![]const []const u8 {
    const kept = try arena.alloc([]const u8, @min(words.len, words_max));
    for (kept, words[0..kept.len]) |*copy, word| {
        copy.* = if (word.len <= word_len_max)
            try arena.dupe(u8, word)
        else
            try std.fmt.allocPrint(arena, "{s}... ({d} more bytes)", .{
                word[0..word_len_max], word.len - word_len_max,
            });
    }
    if (words.len > words_max) {
        const rest = words.len - (words_max - 1);
        kept[words_max - 1] =
            try std.fmt.allocPrint(arena, "... ({d} more arguments)", .{rest});
    }
    return kept;
}

test "the oldest entries go, and long commands are cut" {
    var log: SlowLog = .init(testing.allocator);
    defer log.deinit();
    for (0..5) |i| {
        try log.add(3, 7, i, &.{ "GET", "k" }, .{ .addr = "a:1", .name = "" });
    }
    try testing.expectEqual(3, log.entries.len);
    try testing.expectEqual(4, log.newest(0).id);
    try testing.expectEqual(2, log.newest(2).elapsed_us);

    const long: [130]u8 = @splat('x');
    const words: [40][]const u8 = @splat(&long);
    try log.add(3, 7, 1, &words, .{ .addr = "a:1", .name = "n" });
    const entry = log.newest(0);
    try testing.expectEqual(words_max, entry.words.len);
    try testing.expectEqualStrings(long[0..128] ++ "... (2 more bytes)", entry.words[30]);
    try testing.expectEqualStrings("... (9 more arguments)", entry.words[31]);
    log.trim(1);
    try testing.expectEqualStrings("n", log.newest(0).name);
    log.reset();
    try testing.expectEqual(0, log.entries.len);
}

test "nothing is left behind when there is no memory" {
    try testing.checkAllAllocationFailures(testing.allocator, struct {
        fn run(gpa: Allocator) !void {
            var log: SlowLog = .init(gpa);
            defer log.deinit();
            const long: [130]u8 = @splat('x');
            try log.add(1, 0, 0, &.{ "GET", &long }, .{ .addr = "a", .name = "b" });
            try log.add(1, 0, 0, &.{ "GET", &long }, .{ .addr = "a", .name = "b" });
        }
    }.run, .{});
}
