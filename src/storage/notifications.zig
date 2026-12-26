//! Keyspace notification flags and dispatch for `notify-keyspace-events`,
//! publishing `__keyspace@<db>__`/`__keyevent@<db>__` messages through pub/sub.

const std = @import("std");
const pubsub_mod = @import("pubsub.zig");
const PubSub = pubsub_mod.PubSub;
const Config = @import("config.zig").Config;

/// Keyspace notification event types
/// Redis CONFIG SET notify-keyspace-events flags
pub const NotificationFlag = enum(u16) {
    /// K - Keyspace events published as __keyspace@<db>__:<key>
    keyspace = 1 << 0,
    /// E - Keyevent events published as __keyevent@<db>__:<event>
    keyevent = 1 << 1,
    /// g - Generic commands (DEL, EXPIRE, RENAME, etc.)
    generic = 1 << 2,
    /// $ - String commands
    string = 1 << 3,
    /// l - List commands
    list = 1 << 4,
    /// s - Set commands
    set = 1 << 5,
    /// h - Hash commands
    hash = 1 << 6,
    /// z - Sorted set commands
    sorted_set = 1 << 7,
    /// t - Stream commands
    stream = 1 << 8,
    /// d - Module key type events
    module = 1 << 9,
    /// x - Expired events
    expired = 1 << 10,
    /// e - Evicted events
    evicted = 1 << 11,
    /// m - Missed events (key-miss)
    missed = 1 << 12,
    /// n - New key events
    new = 1 << 13,
    /// A - Alias for g$lshztdxe
    all = 0x0FFC, // Whoever wants to know of misses and new keys has to say so
};

const letters = [_]struct { u8, NotificationFlag }{
    .{ 'g', .generic },
    .{ '$', .string },
    .{ 'l', .list },
    .{ 's', .set },
    .{ 'h', .hash },
    .{ 'z', .sorted_set },
    .{ 'x', .expired },
    .{ 'e', .evicted },
    .{ 't', .stream },
    .{ 'd', .module },
    .{ 'n', .new },
    .{ 'K', .keyspace },
    .{ 'E', .keyevent },
    .{ 'm', .missed },
};

/// What `notify-keyspace-events` says.
pub const Classes = struct {
    flags: u16,

    /// The letters of the setting, in the order that Redis gives them.
    pub fn format(self: Classes, writer: *std.Io.Writer) !void {
        const all = @backingInt(NotificationFlag.all);
        const has_all = self.flags & all == all;
        if (has_all) try writer.writeByte('A');
        for (letters) |entry| {
            const letter, const flag = entry;
            if (self.flags & @backingInt(flag) == 0) continue;
            if (has_all and @backingInt(flag) & all != 0) continue;
            try writer.writeByte(letter);
        }
    }
};

/// Null if a letter stands for nothing.
pub fn parse(text: []const u8) ?Classes {
    var flags: u16 = 0;
    next: for (text) |letter| {
        if (letter == 'A') {
            flags |= @backingInt(NotificationFlag.all);
            continue;
        }
        for (letters) |entry| if (entry[0] == letter) {
            flags |= @backingInt(entry[1]);
            continue :next;
        };
        return null;
    }
    return .{ .flags = flags };
}

/// Check if a specific notification type should fire
pub fn shouldNotify(flags: u16, event_flag: NotificationFlag) bool {
    return (flags & @backingInt(event_flag)) != 0;
}

/// Tell the subscribers what has happened to a key, if `notify-keyspace-events` wants it.
pub fn notify(
    gpa: std.mem.Allocator,
    config: *const Config,
    pubsub: *PubSub,
    database: u32,
    class: NotificationFlag,
    key: []const u8,
    event: []const u8,
) void {
    const flags = config.notification_flags;
    if (!shouldNotify(flags, class)) return;
    // Without memory, whoever listens misses this one
    publishNotification(gpa, pubsub, database, key, event, flags) catch {};
}

/// Publish keyspace notification to pub/sub channels
/// Format: __keyspace@<db>__:<key> -> <event>
///         __keyevent@<db>__:<event> -> <key>
pub fn publishNotification(
    allocator: std.mem.Allocator,
    pubsub_state: *PubSub,
    db_index: u32,
    key: []const u8,
    event: []const u8,
    flags: u16,
) !void {
    // Check if keyspace events enabled
    if (shouldNotify(flags, .keyspace)) {
        const channel = try std.fmt.allocPrint(
            allocator,
            "__keyspace@{d}__:{s}",
            .{ db_index, key },
        );
        defer allocator.free(channel);

        _ = try pubsub_state.publish(channel, event);
    }

    // Check if keyevent events enabled
    if (shouldNotify(flags, .keyevent)) {
        const channel = try std.fmt.allocPrint(
            allocator,
            "__keyevent@{d}__:{s}",
            .{ db_index, event },
        );
        defer allocator.free(channel);

        _ = try pubsub_state.publish(channel, key);
    }
}

// Tests
test "the classes are written as letters" {
    const cases = [_][2][]const u8{
        .{ "", "" },       .{ "A", "A" },       .{ "KEA", "AKE" },
        .{ "Kg", "gK" },   .{ "KExe", "xeKE" }, .{ "KEg$lshzxetdm", "AKEm" },
        .{ "KAn", "AnK" }, .{ "nmK", "nKm" },
    };
    for (cases) |case| {
        var buffer: [16]u8 = undefined;
        const text = try std.fmt.bufPrint(&buffer, "{f}", .{parse(case[0]).?});
        try std.testing.expectEqualStrings(case[1], text);
        try std.testing.expectEqual(parse(case[0]), parse(text));
    }
    try std.testing.expectEqual(null, parse("KQ"));
    try std.testing.expectEqual(null, parse(" K"));
}

test "shouldNotify - individual flags" {
    const flags = @backingInt(NotificationFlag.keyspace) | @backingInt(NotificationFlag.generic);
    try std.testing.expect(shouldNotify(flags, .keyspace));
    try std.testing.expect(shouldNotify(flags, .generic));
    try std.testing.expect(!shouldNotify(flags, .keyevent));
}

test "a change is told to who listens to the key and to who listens to the event" {
    const gpa = std.testing.allocator;
    var pubsub = PubSub.init(gpa);
    defer pubsub.deinit();
    try pubsub.subscribe(1, .channel, "__keyspace@3__:k", false);
    try pubsub.subscribe(2, .channel, "__keyevent@3__:del", false);
    const to_key = "*3\r\n$7\r\nmessage\r\n$16\r\n__keyspace@3__:k\r\n$3\r\ndel\r\n";
    const to_event = "*3\r\n$7\r\nmessage\r\n$18\r\n__keyevent@3__:del\r\n$1\r\nk\r\n";
    for ([_]struct { []const u8, []const u8, []const u8 }{
        .{ "Kg", to_key, "" },
        .{ "Eg", "", to_event },
        .{ "KEg", to_key, to_event },
        .{ "", "", "" },
    }) |case| {
        const flags, const key_expected, const event_expected = case;
        const parsed = parse(flags).?.flags;
        try publishNotification(gpa, &pubsub, 3, "k", "del", parsed);
        try std.testing.expectEqualStrings(key_expected, pubsub.messages(1));
        try std.testing.expectEqualStrings(event_expected, pubsub.messages(2));
        pubsub.drain(1);
        pubsub.drain(2);
    }
}
