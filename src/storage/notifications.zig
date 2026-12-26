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

/// Parse notify-keyspace-events config string to bit flags
/// Examples: "KEA" (all events), "Kgx" (generic+expired), "" (disabled)
pub fn parseNotificationFlags(config_str: []const u8) u16 {
    var flags: u16 = 0;

    for (config_str) |c| {
        switch (c) {
            'K' => flags |= @backingInt(NotificationFlag.keyspace),
            'E' => flags |= @backingInt(NotificationFlag.keyevent),
            'g' => flags |= @backingInt(NotificationFlag.generic),
            '$' => flags |= @backingInt(NotificationFlag.string),
            'l' => flags |= @backingInt(NotificationFlag.list),
            's' => flags |= @backingInt(NotificationFlag.set),
            'h' => flags |= @backingInt(NotificationFlag.hash),
            'z' => flags |= @backingInt(NotificationFlag.sorted_set),
            't' => flags |= @backingInt(NotificationFlag.stream),
            'd' => flags |= @backingInt(NotificationFlag.module),
            'x' => flags |= @backingInt(NotificationFlag.expired),
            'e' => flags |= @backingInt(NotificationFlag.evicted),
            'm' => flags |= @backingInt(NotificationFlag.missed),
            'n' => flags |= @backingInt(NotificationFlag.new),
            'A' => flags |= @backingInt(NotificationFlag.all),
            else => {},
        }
    }

    return flags;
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
test "parseNotificationFlags - all flags" {
    const flags = parseNotificationFlags("KEA");
    try std.testing.expect(shouldNotify(flags, .keyspace));
    try std.testing.expect(shouldNotify(flags, .keyevent));
    try std.testing.expect(shouldNotify(flags, .generic));
    try std.testing.expect(shouldNotify(flags, .string));
    try std.testing.expect(shouldNotify(flags, .expired));
}

test "parseNotificationFlags - selective flags" {
    const flags = parseNotificationFlags("Kgx");
    try std.testing.expect(shouldNotify(flags, .keyspace));
    try std.testing.expect(shouldNotify(flags, .generic));
    try std.testing.expect(shouldNotify(flags, .expired));
    try std.testing.expect(!shouldNotify(flags, .keyevent));
    try std.testing.expect(!shouldNotify(flags, .string));
}

test "parseNotificationFlags - empty (disabled)" {
    const flags = parseNotificationFlags("");
    try std.testing.expect(flags == 0);
    try std.testing.expect(!shouldNotify(flags, .keyspace));
    try std.testing.expect(!shouldNotify(flags, .keyevent));
}

test "shouldNotify - individual flags" {
    const flags = @backingInt(NotificationFlag.keyspace) | @backingInt(NotificationFlag.generic);
    try std.testing.expect(shouldNotify(flags, .keyspace));
    try std.testing.expect(shouldNotify(flags, .generic));
    try std.testing.expect(!shouldNotify(flags, .keyevent));
}

/// Assert `subscriber_id` holds exactly one pending RESP2 frame for `message` on `channel`.
fn expect_frame_delivered(
    gpa: std.mem.Allocator,
    ps: *PubSub,
    subscriber_id: u64,
    channel: []const u8,
    message: []const u8,
) !void {
    const frame = try pubsub_mod.buildMessageFrame(gpa, channel, message, 2);
    defer gpa.free(frame);

    const pending = ps.pendingMessages(subscriber_id);
    try std.testing.expectEqual(@as(usize, 1), pending.len);
    try std.testing.expectEqualStrings(frame, pending[0]);
}

test "publishNotification - keyspace only" {
    const allocator = std.testing.allocator;
    var ps = PubSub.init(allocator);
    defer ps.deinit();

    _ = try ps.subscribe(1, "__keyspace@0__:mykey");
    _ = try ps.subscribe(2, "__keyevent@0__:set");

    const flags = @backingInt(NotificationFlag.keyspace);
    try publishNotification(allocator, &ps, 0, "mykey", "set", flags);

    try expect_frame_delivered(allocator, &ps, 1, "__keyspace@0__:mykey", "set");
    try std.testing.expectEqual(@as(usize, 0), ps.pendingMessages(2).len);
}

test "publishNotification - keyevent only" {
    const allocator = std.testing.allocator;
    var ps = PubSub.init(allocator);
    defer ps.deinit();

    _ = try ps.subscribe(1, "__keyspace@0__:mykey");
    _ = try ps.subscribe(2, "__keyevent@0__:set");

    const flags = @backingInt(NotificationFlag.keyevent);
    try publishNotification(allocator, &ps, 0, "mykey", "set", flags);

    try std.testing.expectEqual(@as(usize, 0), ps.pendingMessages(1).len);
    try expect_frame_delivered(allocator, &ps, 2, "__keyevent@0__:set", "mykey");
}

test "publishNotification - both keyspace and keyevent" {
    const allocator = std.testing.allocator;
    var ps = PubSub.init(allocator);
    defer ps.deinit();

    _ = try ps.subscribe(1, "__keyspace@3__:mykey");
    _ = try ps.subscribe(2, "__keyevent@3__:del");

    const flags = @backingInt(NotificationFlag.keyspace) | @backingInt(NotificationFlag.keyevent);
    try publishNotification(allocator, &ps, 3, "mykey", "del", flags);

    try expect_frame_delivered(allocator, &ps, 1, "__keyspace@3__:mykey", "del");
    try expect_frame_delivered(allocator, &ps, 2, "__keyevent@3__:del", "mykey");
}

test "publishNotification - no flags publishes nothing" {
    const allocator = std.testing.allocator;
    var ps = PubSub.init(allocator);
    defer ps.deinit();

    _ = try ps.subscribe(1, "__keyspace@0__:mykey");
    _ = try ps.subscribe(2, "__keyevent@0__:set");

    try publishNotification(allocator, &ps, 0, "mykey", "set", 0);

    try std.testing.expectEqual(@as(usize, 0), ps.pendingMessages(1).len);
    try std.testing.expectEqual(@as(usize, 0), ps.pendingMessages(2).len);
}
