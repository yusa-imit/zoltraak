const std = @import("std");
const zoltraak = @import("zoltraak");

const Storage = zoltraak.storage.Storage;
const RespValue = zoltraak.protocol.RespValue;
const keys_cmds = zoltraak.commands.keys_cmds;

// ── CONFIG alias sync tests ───────────────────────────────────────────────────
// Regression tests for Iteration 333: ziplist/listpack and slave/replica
// parameter aliases must stay in sync when either is set via CONFIG SET.

test "CONFIG alias: setting hash-max-ziplist-entries syncs to hash-max-listpack-entries" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    // Set via the deprecated ziplist alias
    try storage.config.set("hash-max-ziplist-entries", @as([]const u8, "16"));

    // Both the alias and canonical must now return "16"
    const alias = try storage.config.getAsString(allocator, "hash-max-ziplist-entries");
    defer if (alias) |v| allocator.free(v);
    try std.testing.expectEqualStrings("16", alias.?);

    const canonical = try storage.config.getAsString(allocator, "hash-max-listpack-entries");
    defer if (canonical) |v| allocator.free(v);
    try std.testing.expectEqualStrings("16", canonical.?);
}

test "CONFIG alias: setting hash-max-listpack-entries syncs to hash-max-ziplist-entries" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    try storage.config.set("hash-max-listpack-entries", @as([]const u8, "32"));

    const canonical = try storage.config.getAsString(allocator, "hash-max-listpack-entries");
    defer if (canonical) |v| allocator.free(v);
    try std.testing.expectEqualStrings("32", canonical.?);

    const alias = try storage.config.getAsString(allocator, "hash-max-ziplist-entries");
    defer if (alias) |v| allocator.free(v);
    try std.testing.expectEqualStrings("32", alias.?);
}

test "CONFIG alias: setting zset-max-ziplist-entries syncs to zset-max-listpack-entries" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    try storage.config.set("zset-max-ziplist-entries", @as([]const u8, "8"));

    const canonical = try storage.config.getAsString(allocator, "zset-max-listpack-entries");
    defer if (canonical) |v| allocator.free(v);
    try std.testing.expectEqualStrings("8", canonical.?);
}

test "CONFIG alias: setting slave-serve-stale-data syncs to replica-serve-stale-data" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    try storage.config.set("slave-serve-stale-data", @as([]const u8, "no"));

    const canonical = try storage.config.getAsString(allocator, "replica-serve-stale-data");
    defer if (canonical) |v| allocator.free(v);
    try std.testing.expectEqualStrings("no", canonical.?);

    // Setting canonical should sync back to alias
    try storage.config.set("replica-serve-stale-data", @as([]const u8, "yes"));
    const alias = try storage.config.getAsString(allocator, "slave-serve-stale-data");
    defer if (alias) |v| allocator.free(v);
    try std.testing.expectEqualStrings("yes", alias.?);
}

test "CONFIG alias: min-slaves-to-write syncs to min-replicas-to-write" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    try storage.config.set("min-slaves-to-write", @as([]const u8, "3"));

    const canonical = try storage.config.getAsString(allocator, "min-replicas-to-write");
    defer if (canonical) |v| allocator.free(v);
    try std.testing.expectEqualStrings("3", canonical.?);
}

// ── OBJECT ENCODING reflects ziplist alias ────────────────────────────────────
// Verify that OBJECT ENCODING reads the synced canonical config value,
// so changes via the ziplist alias actually affect encoding detection.

// ── set-max-ziplist alias tests ───────────────────────────────────────────────
// Verify that set-max-ziplist-entries and set-max-ziplist-value aliases
// are synced with their canonical set-max-listpack-* counterparts.

test "CONFIG alias: set-max-ziplist-entries syncs to set-max-listpack-entries" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    try storage.config.set("set-max-ziplist-entries", @as([]const u8, "16"));

    const canonical = try storage.config.getAsString(allocator, "set-max-listpack-entries");
    defer if (canonical) |v| allocator.free(v);
    try std.testing.expectEqualStrings("16", canonical.?);

    const alias = try storage.config.getAsString(allocator, "set-max-ziplist-entries");
    defer if (alias) |v| allocator.free(v);
    try std.testing.expectEqualStrings("16", alias.?);
}

test "CONFIG alias: set-max-listpack-entries syncs to set-max-ziplist-entries" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    try storage.config.set("set-max-listpack-entries", @as([]const u8, "64"));

    const canonical = try storage.config.getAsString(allocator, "set-max-listpack-entries");
    defer if (canonical) |v| allocator.free(v);
    try std.testing.expectEqualStrings("64", canonical.?);

    const alias = try storage.config.getAsString(allocator, "set-max-ziplist-entries");
    defer if (alias) |v| allocator.free(v);
    try std.testing.expectEqualStrings("64", alias.?);
}

test "CONFIG alias: set-max-ziplist-value syncs to set-max-listpack-value" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    try storage.config.set("set-max-ziplist-value", @as([]const u8, "32"));

    const canonical = try storage.config.getAsString(allocator, "set-max-listpack-value");
    defer if (canonical) |v| allocator.free(v);
    try std.testing.expectEqualStrings("32", canonical.?);
}

// ── new config param defaults tests ──────────────────────────────────────────

test "CONFIG: list-compress-depth has correct default" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const val = try storage.config.getAsString(allocator, "list-compress-depth");
    defer if (val) |v| allocator.free(v);
    try std.testing.expectEqualStrings("0", val.?);
}

test "CONFIG: stream-node-max-bytes and stream-node-max-entries have correct defaults" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const bytes = try storage.config.getAsString(allocator, "stream-node-max-bytes");
    defer if (bytes) |v| allocator.free(v);
    try std.testing.expectEqualStrings("4096", bytes.?);

    const entries = try storage.config.getAsString(allocator, "stream-node-max-entries");
    defer if (entries) |v| allocator.free(v);
    try std.testing.expectEqualStrings("100", entries.?);
}

test "CONFIG: acl-pubsub-default has correct default" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const val = try storage.config.getAsString(allocator, "acl-pubsub-default");
    defer if (val) |v| allocator.free(v);
    try std.testing.expectEqualStrings("resetchannels", val.?);
}

// ── Iteration 335: new CONFIG params and list-max-listpack-size OBJECT ENCODING ──

test "CONFIG: activedefrag-ignore-bytes has correct default (100mb)" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const val = try storage.config.getAsString(allocator, "activedefrag-ignore-bytes");
    defer if (val) |v| allocator.free(v);
    try std.testing.expectEqualStrings("104857600", val.?);
}

test "CONFIG: activedefrag-max-scan-fields has correct default (1000)" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const val = try storage.config.getAsString(allocator, "activedefrag-max-scan-fields");
    defer if (val) |v| allocator.free(v);
    try std.testing.expectEqualStrings("1000", val.?);
}

test "CONFIG: maxmemory-clients has correct default (0)" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const val = try storage.config.getAsString(allocator, "maxmemory-clients");
    defer if (val) |v| allocator.free(v);
    try std.testing.expectEqualStrings("0", val.?);
}

test "CONFIG: replica-ignore-maxmemory has correct default (yes/true)" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const val = try storage.config.getAsString(allocator, "replica-ignore-maxmemory");
    defer if (val) |v| allocator.free(v);
    // bool true serializes as "yes"
    try std.testing.expectEqualStrings("yes", val.?);
}

test "CONFIG alias: slave-ignore-maxmemory syncs to replica-ignore-maxmemory" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    try storage.config.set("slave-ignore-maxmemory", @as([]const u8, "no"));

    const canonical = try storage.config.getAsString(allocator, "replica-ignore-maxmemory");
    defer if (canonical) |v| allocator.free(v);
    try std.testing.expectEqualStrings("no", canonical.?);
}

test "CONFIG: shutdown-timeout and rdb-key-save-delay have correct defaults" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const timeout = try storage.config.getAsString(allocator, "shutdown-timeout");
    defer if (timeout) |v| allocator.free(v);
    try std.testing.expectEqualStrings("10", timeout.?);

    const delay = try storage.config.getAsString(allocator, "rdb-key-save-delay");
    defer if (delay) |v| allocator.free(v);
    try std.testing.expectEqualStrings("0", delay.?);
}
