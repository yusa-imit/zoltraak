const std = @import("std");
const testing = std.testing;
const Storage = @import("../src/storage/memory.zig").Storage;
const RespValue = @import("../src/protocol/parser.zig").RespValue;

/// Test defrag task is not running when activedefrag is disabled
test "defrag task not running when disabled" {
    const allocator = testing.allocator;
    var storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const stats = storage.server.defrag_task.getStats();
    try testing.expect(!stats.is_running);
}

/// Test defrag task stats
test "defrag task stats" {
    const allocator = testing.allocator;
    var storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const stats = storage.server.defrag_task.getStats();
    try testing.expectEqual(@as(usize, 0), stats.keys_scanned);
    try testing.expectEqual(@as(usize, 0), stats.keys_defragmented);
    try testing.expectEqual(@as(usize, 0), stats.bytes_freed);
}

/// Test defrag task reset stats
test "defrag task reset stats" {
    const allocator = testing.allocator;
    var storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    // Manually set some stats
    storage.server.defrag_task.mutex.lockUncancelable(storage.server.defrag_task.io);
    storage.server.defrag_task.keys_scanned = 100;
    storage.server.defrag_task.keys_defragmented = 10;
    storage.server.defrag_task.bytes_freed = 1024;
    storage.server.defrag_task.mutex.unlock(storage.server.defrag_task.io);

    storage.server.defrag_task.resetStats();

    const stats = storage.server.defrag_task.getStats();
    try testing.expectEqual(@as(usize, 0), stats.keys_scanned);
    try testing.expectEqual(@as(usize, 0), stats.keys_defragmented);
    try testing.expectEqual(@as(usize, 0), stats.bytes_freed);
}
