const std = @import("std");
const plain_client = @import("plain_client.zig");
const testing = std.testing;

pub const RespClient = plain_client.RespClient;
pub const TestServer = plain_client.TestServer;

// ============================================================================
// DELEX Command Tests
// ============================================================================

test "DELEX - unconditional delete returns 1 when key exists" {
    var server = try TestServer.start(testing.allocator);
    defer server.stop();

    var client = try RespClient.init(testing.allocator, "127.0.0.1", 6379);
    defer client.deinit();

    // Set initial value
    const set_response = try client.sendCommand(&[_][]const u8{ "SET", "testkey", "testvalue" });
    defer testing.allocator.free(set_response);
    try testing.expectEqualStrings("+OK\r\n", set_response);

    // Unconditionally delete
    const del_result = try client.sendCommandExpectInteger(&[_][]const u8{ "DELEX", "testkey" });
    try testing.expectEqual(@as(i64, 1), del_result);

    // Verify key is gone
    const get_response = try client.sendCommand(&[_][]const u8{ "GET", "testkey" });
    defer testing.allocator.free(get_response);
    try testing.expectEqualStrings("$-1\r\n", get_response);
}

test "DELEX - unconditional delete returns 0 when key doesn't exist" {
    var server = try TestServer.start(testing.allocator);
    defer server.stop();

    var client = try RespClient.init(testing.allocator, "127.0.0.1", 6379);
    defer client.deinit();

    // Try to delete non-existent key
    const del_result = try client.sendCommandExpectInteger(&[_][]const u8{ "DELEX", "nonexistentkey" });
    try testing.expectEqual(@as(i64, 0), del_result);
}

test "DELEX IFEQ - deletes when value matches" {
    var server = try TestServer.start(testing.allocator);
    defer server.stop();

    var client = try RespClient.init(testing.allocator, "127.0.0.1", 6379);
    defer client.deinit();

    // Set initial value
    const set_response = try client.sendCommand(&[_][]const u8{ "SET", "mykey", "myvalue" });
    defer testing.allocator.free(set_response);
    try testing.expectEqualStrings("+OK\r\n", set_response);

    // Delete with matching IFEQ
    const del_result = try client.sendCommandExpectInteger(&[_][]const u8{ "DELEX", "mykey", "IFEQ", "myvalue" });
    try testing.expectEqual(@as(i64, 1), del_result);

    // Verify key is gone
    const get_response = try client.sendCommand(&[_][]const u8{ "GET", "mykey" });
    defer testing.allocator.free(get_response);
    try testing.expectEqualStrings("$-1\r\n", get_response);
}

test "DELEX IFEQ - does not delete when value doesn't match" {
    var server = try TestServer.start(testing.allocator);
    defer server.stop();

    var client = try RespClient.init(testing.allocator, "127.0.0.1", 6379);
    defer client.deinit();

    // Set initial value
    const set_response = try client.sendCommand(&[_][]const u8{ "SET", "mykey", "myvalue" });
    defer testing.allocator.free(set_response);
    try testing.expectEqualStrings("+OK\r\n", set_response);

    // Try to delete with non-matching IFEQ
    const del_result = try client.sendCommandExpectInteger(&[_][]const u8{ "DELEX", "mykey", "IFEQ", "wrongvalue" });
    try testing.expectEqual(@as(i64, 0), del_result);

    // Verify key still exists
    const get_response = try client.sendCommand(&[_][]const u8{ "GET", "mykey" });
    defer testing.allocator.free(get_response);
    const value = try client.sendCommandExpectBulkString(&[_][]const u8{ "GET", "mykey" });
    if (value) |v| {
        defer testing.allocator.free(v);
        try testing.expectEqualStrings("myvalue", v);
    }
}

test "DELEX IFEQ - returns 0 when key doesn't exist" {
    var server = try TestServer.start(testing.allocator);
    defer server.stop();

    var client = try RespClient.init(testing.allocator, "127.0.0.1", 6379);
    defer client.deinit();

    // Try to delete non-existent key with IFEQ
    const del_result = try client.sendCommandExpectInteger(&[_][]const u8{ "DELEX", "nonexistentkey", "IFEQ", "somevalue" });
    try testing.expectEqual(@as(i64, 0), del_result);
}

test "DELEX IFNE - deletes when value doesn't match" {
    var server = try TestServer.start(testing.allocator);
    defer server.stop();

    var client = try RespClient.init(testing.allocator, "127.0.0.1", 6379);
    defer client.deinit();

    // Set initial value
    const set_response = try client.sendCommand(&[_][]const u8{ "SET", "mykey", "myvalue" });
    defer testing.allocator.free(set_response);
    try testing.expectEqualStrings("+OK\r\n", set_response);

    // Delete with IFNE when value doesn't match
    const del_result = try client.sendCommandExpectInteger(&[_][]const u8{ "DELEX", "mykey", "IFNE", "differentvalue" });
    try testing.expectEqual(@as(i64, 1), del_result);

    // Verify key is gone
    const get_response = try client.sendCommand(&[_][]const u8{ "GET", "mykey" });
    defer testing.allocator.free(get_response);
    try testing.expectEqualStrings("$-1\r\n", get_response);
}

test "DELEX IFNE - does not delete when value matches" {
    var server = try TestServer.start(testing.allocator);
    defer server.stop();

    var client = try RespClient.init(testing.allocator, "127.0.0.1", 6379);
    defer client.deinit();

    // Set initial value
    const set_response = try client.sendCommand(&[_][]const u8{ "SET", "mykey", "myvalue" });
    defer testing.allocator.free(set_response);
    try testing.expectEqualStrings("+OK\r\n", set_response);

    // Try to delete with matching IFNE (should not delete)
    const del_result = try client.sendCommandExpectInteger(&[_][]const u8{ "DELEX", "mykey", "IFNE", "myvalue" });
    try testing.expectEqual(@as(i64, 0), del_result);

    // Verify key still exists
    const value = try client.sendCommandExpectBulkString(&[_][]const u8{ "GET", "mykey" });
    if (value) |v| {
        defer testing.allocator.free(v);
        try testing.expectEqualStrings("myvalue", v);
    }
}

test "DELEX IFDEQ - deletes when digest matches" {
    var server = try TestServer.start(testing.allocator);
    defer server.stop();

    var client = try RespClient.init(testing.allocator, "127.0.0.1", 6379);
    defer client.deinit();

    // Set initial value
    const set_response = try client.sendCommand(&[_][]const u8{ "SET", "mykey", "testvalue" });
    defer testing.allocator.free(set_response);
    try testing.expectEqualStrings("+OK\r\n", set_response);

    // Calculate the expected digest as DIGEST does
    const expected_digest = std.hash.XxHash3.hash(0, "testvalue");
    var digest_buf: [32]u8 = undefined;
    const digest_str = try std.fmt.bufPrint(&digest_buf, "{x:0>16}", .{expected_digest});

    // Delete with matching IFDEQ
    const del_result = try client.sendCommandExpectInteger(&[_][]const u8{ "DELEX", "mykey", "IFDEQ", digest_str });
    try testing.expectEqual(@as(i64, 1), del_result);

    // Verify key is gone
    const get_response = try client.sendCommand(&[_][]const u8{ "GET", "mykey" });
    defer testing.allocator.free(get_response);
    try testing.expectEqualStrings("$-1\r\n", get_response);
}

test "DELEX IFDEQ - does not delete when digest doesn't match" {
    var server = try TestServer.start(testing.allocator);
    defer server.stop();

    var client = try RespClient.init(testing.allocator, "127.0.0.1", 6379);
    defer client.deinit();

    // Set initial value
    const set_response = try client.sendCommand(&[_][]const u8{ "SET", "mykey", "testvalue" });
    defer testing.allocator.free(set_response);
    try testing.expectEqualStrings("+OK\r\n", set_response);

    // Use a wrong digest
    const wrong_digest = "0000000000000000";

    // Try to delete with non-matching IFDEQ
    const del_result = try client.sendCommandExpectInteger(&[_][]const u8{ "DELEX", "mykey", "IFDEQ", wrong_digest });
    try testing.expectEqual(@as(i64, 0), del_result);

    // Verify key still exists
    const value = try client.sendCommandExpectBulkString(&[_][]const u8{ "GET", "mykey" });
    if (value) |v| {
        defer testing.allocator.free(v);
        try testing.expectEqualStrings("testvalue", v);
    }
}

test "DELEX IFDNE - deletes when digest doesn't match" {
    var server = try TestServer.start(testing.allocator);
    defer server.stop();

    var client = try RespClient.init(testing.allocator, "127.0.0.1", 6379);
    defer client.deinit();

    // Set initial value
    const set_response = try client.sendCommand(&[_][]const u8{ "SET", "mykey", "testvalue" });
    defer testing.allocator.free(set_response);
    try testing.expectEqualStrings("+OK\r\n", set_response);

    // Use a wrong digest for IFDNE
    const wrong_digest = "0000000000000000";

    // Delete with non-matching IFDNE
    const del_result = try client.sendCommandExpectInteger(&[_][]const u8{ "DELEX", "mykey", "IFDNE", wrong_digest });
    try testing.expectEqual(@as(i64, 1), del_result);

    // Verify key is gone
    const get_response = try client.sendCommand(&[_][]const u8{ "GET", "mykey" });
    defer testing.allocator.free(get_response);
    try testing.expectEqualStrings("$-1\r\n", get_response);
}

test "DELEX IFDNE - does not delete when digest matches" {
    var server = try TestServer.start(testing.allocator);
    defer server.stop();

    var client = try RespClient.init(testing.allocator, "127.0.0.1", 6379);
    defer client.deinit();

    // Set initial value
    const set_response = try client.sendCommand(&[_][]const u8{ "SET", "mykey", "testvalue" });
    defer testing.allocator.free(set_response);
    try testing.expectEqualStrings("+OK\r\n", set_response);

    // Calculate the expected digest
    const expected_digest = std.hash.XxHash3.hash(0, "testvalue");
    var digest_buf: [32]u8 = undefined;
    const digest_str = try std.fmt.bufPrint(&digest_buf, "{x:0>16}", .{expected_digest});

    // Try to delete with matching IFDNE (should not delete)
    const del_result = try client.sendCommandExpectInteger(&[_][]const u8{ "DELEX", "mykey", "IFDNE", digest_str });
    try testing.expectEqual(@as(i64, 0), del_result);

    // Verify key still exists
    const value = try client.sendCommandExpectBulkString(&[_][]const u8{ "GET", "mykey" });
    if (value) |v| {
        defer testing.allocator.free(v);
        try testing.expectEqualStrings("testvalue", v);
    }
}

test "DELEX - wrong arity with just command" {
    var server = try TestServer.start(testing.allocator);
    defer server.stop();

    var client = try RespClient.init(testing.allocator, "127.0.0.1", 6379);
    defer client.deinit();

    // DELEX with no arguments should fail
    const err = try client.sendCommandExpectError(&[_][]const u8{"DELEX"});
    defer testing.allocator.free(err);
    try testing.expect(std.mem.containsAtLeast(u8, err, 1, "wrong number"));
}

test "DELEX - multiple conditions error" {
    var server = try TestServer.start(testing.allocator);
    defer server.stop();

    var client = try RespClient.init(testing.allocator, "127.0.0.1", 6379);
    defer client.deinit();

    // Set a value first
    const set_response = try client.sendCommand(&[_][]const u8{ "SET", "mykey", "myvalue" });
    defer testing.allocator.free(set_response);

    // Try to specify multiple conditions
    const err = try client.sendCommandExpectError(&[_][]const u8{ "DELEX", "mykey", "IFEQ", "myvalue", "IFNE", "other" });
    defer testing.allocator.free(err);
    try testing.expect(std.mem.containsAtLeast(u8, err, 1, "wrong number of arguments"));
}

test "DELEX IFEQ - missing value argument" {
    var server = try TestServer.start(testing.allocator);
    defer server.stop();

    var client = try RespClient.init(testing.allocator, "127.0.0.1", 6379);
    defer client.deinit();

    // IFEQ without value should fail
    const err = try client.sendCommandExpectError(&[_][]const u8{ "DELEX", "mykey", "IFEQ" });
    defer testing.allocator.free(err);
    try testing.expect(std.mem.containsAtLeast(u8, err, 1, "wrong number of arguments"));
}

test "DELEX IFNE - missing value argument" {
    var server = try TestServer.start(testing.allocator);
    defer server.stop();

    var client = try RespClient.init(testing.allocator, "127.0.0.1", 6379);
    defer client.deinit();

    // IFNE without value should fail
    const err = try client.sendCommandExpectError(&[_][]const u8{ "DELEX", "mykey", "IFNE" });
    defer testing.allocator.free(err);
    try testing.expect(std.mem.containsAtLeast(u8, err, 1, "wrong number of arguments"));
}

test "DELEX IFDEQ - missing digest argument" {
    var server = try TestServer.start(testing.allocator);
    defer server.stop();

    var client = try RespClient.init(testing.allocator, "127.0.0.1", 6379);
    defer client.deinit();

    // IFDEQ without digest should fail
    const err = try client.sendCommandExpectError(&[_][]const u8{ "DELEX", "mykey", "IFDEQ" });
    defer testing.allocator.free(err);
    try testing.expect(std.mem.containsAtLeast(u8, err, 1, "wrong number of arguments"));
}

test "DELEX IFDNE - missing digest argument" {
    var server = try TestServer.start(testing.allocator);
    defer server.stop();

    var client = try RespClient.init(testing.allocator, "127.0.0.1", 6379);
    defer client.deinit();

    // IFDNE without digest should fail
    const err = try client.sendCommandExpectError(&[_][]const u8{ "DELEX", "mykey", "IFDNE" });
    defer testing.allocator.free(err);
    try testing.expect(std.mem.containsAtLeast(u8, err, 1, "wrong number of arguments"));
}

test "DELEX - empty string value with IFEQ" {
    var server = try TestServer.start(testing.allocator);
    defer server.stop();

    var client = try RespClient.init(testing.allocator, "127.0.0.1", 6379);
    defer client.deinit();

    // Set an empty string value
    const set_response = try client.sendCommand(&[_][]const u8{ "SET", "emptykey", "" });
    defer testing.allocator.free(set_response);
    try testing.expectEqualStrings("+OK\r\n", set_response);

    // Delete with matching empty string IFEQ
    const del_result = try client.sendCommandExpectInteger(&[_][]const u8{ "DELEX", "emptykey", "IFEQ", "" });
    try testing.expectEqual(@as(i64, 1), del_result);
}

test "DELEX - case-sensitive IFEQ comparison" {
    var server = try TestServer.start(testing.allocator);
    defer server.stop();

    var client = try RespClient.init(testing.allocator, "127.0.0.1", 6379);
    defer client.deinit();

    // Set a value with mixed case
    const set_response = try client.sendCommand(&[_][]const u8{ "SET", "mykey", "MyValue" });
    defer testing.allocator.free(set_response);
    try testing.expectEqualStrings("+OK\r\n", set_response);

    // Try with different case (should not match)
    const del_result = try client.sendCommandExpectInteger(&[_][]const u8{ "DELEX", "mykey", "IFEQ", "myvalue" });
    try testing.expectEqual(@as(i64, 0), del_result);

    // Verify key still exists
    const value = try client.sendCommandExpectBulkString(&[_][]const u8{ "GET", "mykey" });
    if (value) |v| {
        defer testing.allocator.free(v);
        try testing.expectEqualStrings("MyValue", v);
    }
}

test "DELEX - long string value with IFEQ" {
    var server = try TestServer.start(testing.allocator);
    defer server.stop();

    var client = try RespClient.init(testing.allocator, "127.0.0.1", 6379);
    defer client.deinit();

    // Create a long string
    const sentence = "The quick brown fox jumps over the lazy dog. ";
    const long_value_parts: [10][sentence.len]u8 = @splat(sentence.*);
    const long_value: []const u8 = @ptrCast(&long_value_parts);

    // Set the long value
    const set_response = try client.sendCommand(&[_][]const u8{ "SET", "longkey", long_value });
    defer testing.allocator.free(set_response);
    try testing.expectEqualStrings("+OK\r\n", set_response);

    // Delete with matching IFEQ
    const del_result = try client.sendCommandExpectInteger(&[_][]const u8{ "DELEX", "longkey", "IFEQ", long_value });
    try testing.expectEqual(@as(i64, 1), del_result);

    // Verify key is gone
    const get_response = try client.sendCommand(&[_][]const u8{ "GET", "longkey" });
    defer testing.allocator.free(get_response);
    try testing.expectEqualStrings("$-1\r\n", get_response);
}

test "DELEX - numeric string value with IFEQ" {
    var server = try TestServer.start(testing.allocator);
    defer server.stop();

    var client = try RespClient.init(testing.allocator, "127.0.0.1", 6379);
    defer client.deinit();

    // Set a numeric value
    const set_response = try client.sendCommand(&[_][]const u8{ "SET", "numkey", "42" });
    defer testing.allocator.free(set_response);
    try testing.expectEqualStrings("+OK\r\n", set_response);

    // Delete with matching numeric value
    const del_result = try client.sendCommandExpectInteger(&[_][]const u8{ "DELEX", "numkey", "IFEQ", "42" });
    try testing.expectEqual(@as(i64, 1), del_result);
}

test "DELEX - special characters in value with IFEQ" {
    var server = try TestServer.start(testing.allocator);
    defer server.stop();

    var client = try RespClient.init(testing.allocator, "127.0.0.1", 6379);
    defer client.deinit();

    // Set a value with special characters
    const special_value = "!@#$%^&*()_+-=[]{}|;:',.<>?/";
    const set_response = try client.sendCommand(&[_][]const u8{ "SET", "specialkey", special_value });
    defer testing.allocator.free(set_response);
    try testing.expectEqualStrings("+OK\r\n", set_response);

    // Delete with matching special characters value
    const del_result = try client.sendCommandExpectInteger(&[_][]const u8{ "DELEX", "specialkey", "IFEQ", special_value });
    try testing.expectEqual(@as(i64, 1), del_result);
}

test "DELEX - unknown option" {
    var server = try TestServer.start(testing.allocator);
    defer server.stop();

    var client = try RespClient.init(testing.allocator, "127.0.0.1", 6379);
    defer client.deinit();

    // Set a value first
    const set_response = try client.sendCommand(&[_][]const u8{ "SET", "mykey", "myvalue" });
    defer testing.allocator.free(set_response);

    // Try with unknown option
    const err = try client.sendCommandExpectError(&[_][]const u8{ "DELEX", "mykey", "UNKNOWN", "value" });
    defer testing.allocator.free(err);
    try testing.expect(std.mem.containsAtLeast(u8, err, 1, "Invalid condition"));
}

test "DELEX - case-insensitive flag names" {
    var server = try TestServer.start(testing.allocator);
    defer server.stop();

    var client = try RespClient.init(testing.allocator, "127.0.0.1", 6379);
    defer client.deinit();

    // Set a value
    const set_response = try client.sendCommand(&[_][]const u8{ "SET", "mykey", "myvalue" });
    defer testing.allocator.free(set_response);
    try testing.expectEqualStrings("+OK\r\n", set_response);

    // Try with lowercase flag (should work because Redis commands are case-insensitive)
    const del_result = try client.sendCommandExpectInteger(&[_][]const u8{ "DELEX", "mykey", "ifeq", "myvalue" });
    try testing.expectEqual(@as(i64, 1), del_result);
}

test "DELEX - sequential operations" {
    var server = try TestServer.start(testing.allocator);
    defer server.stop();

    var client = try RespClient.init(testing.allocator, "127.0.0.1", 6379);
    defer client.deinit();

    // Set first key
    try client.run(&.{ "SET", "key1", "value1" });

    // Set second key
    try client.run(&.{ "SET", "key2", "value2" });

    // Delete first key with condition
    var del_result = try client.sendCommandExpectInteger(&[_][]const u8{ "DELEX", "key1", "IFEQ", "value1" });
    try testing.expectEqual(@as(i64, 1), del_result);

    // Second key should still exist
    var value = try client.sendCommandExpectBulkString(&[_][]const u8{ "GET", "key2" });
    if (value) |v| {
        defer testing.allocator.free(v);
        try testing.expectEqualStrings("value2", v);
    }

    // Delete second key with wrong condition
    del_result = try client.sendCommandExpectInteger(&[_][]const u8{ "DELEX", "key2", "IFEQ", "wrongvalue" });
    try testing.expectEqual(@as(i64, 0), del_result);

    // Second key should still exist
    value = try client.sendCommandExpectBulkString(&[_][]const u8{ "GET", "key2" });
    if (value) |v| {
        defer testing.allocator.free(v);
        try testing.expectEqualStrings("value2", v);
    }
}

test "DELEX - digest consistency across multiple operations" {
    var server = try TestServer.start(testing.allocator);
    defer server.stop();

    var client = try RespClient.init(testing.allocator, "127.0.0.1", 6379);
    defer client.deinit();

    // Set a value
    const set_response = try client.sendCommand(&[_][]const u8{ "SET", "mykey", "consistentvalue" });
    defer testing.allocator.free(set_response);
    try testing.expectEqualStrings("+OK\r\n", set_response);

    // Calculate digest
    const digest = std.hash.XxHash3.hash(0, "consistentvalue");
    var digest_buf: [32]u8 = undefined;
    const digest_str = try std.fmt.bufPrint(&digest_buf, "{x:0>16}", .{digest});

    // First deletion attempt with matching digest should succeed
    const del_result = try client.sendCommandExpectInteger(&[_][]const u8{ "DELEX", "mykey", "IFDEQ", digest_str });
    try testing.expectEqual(@as(i64, 1), del_result);

    // Verify key is gone
    const get_response = try client.sendCommand(&[_][]const u8{ "GET", "mykey" });
    defer testing.allocator.free(get_response);
    try testing.expectEqualStrings("$-1\r\n", get_response);
}

test "DELEX - overwrites and conditional delete" {
    var server = try TestServer.start(testing.allocator);
    defer server.stop();

    var client = try RespClient.init(testing.allocator, "127.0.0.1", 6379);
    defer client.deinit();

    // Set initial value
    try client.run(&.{ "SET", "mykey", "oldvalue" });

    // Try to delete with wrong condition (should fail)
    var del_result = try client.sendCommandExpectInteger(&[_][]const u8{ "DELEX", "mykey", "IFEQ", "oldvalue" });
    try testing.expectEqual(@as(i64, 1), del_result);

    // Verify key is gone
    const get_response = try client.sendCommand(&[_][]const u8{ "GET", "mykey" });
    defer testing.allocator.free(get_response);
    try testing.expectEqualStrings("$-1\r\n", get_response);

    // Set new value
    try client.run(&.{ "SET", "mykey", "newvalue" });

    // Delete with new value condition
    del_result = try client.sendCommandExpectInteger(&[_][]const u8{ "DELEX", "mykey", "IFEQ", "newvalue" });
    try testing.expectEqual(@as(i64, 1), del_result);
}

test "DELEX IFNE - returns 0 when key doesn't exist" {
    var server = try TestServer.start(testing.allocator);
    defer server.stop();

    var client = try RespClient.init(testing.allocator, "127.0.0.1", 6379);
    defer client.deinit();

    // Try to delete non-existent key with IFNE
    const del_result = try client.sendCommandExpectInteger(&[_][]const u8{ "DELEX", "nonexistentkey", "IFNE", "somevalue" });
    try testing.expectEqual(@as(i64, 0), del_result);
}

test "DELEX IFDEQ - returns 0 when key doesn't exist" {
    var server = try TestServer.start(testing.allocator);
    defer server.stop();

    var client = try RespClient.init(testing.allocator, "127.0.0.1", 6379);
    defer client.deinit();

    // Try to delete non-existent key with IFDEQ
    const del_result = try client.sendCommandExpectInteger(&[_][]const u8{ "DELEX", "nonexistentkey", "IFDEQ", "somedigest" });
    try testing.expectEqual(@as(i64, 0), del_result);
}

test "DELEX IFDNE - returns 0 when key doesn't exist" {
    var server = try TestServer.start(testing.allocator);
    defer server.stop();

    var client = try RespClient.init(testing.allocator, "127.0.0.1", 6379);
    defer client.deinit();

    // Try to delete non-existent key with IFDNE
    const del_result = try client.sendCommandExpectInteger(&[_][]const u8{ "DELEX", "nonexistentkey", "IFDNE", "somedigest" });
    try testing.expectEqual(@as(i64, 0), del_result);
}

test "DELEX - newline in value with IFEQ" {
    var server = try TestServer.start(testing.allocator);
    defer server.stop();

    var client = try RespClient.init(testing.allocator, "127.0.0.1", 6379);
    defer client.deinit();

    // Set a value with newline
    const value_with_newline = "line1\nline2\nline3";
    const set_response = try client.sendCommand(&[_][]const u8{ "SET", "multilinekey", value_with_newline });
    defer testing.allocator.free(set_response);
    try testing.expectEqualStrings("+OK\r\n", set_response);

    // Delete with matching value containing newlines
    const del_result = try client.sendCommandExpectInteger(&[_][]const u8{ "DELEX", "multilinekey", "IFEQ", value_with_newline });
    try testing.expectEqual(@as(i64, 1), del_result);
}
