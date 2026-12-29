const std = @import("std");
const plain_client = @import("plain_client.zig");
const testing = std.testing;

// Integration tests for CLUSTER MYSHARDID command (Redis 7.2)
// Tests verify RESP protocol behavior end-to-end

test "CLUSTER MYSHARDID - returns 40-char bulk string" {
    var server = try plain_client.TestServer.start(testing.allocator);
    defer server.stop();
    var client = try server.connect();
    defer client.deinit();

    // Send CLUSTER MYSHARDID command
    const cmd: []const []const u8 = &.{ "CLUSTER", "MYSHARDID" };
    const response = try client.sendCommand(cmd);
    defer testing.allocator.free(response);

    // Should return bulk string: $40\r\n<40-char-hex>\r\n
    try testing.expect(response.len >= 47); // $40\r\n + 40 chars + \r\n
    try testing.expect(std.mem.startsWith(u8, response, "$40\r\n"));

    // Extract shard_id (skip "$40\r\n", take 40 chars)
    const shard_id = response[5..45];
    try testing.expectEqual(@as(usize, 40), shard_id.len);

    // Verify all characters are valid lowercase hex (0-9, a-f)
    for (shard_id) |char| {
        const is_valid = (char >= '0' and char <= '9') or (char >= 'a' and char <= 'f');
        try testing.expect(is_valid);
    }

    // Verify ends with \r\n
    try testing.expect(std.mem.endsWith(u8, response, "\r\n"));
}

test "CLUSTER MYSHARDID - wrong arity error" {
    var server = try plain_client.TestServer.start(testing.allocator);
    defer server.stop();
    var client = try server.connect();
    defer client.deinit();

    // Send CLUSTER MYSHARDID with extra argument
    const cmd: []const []const u8 = &.{ "CLUSTER", "MYSHARDID", "EXTRA" };
    const response = try client.sendCommand(cmd);
    defer testing.allocator.free(response);

    // Should return error with "wrong number of arguments"
    try testing.expect(std.mem.startsWith(u8, response, "-ERR wrong number of arguments"));
}

test "CLUSTER MYSHARDID - consistent across calls" {
    var server = try plain_client.TestServer.start(testing.allocator);
    defer server.stop();
    var client = try server.connect();
    defer client.deinit();

    // Send CLUSTER MYSHARDID first time
    const cmd: []const []const u8 = &.{ "CLUSTER", "MYSHARDID" };
    const response1 = try client.sendCommand(cmd);
    defer testing.allocator.free(response1);
    const shard_id1 = response1[5..45];

    // Send CLUSTER MYSHARDID second time
    const response2 = try client.sendCommand(cmd);
    defer testing.allocator.free(response2);
    const shard_id2 = response2[5..45];

    // Shard ID should be consistent across calls
    try testing.expectEqualSlices(u8, shard_id1, shard_id2);
}

test "CLUSTER MYSHARDID - different from CLUSTER MYID" {
    var server = try plain_client.TestServer.start(testing.allocator);
    defer server.stop();
    var client = try server.connect();
    defer client.deinit();

    // Get node ID via CLUSTER MYID
    const myid_cmd: []const []const u8 = &.{ "CLUSTER", "MYID" };
    const myid_response = try client.sendCommand(myid_cmd);
    defer testing.allocator.free(myid_response);
    const node_id = myid_response[5..45];

    // Get shard ID via CLUSTER MYSHARDID
    const myshardid_cmd: []const []const u8 = &.{ "CLUSTER", "MYSHARDID" };
    const myshardid_response = try client.sendCommand(myshardid_cmd);
    defer testing.allocator.free(myshardid_response);
    const shard_id = myshardid_response[5..45];

    // For a standalone master, node_id and shard_id should be different
    // (they are independently generated random values)
    // Note: In rare cases they COULD be equal (1 in 2^160 chance), but we check != here
    // as it's the expected behavior for independent random generation
    const are_different = !std.mem.eql(u8, node_id, shard_id);
    try testing.expect(are_different);
}
