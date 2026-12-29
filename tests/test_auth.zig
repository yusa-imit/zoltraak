const std = @import("std");
const plain_client = @import("plain_client.zig");
const testing = std.testing;

// Integration test for AUTH command
// Tests AUTH command behavior with a real server connection
test "AUTH command integration" {
    var server = try plain_client.TestServer.start(testing.allocator);
    defer server.stop();
    var client = try server.connect();
    defer client.deinit();

    // Test 1: AUTH without a password that anybody has set is a mistake of the client
    {
        const auth_cmd: []const []const u8 = &.{ "AUTH", "password" };
        const response = try client.sendCommand(auth_cmd);
        defer testing.allocator.free(response);

        try testing.expect(std.mem.startsWith(u8, response, "-ERR AUTH <password> called without"));
    }

    // Test 2: PING should work after AUTH
    {
        const ping_cmd: []const []const u8 = &.{ "PING" };
        const response = try client.sendCommand(ping_cmd);
        defer testing.allocator.free(response);

        // Should return +PONG
        try testing.expectEqualStrings("+PONG\r\n", response);
    }
}

// Test AUTH with wrong credentials
test "AUTH command with wrong credentials" {
    var server = try plain_client.TestServer.start(testing.allocator);
    defer server.stop();
    var client = try server.connect();
    defer client.deinit();

    // Note: This test would need a user with a password to be useful
    // For now, it documents the expected error format

    // AUTH with non-existent user
    const auth_cmd: []const []const u8 = &.{ "AUTH", "nonexistent", "wrongpass" };
    const response = try client.sendCommand(auth_cmd);
    defer testing.allocator.free(response);

    // Should return -WRONGPASS error
    try testing.expect(std.mem.startsWith(u8, response, "-WRONGPASS"));
}
