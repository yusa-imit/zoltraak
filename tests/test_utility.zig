const std = @import("std");
const streams = @import("stream_helpers.zig");
const testing = std.testing;
const net = std.Io.net;
const protocol = @import("../src/protocol/parser.zig");

/// Integration tests for utility commands (ECHO, QUIT, TIME, LASTSAVE, MONITOR, DEBUG)

test "ECHO command - returns message" {
    const allocator = testing.allocator;

    const address = try net.IpAddress.parse("127.0.0.1", 6379);
    const stream = try streams.connect(address);
    defer stream.close(std.testing.io);

    // Send ECHO command
    try streams.write_all(stream, "*2\r\n$4\r\nECHO\r\n$11\r\nHello World\r\n");

    // Read response
    var buf: [1024]u8 = undefined;
    const n = try streams.read_some(stream, &buf);
    const response = buf[0..n];

    // Should return bulk string
    try testing.expectEqualStrings("$11\r\nHello World\r\n", response);
}

test "ECHO command - wrong number of arguments" {
    const allocator = testing.allocator;

    const address = try net.IpAddress.parse("127.0.0.1", 6379);
    const stream = try streams.connect(address);
    defer stream.close(std.testing.io);

    // Send ECHO command with no argument
    try streams.write_all(stream, "*1\r\n$4\r\nECHO\r\n");

    // Read response
    var buf: [1024]u8 = undefined;
    const n = try streams.read_some(stream, &buf);
    const response = buf[0..n];

    // Should return error
    try testing.expect(std.mem.startsWith(u8, response, "-ERR wrong number of arguments"));
}

test "QUIT command - returns OK" {
    const allocator = testing.allocator;

    const address = try net.IpAddress.parse("127.0.0.1", 6379);
    const stream = try streams.connect(address);
    defer stream.close(std.testing.io);

    // Send QUIT command
    try streams.write_all(stream, "*1\r\n$4\r\nQUIT\r\n");

    // Read response
    var buf: [1024]u8 = undefined;
    const n = try streams.read_some(stream, &buf);
    const response = buf[0..n];

    // Should return +OK
    try testing.expectEqualStrings("+OK\r\n", response);
}

test "TIME command - returns array of two integers" {
    const allocator = testing.allocator;

    const address = try net.IpAddress.parse("127.0.0.1", 6379);
    const stream = try streams.connect(address);
    defer stream.close(std.testing.io);

    // Send TIME command
    try streams.write_all(stream, "*1\r\n$4\r\nTIME\r\n");

    // Read response
    var buf: [1024]u8 = undefined;
    const n = try streams.read_some(stream, &buf);
    const response = buf[0..n];

    // Should return array of 2 elements
    try testing.expect(std.mem.startsWith(u8, response, "*2\r\n"));

    // Should contain two bulk strings (seconds and microseconds)
    try testing.expect(std.mem.indexOf(u8, response, "$") != null);
}

test "LASTSAVE command - returns integer timestamp" {
    const allocator = testing.allocator;

    const address = try net.IpAddress.parse("127.0.0.1", 6379);
    const stream = try streams.connect(address);
    defer stream.close(std.testing.io);

    // Send LASTSAVE command
    try streams.write_all(stream, "*1\r\n$8\r\nLASTSAVE\r\n");

    // Read response
    var buf: [1024]u8 = undefined;
    const n = try streams.read_some(stream, &buf);
    const response = buf[0..n];

    // Should return integer
    try testing.expect(std.mem.startsWith(u8, response, ":"));
}

test "MONITOR command - returns OK (stub)" {
    const allocator = testing.allocator;

    const address = try net.IpAddress.parse("127.0.0.1", 6379);
    const stream = try streams.connect(address);
    defer stream.close(std.testing.io);

    // Send MONITOR command
    try streams.write_all(stream, "*1\r\n$7\r\nMONITOR\r\n");

    // Read response
    var buf: [1024]u8 = undefined;
    const n = try streams.read_some(stream, &buf);
    const response = buf[0..n];

    // Should return +OK (stub implementation)
    try testing.expectEqualStrings("+OK\r\n", response);
}

test "DEBUG OBJECT command - shows object info" {
    const allocator = testing.allocator;

    const address = try net.IpAddress.parse("127.0.0.1", 6379);
    const stream = try streams.connect(address);
    defer stream.close(std.testing.io);

    // Set a key first
    try streams.write_all(stream, "*3\r\n$3\r\nSET\r\n$7\r\ntestkey\r\n$9\r\ntestvalue\r\n");
    var buf: [1024]u8 = undefined;
    _ = try streams.read_some(stream, &buf);

    // Send DEBUG OBJECT command
    try streams.write_all(stream, "*3\r\n$5\r\nDEBUG\r\n$6\r\nOBJECT\r\n$7\r\ntestkey\r\n");

    // Read response
    const n = try streams.read_some(stream, &buf);
    const response = buf[0..n];

    // Should return bulk string containing type info
    try testing.expect(std.mem.startsWith(u8, response, "$"));
    try testing.expect(std.mem.indexOf(u8, response, "string") != null);
}

test "DEBUG OBJECT command - key not found" {
    const allocator = testing.allocator;

    const address = try net.IpAddress.parse("127.0.0.1", 6379);
    const stream = try streams.connect(address);
    defer stream.close(std.testing.io);

    // Send DEBUG OBJECT command for non-existent key
    try streams.write_all(stream, "*3\r\n$5\r\nDEBUG\r\n$6\r\nOBJECT\r\n$11\r\nnonexistent\r\n");

    // Read response
    var buf: [1024]u8 = undefined;
    const n = try streams.read_some(stream, &buf);
    const response = buf[0..n];

    // Should return error
    try testing.expect(std.mem.startsWith(u8, response, "-ERR no such key"));
}

test "DEBUG HELP command - returns help text" {
    const allocator = testing.allocator;

    const address = try net.IpAddress.parse("127.0.0.1", 6379);
    const stream = try streams.connect(address);
    defer stream.close(std.testing.io);

    // Send DEBUG HELP command
    try streams.write_all(stream, "*2\r\n$5\r\nDEBUG\r\n$4\r\nHELP\r\n");

    // Read response
    var buf: [1024]u8 = undefined;
    const n = try streams.read_some(stream, &buf);
    const response = buf[0..n];

    // Should return bulk string with help text
    try testing.expect(std.mem.startsWith(u8, response, "$"));
    try testing.expect(std.mem.indexOf(u8, response, "OBJECT") != null);
}

test "SHUTDOWN command - accepts SAVE modifier" {
    const allocator = testing.allocator;

    const address = try net.IpAddress.parse("127.0.0.1", 6379);
    const stream = try streams.connect(address);
    defer stream.close(std.testing.io);

    // Send SHUTDOWN SAVE command (note: won't actually shut down, just acknowledges)
    try streams.write_all(stream, "*2\r\n$8\r\nSHUTDOWN\r\n$4\r\nSAVE\r\n");

    // Read response
    var buf: [1024]u8 = undefined;
    const n = try streams.read_some(stream, &buf);
    const response = buf[0..n];

    // Should return +OK
    try testing.expectEqualStrings("+OK\r\n", response);
}

test "SHUTDOWN command - accepts NOSAVE modifier" {
    const allocator = testing.allocator;

    const address = try net.IpAddress.parse("127.0.0.1", 6379);
    const stream = try streams.connect(address);
    defer stream.close(std.testing.io);

    // Send SHUTDOWN NOSAVE command
    try streams.write_all(stream, "*2\r\n$8\r\nSHUTDOWN\r\n$6\r\nNOSAVE\r\n");

    // Read response
    var buf: [1024]u8 = undefined;
    const n = try streams.read_some(stream, &buf);
    const response = buf[0..n];

    // Should return +OK
    try testing.expectEqualStrings("+OK\r\n", response);
}

test "SHUTDOWN command - rejects invalid modifier" {
    const allocator = testing.allocator;

    const address = try net.IpAddress.parse("127.0.0.1", 6379);
    const stream = try streams.connect(address);
    defer stream.close(std.testing.io);

    // Send SHUTDOWN with invalid modifier
    try streams.write_all(stream, "*2\r\n$8\r\nSHUTDOWN\r\n$7\r\nINVALID\r\n");

    // Read response
    var buf: [1024]u8 = undefined;
    const n = try streams.read_some(stream, &buf);
    const response = buf[0..n];

    // Should return error
    try testing.expect(std.mem.startsWith(u8, response, "-ERR syntax error"));
}

test "SELECT command - database 0 is accepted" {
    const allocator = testing.allocator;

    const address = try net.IpAddress.parse("127.0.0.1", 6379);
    const stream = try streams.connect(address);
    defer stream.close(std.testing.io);

    // Send SELECT 0 command
    try streams.write_all(stream, "*2\r\n$6\r\nSELECT\r\n$1\r\n0\r\n");

    // Read response
    var buf: [1024]u8 = undefined;
    const n = try streams.read_some(stream, &buf);
    const response = buf[0..n];

    // Should return +OK
    try testing.expectEqualStrings("+OK\r\n", response);
}

test "SELECT command - other databases are rejected" {
    const allocator = testing.allocator;

    const address = try net.IpAddress.parse("127.0.0.1", 6379);
    const stream = try streams.connect(address);
    defer stream.close(std.testing.io);

    // Send SELECT 1 command
    try streams.write_all(stream, "*2\r\n$6\r\nSELECT\r\n$1\r\n1\r\n");

    // Read response
    var buf: [1024]u8 = undefined;
    const n = try streams.read_some(stream, &buf);
    const response = buf[0..n];

    // Should return error
    try testing.expect(std.mem.startsWith(u8, response, "-ERR DB index is out of range"));
}

test "SELECT command - negative index rejected" {
    const allocator = testing.allocator;

    const address = try net.IpAddress.parse("127.0.0.1", 6379);
    const stream = try streams.connect(address);
    defer stream.close(std.testing.io);

    // Send SELECT -1 command
    try streams.write_all(stream, "*2\r\n$6\r\nSELECT\r\n$2\r\n-1\r\n");

    // Read response
    var buf: [1024]u8 = undefined;
    const n = try streams.read_some(stream, &buf);
    const response = buf[0..n];

    // Should return error
    try testing.expect(std.mem.startsWith(u8, response, "-ERR DB index is out of range"));
}

test "SELECT command - invalid argument" {
    const allocator = testing.allocator;

    const address = try net.IpAddress.parse("127.0.0.1", 6379);
    const stream = try streams.connect(address);
    defer stream.close(std.testing.io);

    // Send SELECT with non-numeric argument
    try streams.write_all(stream, "*2\r\n$6\r\nSELECT\r\n$3\r\nabc\r\n");

    // Read response
    var buf: [1024]u8 = undefined;
    const n = try streams.read_some(stream, &buf);
    const response = buf[0..n];

    // Should return error
    try testing.expect(std.mem.startsWith(u8, response, "-ERR value is not an integer or out of range"));
}

test "SELECT command - wrong number of arguments" {
    const allocator = testing.allocator;

    const address = try net.IpAddress.parse("127.0.0.1", 6379);
    const stream = try streams.connect(address);
    defer stream.close(std.testing.io);

    // Send SELECT with no argument
    try streams.write_all(stream, "*1\r\n$6\r\nSELECT\r\n");

    // Read response
    var buf: [1024]u8 = undefined;
    const n = try streams.read_some(stream, &buf);
    const response = buf[0..n];

    // Should return error
    try testing.expect(std.mem.startsWith(u8, response, "-ERR wrong number of arguments"));
}

test "SELECT command - data persists across SELECT 0" {
    const allocator = testing.allocator;

    const address = try net.IpAddress.parse("127.0.0.1", 6379);
    const stream = try streams.connect(address);
    defer stream.close(std.testing.io);

    var buf: [1024]u8 = undefined;

    // Set a key
    try streams.write_all(stream, "*3\r\n$3\r\nSET\r\n$7\r\nselectkey\r\n$10\r\nselectval\r\n");
    _ = try streams.read_some(stream, &buf);

    // SELECT 0 (should be no-op)
    try streams.write_all(stream, "*2\r\n$6\r\nSELECT\r\n$1\r\n0\r\n");
    const n1 = try streams.read_some(stream, &buf);
    try testing.expectEqualStrings("+OK\r\n", buf[0..n1]);

    // Verify key still exists
    try streams.write_all(stream, "*2\r\n$3\r\nGET\r\n$9\r\nselectkey\r\n");
    const n2 = try streams.read_some(stream, &buf);
    const response = buf[0..n2];
    try testing.expectEqualStrings("$10\r\nselectval\r\n", response);

    // Cleanup
    try streams.write_all(stream, "*2\r\n$3\r\nDEL\r\n$9\r\nselectkey\r\n");
    _ = try streams.read_some(stream, &buf);
}

// ── DEBUG command integration tests ───────────────────────────────────────────

test "DEBUG SET-ACTIVE-EXPIRE - toggle active expiration" {
    const allocator = testing.allocator;

    const address = try net.IpAddress.parse("127.0.0.1", 6379);
    const stream = try streams.connect(address);
    defer stream.close(std.testing.io);

    var buf: [1024]u8 = undefined;

    // Disable active expiration
    try streams.write_all(stream, "*3\r\n$5\r\nDEBUG\r\n$18\r\nSET-ACTIVE-EXPIRE\r\n$1\r\n0\r\n");
    const n1 = try streams.read_some(stream, &buf);
    try testing.expectEqualStrings(":0\r\n", buf[0..n1]);

    // Enable active expiration
    try streams.write_all(stream, "*3\r\n$5\r\nDEBUG\r\n$18\r\nSET-ACTIVE-EXPIRE\r\n$1\r\n1\r\n");
    const n2 = try streams.read_some(stream, &buf);
    try testing.expectEqualStrings(":1\r\n", buf[0..n2]);
}

test "DEBUG SLEEP - sleeps for specified duration" {
    const allocator = testing.allocator;

    const address = try net.IpAddress.parse("127.0.0.1", 6379);
    const stream = try streams.connect(address);
    defer stream.close(std.testing.io);

    const start = std.Io.Clock.real.now(std.testing.io).toMilliseconds();

    // Sleep for 0.1 seconds (100ms)
    try streams.write_all(stream, "*3\r\n$5\r\nDEBUG\r\n$5\r\nSLEEP\r\n$3\r\n0.1\r\n");

    var buf: [1024]u8 = undefined;
    const n = try streams.read_some(stream, &buf);
    const elapsed = std.Io.Clock.real.now(std.testing.io).toMilliseconds() - start;

    try testing.expectEqualStrings("+OK\r\n", buf[0..n]);
    try testing.expect(elapsed >= 100); // At least 100ms
}

test "DEBUG POPULATE - creates test keys" {
    const allocator = testing.allocator;

    const address = try net.IpAddress.parse("127.0.0.1", 6379);
    const stream = try streams.connect(address);
    defer stream.close(std.testing.io);

    var buf: [1024]u8 = undefined;

    // Populate 5 keys with prefix "dbgtest:" and size 16
    try streams.write_all(stream, "*5\r\n$5\r\nDEBUG\r\n$8\r\nPOPULATE\r\n$1\r\n5\r\n$8\r\ndbgtest:\r\n$2\r\n16\r\n");
    const n1 = try streams.read_some(stream, &buf);
    try testing.expectEqualStrings("+OK\r\n", buf[0..n1]);

    // Check that key exists
    try streams.write_all(stream, "*2\r\n$3\r\nGET\r\n$9\r\ndbgtest:0\r\n");
    const n2 = try streams.read_some(stream, &buf);
    const response = buf[0..n2];
    try testing.expect(std.mem.startsWith(u8, response, "$16\r\n")); // Size 16

    // Cleanup
    try streams.write_all(stream, "*6\r\n$3\r\nDEL\r\n$9\r\ndbgtest:0\r\n$9\r\ndbgtest:1\r\n$9\r\ndbgtest:2\r\n$9\r\ndbgtest:3\r\n$9\r\ndbgtest:4\r\n");
    _ = try streams.read_some(stream, &buf);
}

test "DEBUG CHANGE-REPL-ID - returns OK (stub)" {
    const allocator = testing.allocator;

    const address = try net.IpAddress.parse("127.0.0.1", 6379);
    const stream = try streams.connect(address);
    defer stream.close(std.testing.io);

    // Send DEBUG CHANGE-REPL-ID command
    try streams.write_all(stream, "*2\r\n$5\r\nDEBUG\r\n$14\r\nCHANGE-REPL-ID\r\n");

    var buf: [1024]u8 = undefined;
    const n = try streams.read_some(stream, &buf);
    try testing.expectEqualStrings("+OK\r\n", buf[0..n]);
}
