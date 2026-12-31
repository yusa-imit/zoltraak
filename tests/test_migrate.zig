//! MIGRATE: keys go from one server to another, and are never in none of the two.

const std = @import("std");
const testing = std.testing;
const answers = @import("answers.zig");
const running_server = @import("running_server.zig");

const Io = std.Io;
const Running = running_server.Running;

/// Two servers, and a client of each.
const Pair = struct {
    from: Running,
    to: Running,
    source: Io.net.Stream,
    target: Io.net.Stream,

    fn start(self: *Pair) !void {
        try self.from.start();
        errdefer self.from.deinit();
        try self.to.start();
        errdefer self.to.deinit();
        self.source = try self.from.connect();
        errdefer self.source.close(testing.io);
        self.target = try self.to.connect();
    }

    fn deinit(self: *Pair) void {
        self.target.close(testing.io);
        self.source.close(testing.io);
        self.to.deinit();
        self.from.deinit();
    }

    /// `line` is MIGRATE without its address.
    fn expectAnswer(self: *Pair, line: []const u8, answer: []const u8) !void {
        var buffer: [256]u8 = undefined;
        const command = try std.fmt.bufPrint(&buffer, "MIGRATE 127.0.0.1 {d} {s}", .{
            self.to.port, line,
        });
        try answers.expect(self.source, &.{.{ command, answer }});
    }
};

test "MIGRATE moves a key with its type and time, or copies it" {
    var pair: Pair = undefined;
    try pair.start();
    defer pair.deinit();
    try answers.expect(pair.source, &.{
        .{ "RPUSH moved a b c", "3" },
        .{ "PEXPIRE moved 90000000", "1" },
        .{ "SET copied v", "OK" },
    });
    try pair.expectAnswer("nobody 0 1000", "NOKEY");
    try pair.expectAnswer("moved 0 1000", "OK");
    try pair.expectAnswer("copied 3 1000 COPY", "OK");
    var buffer: [64]u8 = undefined;
    const by_name = "MIGRATE localhost {d} copied 3 1000 COPY REPLACE";
    try answers.expect(pair.source, &.{
        .{ try std.fmt.bufPrint(&buffer, by_name, .{pair.to.port}), "OK" },
        .{ "EXISTS moved", "0" },
        .{ "GET copied", "v" },
    });
    try answers.expect(pair.target, &.{
        .{ "LRANGE moved 0 -1", "[a b c]" },
        .{ "EXPIRE moved 80000 LT", "1" },
        .{ "EXPIRE moved 80000 NX", "0" },
        .{ "EXISTS copied", "0" },
        .{ "SELECT 3", "OK" },
        .{ "GET copied", "v" },
        .{ "PERSIST copied", "0" },
    });
}

test "a key that the other server refuses stays, and the others move" {
    var pair: Pair = undefined;
    try pair.start();
    defer pair.deinit();
    const busy = "ERR Target instance replied with error: BUSYKEY Target key name already exists.";
    try answers.expect(pair.source, &.{.{ "MSET a 1 b 2 c 3", "OK" }});
    try answers.expect(pair.target, &.{.{ "SET b other", "OK" }});
    try pair.expectAnswer(" 0 1000 KEYS a b nobody c a", busy);
    try answers.expect(pair.source, &.{.{ "MGET a b c", "[nil 2 nil]" }});
    try answers.expect(pair.target, &.{.{ "MGET a b c", "[1 other 3]" }});
    try pair.expectAnswer("b 0 1000 REPLACE", "OK");
    try answers.expect(pair.source, &.{.{ "DBSIZE", "0" }});
    try answers.expect(pair.target, &.{.{ "GET b", "2" }});
}

test "MIGRATE logs in, and says why nothing has moved" {
    var pair: Pair = undefined;
    try pair.start();
    defer pair.deinit();
    const failed = "ERR Target instance replied with error: ";
    try answers.expect(pair.source, &.{.{ "MSET a 1 b 2", "OK" }});
    try answers.expect(pair.target, &.{
        .{ "ACL SETUSER mover on >secret ~* +@all", "OK" },
        .{ "CONFIG SET requirepass word", "OK" },
    });
    try pair.expectAnswer("a 0 1000", failed ++ "NOAUTH");
    try pair.expectAnswer("a 0 1000 AUTH wrong", failed ++ "WRONGPASS");
    try pair.expectAnswer("a 99 1000 AUTH word", failed ++ "ERR DB index is out of range");
    try pair.expectAnswer("a 0 1000 AUTH", "ERR syntax error");
    try pair.expectAnswer("a 0 1000 AUTH2 mover", "ERR syntax error");
    try pair.expectAnswer("a 0 1000 NOPE", "ERR syntax error");
    try pair.expectAnswer("a x 1000", "ERR value is not an integer or out of range");
    try pair.expectAnswer("a 0 x", "ERR value is not an integer or out of range");
    try pair.expectAnswer("a 0 1000 KEYS b", "ERR When using MIGRATE KEYS option");
    try answers.expect(pair.source, &.{
        .{ "MIGRATE 127.0.0.1 1 a 0 1000", "IOERR error or timeout connecting to target instance" },
        .{ "MIGRATE 127.0.0.1 x a 0 1000", "IOERR error or timeout" },
        .{ "MGET a b", "[1 2]" },
    });
    try pair.expectAnswer("a 0 1000 AUTH word", "OK");
    try pair.expectAnswer("b 0 0 AUTH2 mover secret", "OK");
    try answers.expect(pair.source, &.{.{ "DBSIZE", "0" }});
}

test "MIGRATE gives up on a server that says nothing, and the key stays" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    // Connections come in, and nobody serves them
    const address: Io.net.IpAddress = .{ .ip4 = .loopback(0) };
    var silent = try address.listen(testing.io, .{});
    defer silent.deinit(testing.io);
    var buffer: [64]u8 = undefined;
    const command = try std.fmt.bufPrint(&buffer, "MIGRATE 127.0.0.1 {d} a 0 50", .{
        silent.socket.address.getPort(),
    });
    try answers.expect(client, &.{
        .{ "SET a 1", "OK" },
        .{ command, "IOERR error or timeout talking to target instance" },
        .{ "GET a", "1" },
    });
}
