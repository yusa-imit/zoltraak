//! Three Sentinels of redis-server look after a primary of zoltraak and its two replicas. When the
//! primary is gone, one of the others has to take its place with all data, the third one has to
//! follow that, and so has the old one when it comes back.

const std = @import("std");
const Reply = @import("connection.zig").Reply;
const Server = @import("server.zig").Server;
const freePort = @import("server.zig").freePort;

const Allocator = std.mem.Allocator;
const Io = std.Io;

/// How often to look whether something has happened, and how often at most.
const poll_interval: Io.Duration = .fromMilliseconds(50);
const polls_max = 1200;

/// A server that has not answered for a second is gone.
const settings =
    \\sentinel monitor zoltraak 127.0.0.1 {d} 2
    \\sentinel down-after-milliseconds zoltraak 1000
    \\sentinel failover-timeout zoltraak 5000
    \\
;

const keys_count = 1000;

/// `path` is that of zoltraak.
pub fn check(io: Io, arena: Allocator, path: []const u8, writer: *Io.Writer) !void {
    var self: Check = .{ .io = io, .arena = arena };
    var servers: [3]Server = undefined;
    try servers[0].start(io, arena, try freePort(io), &.{path});
    defer servers[0].stop(io);
    const primary = try std.fmt.allocPrint(arena, "127.0.0.1 {d}", .{servers[0].port});
    for (servers[1..], 1..) |*server, place| {
        errdefer for (servers[1..place]) |*other| other.stop(io);
        try server.start(io, arena, try freePort(io), &.{ path, "--replicaof", primary });
    }
    defer for (servers[1..]) |*server| server.stop(io);
    var sentinels: [3]Server = undefined;
    const file: Io.Dir.WriteFileOptions = .{
        .sub_path = "sentinel.conf",
        .data = try std.fmt.allocPrint(arena, settings, .{servers[0].port}),
    };
    for (&sentinels, 0..) |*sentinel, place| {
        errdefer for (sentinels[0..place]) |*other| other.stop(io);
        const argv = &.{ "redis-server", file.sub_path, "--sentinel" };
        try sentinel.startWith(io, arena, try freePort(io), argv, file);
    }
    defer for (&sentinels) |*sentinel| sentinel.stop(io);

    for (&sentinels) |*sentinel| try self.awaitMeeting(sentinel);
    for (0..keys_count) |number| {
        const key = try std.fmt.allocPrint(arena, "key:{d}", .{number});
        _ = try servers[0].connection.ask(arena, &.{ "SET", key, "value" });
    }
    const reached = try servers[0].connection.ask(arena, &.{ "WAIT", "2", "10000" });
    if (reached != .integer or reached.integer != 2) return error.ReplicaBehind;

    servers[0].kill(io);
    const start = Io.Clock.awake.now(io);
    const place = try self.awaitNewPrimary(&sentinels, &servers);
    const elapsed_ms = start.durationTo(Io.Clock.awake.now(io)).toMilliseconds();
    const new = &servers[place];
    const other = &servers[3 - place];
    try self.awaitKeys(new, "master", keys_count);
    const reply = try self.askAnew(new, &.{ "SET", "one more", "value" });
    if (reply != .status) return error.NoPrimary;
    try self.awaitKeys(other, "slave", keys_count + 1);

    try servers[0].start(io, arena, servers[0].port, &.{path});
    try self.awaitKeys(&servers[0], "slave", keys_count + 1);
    try writer.print("Another server led after {d} ms, and the old one follows it\n", .{elapsed_ms});
    try writer.flush();
}

const Check = struct {
    io: Io,
    arena: Allocator,

    /// Wait until a Sentinel knows of the two others and of both replicas.
    fn awaitMeeting(self: *const Check, sentinel: *Server) !void {
        for (0..polls_max) |_| {
            const command = &.{ "SENTINEL", "MASTER", "zoltraak" };
            const fields = (try sentinel.connection.ask(self.arena, command)).array;
            var found_count: usize = 0;
            var index: usize = 0;
            while (index + 1 < fields.len) : (index += 2) {
                for ([_][]const u8{ "num-other-sentinels", "num-slaves" }) |name| {
                    if (!std.mem.eql(u8, name, fields[index].text)) continue;
                    found_count += @intFromBool(std.mem.eql(u8, "2", fields[index + 1].text));
                }
            }
            if (found_count == 2) return;
            try self.io.sleep(poll_interval, .awake);
        }
        return error.SentinelAlone;
    }

    /// Wait until all Sentinels say the same new primary, and return its place.
    fn awaitNewPrimary(self: *const Check, sentinels: []Server, servers: *[3]Server) !usize {
        for (0..polls_max) |_| {
            var votes: [servers.len]usize = @splat(0);
            for (sentinels) |*sentinel| {
                const command = &.{ "SENTINEL", "GET-MASTER-ADDR-BY-NAME", "zoltraak" };
                const address = (try sentinel.connection.ask(self.arena, command)).array;
                const port = try std.fmt.parseInt(u16, address[1].text, 10);
                for (servers, &votes) |*server, *count| count.* += @intFromBool(server.port == port);
            }
            for (votes[1..], 1..) |count, place| if (count == sentinels.len) return place;
            try self.io.sleep(poll_interval, .awake);
        }
        return error.NoNewPrimary;
    }

    /// A Sentinel ends all connections of a server that gets another role.
    fn askAnew(self: *const Check, server: *Server, words: []const []const u8) !Reply {
        server.connection.close();
        try server.connection.open(self.io, server.port);
        return server.connection.ask(self.arena, words);
    }

    /// Wait until a server has that role and so many keys.
    fn awaitKeys(self: *const Check, server: *Server, role: []const u8, count: i64) !void {
        for (0..polls_max) |_| {
            const now = (try self.askAnew(server, &.{"ROLE"})).array[0].text;
            const size = (try self.askAnew(server, &.{"DBSIZE"})).integer;
            if (std.mem.eql(u8, role, now) and size == count) return;
            try self.io.sleep(poll_interval, .awake);
        }
        return error.NotFollowed;
    }
};
