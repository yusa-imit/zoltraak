//! The link of a replica to its primary, on the side of the replica.
//!
//! A task connects, takes the data of the primary in place of its own, and applies the commands
//! that the primary sends from then on. When the link ends, for whatever reason, the task begins
//! again, and goes on where it was. If the primary does not know any more what has come since, the
//! task takes all data anew. That goes on until someone cancels it, which REPLICAOF does, and the
//! end of the server.
//!
//! The task has the turn only while it replaces the data and for one command at a time, so nobody
//! waits for a primary that is slow or does not answer. Until the data is there, clients read what
//! the replica had before, and see in INFO and ROLE that the link is down.

const std = @import("std");
const Allocator = std.mem.Allocator;
const Io = std.Io;
const Stream = Io.net.Stream;

const Aof = @import("storage/aof.zig").Aof;
const Lsn = @import("storage/aof.zig").Lsn;
const clock = @import("utils/clock.zig");
const commands = @import("commands/strings.zig");
const protocol = @import("protocol/parser.zig");
const reply_line = @import("network/reply_line.zig");
const RequestReader = @import("network/request.zig").RequestReader;
const Persistence = @import("storage/persistence.zig").Persistence;
const replid_len = @import("storage/replication.zig").REPLID_LEN;
const Server = @import("server.zig").Server;
const stream_io = @import("network/stream_io.zig");

/// How long to wait before the next try.
const pause: Io.Duration = .fromSeconds(1);

/// How often the primary learns how much the replica has, and not only when it asks.
const ack_interval_ms = 1000;

/// Memory that is kept from one command to the next.
const arena_kept_max = 64 * 1024;

/// Begin, if this server is a replica and has not begun yet. Whoever calls this has the turn, or
/// no client is connected yet.
pub fn start(server: *Server) void {
    const repl = &server.repl;
    if (repl.follower != null or repl.role != .replica or repl.group != null) return;
    const host = server.allocator.dupe(u8, repl.primary_host orelse return) catch {
        return std.log.warn("Replication: out of memory, the next command tries again", .{});
    };
    repl.follower = server.io.concurrent(run, .{ server, host, repl.primary_port }) catch {
        server.allocator.free(host);
        return std.log.warn("Replication: no task for it, the next command tries again", .{});
    };
}

fn run(server: *Server, host: []const u8, port: u16) void {
    defer server.allocator.free(host);
    var err_logged: ?anyerror = null;
    var progress: Progress = .init(server.allocator);
    defer progress.deinit();
    while (true) {
        const start_ms = clock.awake_ms(server.io);
        follow(server, host, port, &progress) catch |err| {
            if (err == error.Canceled) return;
            // Not every second while the primary is not there
            const is_news = @as(?anyerror, err) != err_logged or server.repl.link == .up;
            if (is_news) std.log.warn(
                "Replication: no link to the primary {s}:{d}: {t}. Trying again every second.",
                .{ host, port, err },
            );
            err_logged = err;
        };
        setState(server, .down) catch return;
        // A link that was good for a while is worth another try at once
        const lasted: Io.Duration = .fromMilliseconds(clock.awake_ms(server.io) - start_ms);
        if (lasted.nanoseconds < pause.nanoseconds) server.io.sleep(pause, .awake) catch return;
    }
}

/// What one link leaves to the next, so that it can go on in the stream of the primary.
const Progress = struct {
    /// Whether the data is that of the primary up to `repl_offset`, and no command more or less.
    is_exact: bool = false,
    /// The database that the last command was for.
    database: u16 = 0,
    /// When the commands that follow ran on the primary.
    time_ms: ?i64 = null,
    /// A transaction may have begun.
    tx: commands.TxState,

    fn init(gpa: Allocator) Progress {
        return .{ .tx = .init(gpa) };
    }

    fn deinit(self: *Progress) void {
        self.tx.deinit();
    }

    /// All data is there anew.
    fn restart(self: *Progress) void {
        self.tx.reset();
        self.* = .{ .is_exact = true, .tx = self.tx };
    }
};

const State = @import("storage/replication.zig").LinkState;

fn setState(server: *Server, state: State) Io.Cancelable!void {
    try server.turn.take();
    defer server.turn.pass();
    server.repl.link = state;
}

/// One link from its beginning to its end, which is always an error.
fn follow(server: *Server, host: []const u8, port: u16, progress: *Progress) !noreturn {
    const io = server.io;
    try setState(server, .connecting);
    const stream = try connect(io, host, port);
    defer stream.close(io);

    var arena_state: std.heap.ArenaAllocator = .init(server.allocator);
    defer arena_state.deinit();
    var primary: Primary = .{
        .server = server,
        .stream = stream,
        .progress = progress,
        .wait = seconds(server.state.config.count("repl-timeout")),
    };
    try primary.shakeHands(arena_state.allocator());
    try setState(server, .syncing);
    try primary.catchUp(arena_state.allocator());
    _ = arena_state.reset(.free_all);
    try primary.applyCommands(&arena_state);
}

fn connect(io: Io, host: []const u8, port: u16) !Stream {
    if (Io.net.IpAddress.parse(host, port)) |address| {
        return address.connect(io, .{ .mode = .stream });
    } else |_| {
        const name = try Io.net.HostName.init(host);
        return name.connect(io, port, .{ .mode = .stream });
    }
}

fn seconds(count: u64) Io.Timeout {
    const raw: Io.Duration = .fromSeconds(@intCast(@min(count, std.math.maxInt(i32))));
    return .{ .duration = .{ .raw = raw, .clock = .awake } };
}

/// The primary, as long as one link to it lasts.
const Primary = struct {
    server: *Server,
    stream: Stream,
    progress: *Progress,
    /// How long it may send nothing. It sends a PING now and then if there is nothing else.
    wait: Io.Timeout,

    /// Send a command and return the line that answers it, without its end.
    fn ask(self: *Primary, arena: Allocator, words: []const []const u8) ![]const u8 {
        var request: std.ArrayList(u8) = .empty;
        try request.print(arena, "*{d}\r\n", .{words.len});
        for (words) |word| try request.print(arena, "${d}\r\n{s}\r\n", .{ word.len, word });
        try stream_io.write_all(self.server.io, self.stream, request.items);
        return self.line(arena);
    }

    fn line(self: *Primary, arena: Allocator) ![]const u8 {
        const io = self.server.io;
        const text = try reply_line.read_reply_line(io, arena, self.stream, self.wait);
        return std.mem.trimEnd(u8, text, "\r\n");
    }

    fn expectOk(self: *Primary, arena: Allocator, words: []const []const u8) !void {
        const reply = try self.ask(arena, words);
        if (std.mem.eql(u8, reply, "+OK")) return;
        std.log.warn("Replication: the primary answers {s} with: {s}", .{ words[0], reply });
        return error.HandshakeFailed;
    }

    /// Say who we are.
    fn shakeHands(self: *Primary, arena: Allocator) !void {
        const config = self.server.state.config;
        const user = try config.text(arena, "masteruser") orelse "";
        const password = try config.text(arena, "masterauth") orelse "";
        if (user.len > 0) {
            try self.expectOk(arena, &.{ "AUTH", user, password });
        } else if (password.len > 0) {
            try self.expectOk(arena, &.{ "AUTH", password });
        }
        const pong = try self.ask(arena, &.{"PING"});
        if (!std.mem.eql(u8, pong, "+PONG")) {
            std.log.warn("Replication: the primary answers PING with: {s}", .{pong});
            return error.HandshakeFailed;
        }
        const port = try std.fmt.allocPrint(arena, "{d}", .{self.server.config.port});
        try self.expectOk(arena, &.{ "REPLCONF", "listening-port", port });
        try self.expectOk(arena, &.{ "REPLCONF", "capa", "eof", "capa", "psync2" });
    }

    /// Ask for what has come since the last link, or for all data if there is no telling.
    fn catchUp(self: *Primary, arena: Allocator) !void {
        const server = self.server;
        // Only this task changes the ID and the offset
        const reply = if (self.progress.is_exact) reply: {
            const offset = try std.fmt.allocPrint(arena, "{d}", .{server.repl.repl_offset + 1});
            break :reply try self.ask(arena, &.{ "PSYNC", &server.repl.replid, offset });
        } else try self.ask(arena, &.{ "PSYNC", "?", "-1" });
        if (!std.mem.startsWith(u8, reply, "+CONTINUE")) return self.takeData(arena, reply);
        if (!self.progress.is_exact) return error.HandshakeFailed;
        std.log.info("Replication: the primary goes on where the link was cut", .{});
        try server.turn.take();
        defer server.turn.pass();
        server.repl.heard_ms = clock.awake_ms(server.io);
        server.repl.link = .up;
    }

    /// Put the data that follows `reply` in the place of ours.
    fn takeData(self: *Primary, arena: Allocator, reply: []const u8) !void {
        self.progress.is_exact = false;
        const start_point = StartPoint.parse(reply) orelse {
            std.log.warn("Replication: the primary answers PSYNC with: {s}", .{reply});
            return error.HandshakeFailed;
        };
        const header = try self.line(arena);
        if (header.len < 2 or header[0] != '$') return error.HandshakeFailed;
        const len = std.fmt.parseInt(usize, header[1..], 10) catch return error.HandshakeFailed;
        const snapshot = try arena.alloc(u8, len);
        var received: usize = 0;
        while (received < len) {
            const rest = snapshot[received..];
            const count = try stream_io.read_some_timeout(
                self.server.io,
                self.stream,
                rest,
                self.wait,
            );
            if (count == 0) return error.PrimaryClosedConnection;
            received += count;
        }
        try self.replaceData(snapshot, start_point);
        self.progress.restart();
        std.log.info("Replication: got {d} bytes of data from the primary", .{len});
    }

    fn replaceData(self: *Primary, snapshot: []const u8, start_point: StartPoint) !void {
        // Better old data than none
        try Persistence.check(snapshot);
        const server = self.server;
        const databases = server.databases;
        try server.turn.take();
        defer server.turn.pass();
        const protection = server.io.swapCancelProtection(.blocked);
        defer _ = server.io.swapCancelProtection(protection);

        for (databases) |*storage| storage.destroyAll(.now);
        errdefer for (databases) |*storage| storage.destroyAll(.now);
        defer {
            server.state.tracking.everythingChanged();
            server.turn.everythingChanged();
            if (server.aof) |aof| {
                aof.invalidate();
                // It logs a failure, and the next call tries again
                aof.commit(databases) catch {};
            }
        }
        _ = try Persistence.loadFromBytes(databases, snapshot);
        server.repl.replid = start_point.replid;
        server.repl.repl_offset = start_point.offset;
        server.repl.applied_until_ms = null;
        server.repl.heard_ms = clock.awake_ms(server.io);
        server.repl.link = .up;
    }

    /// Apply what the primary sends until the link ends.
    fn applyCommands(self: *Primary, arena_state: *std.heap.ArenaAllocator) !noreturn {
        const server = self.server;
        const io = server.io;
        const registry = &server.client_registry;
        var addr_buf: [64]u8 = undefined;
        const addr = try std.fmt.bufPrint(&addr_buf, "{f}", .{self.stream.socket.address});
        const handle = self.stream.socket.handle;
        const client_id = try registry.registerPrimaryLink(addr, handle, "");
        defer registry.unregisterClient(client_id);
        const progress = self.progress;
        registry.setSelectedDb(client_id, progress.database);
        defer progress.database = registry.getSelectedDb(client_id);

        var requests = RequestReader.init(server.allocator);
        defer requests.deinit();
        var link: Link = .{ .heard_ms = clock.awake_ms(io), .told_ms = clock.awake_ms(io) };
        var synced: Synced = .{};
        try self.acknowledge(&synced);
        while (true) {
            if (try self.read(&requests, &link)) {
                const unread_len = requests.unreadLen();
                progress.is_exact = false;
                try self.applyArrived(arena_state, &requests, client_id, &link);
                try server.turn.take();
                defer server.turn.pass();
                const len = unread_len - requests.unreadLen();
                server.repl.repl_offset += @intCast(len);
                server.repl.heard_ms = link.heard_ms;
                if (progress.time_ms) |time| server.repl.applied_until_ms = time;
                progress.is_exact = true;
            }
            const now_ms = clock.awake_ms(io);
            if (!link.is_asked and now_ms - link.told_ms < ack_interval_ms) continue;
            // Whoever has asked would otherwise wait until this server does so by itself
            if (link.is_asked_for_disk) if (server.aof) |aof| try self.bringToDisk(aof);
            link.is_asked = false;
            link.is_asked_for_disk = false;
            link.told_ms = now_ms;
            try self.acknowledge(&synced);
        }
    }

    const Link = struct {
        /// When something has arrived last
        heard_ms: i64,
        /// When the primary has learned last how much has arrived
        told_ms: i64,
        /// The primary wants to know now
        is_asked: bool = false,
        /// and how much is on the disk
        is_asked_for_disk: bool = false,
    };

    /// Returns false if nothing has arrived for a while.
    fn read(self: *Primary, requests: *RequestReader, link: *Link) !bool {
        const io = self.server.io;
        const buffer = try requests.space();
        const interval: Io.Timeout = .{
            .duration = .{ .raw = .fromMilliseconds(ack_interval_ms), .clock = .awake },
        };
        const len = stream_io.read_some_timeout(io, self.stream, buffer, interval) catch |err| {
            if (err != error.Timeout) return err;
            const silent_ms = clock.awake_ms(io) - link.heard_ms;
            if (silent_ms < self.wait.duration.raw.toMilliseconds()) return false;
            return error.PrimaryIsSilent;
        };
        if (len == 0) return error.PrimaryClosedConnection;
        requests.advance(len);
        link.heard_ms = clock.awake_ms(io);
        return true;
    }

    fn applyArrived(
        self: *Primary,
        arena_state: *std.heap.ArenaAllocator,
        requests: *RequestReader,
        client_id: u64,
        link: *Link,
    ) !void {
        const progress = self.progress;
        while (try requests.next(arena_state.allocator())) |words| {
            defer _ = arena_state.reset(.{ .retain_with_limit = arena_kept_max });
            if (words.len == 3 and isWord(words[0], "REPLCONF")) {
                // Only `TIME <Unix ms>`, `GETACK *` and `GETACK AOF` ever come
                if (isWord(words[1], "GETACK")) {
                    link.is_asked = true;
                    if (isWord(words[2], "AOF")) link.is_asked_for_disk = true;
                }
                if (!isWord(words[1], "TIME")) continue;
                progress.time_ms = std.fmt.parseInt(i64, words[2].bulk_string, 10) catch null;
                continue;
            }
            const arena = arena_state.allocator();
            const command: protocol.RespValue = .{ .array = words };
            const time_ms = progress.time_ms;
            const reply =
                try self.server.applyCommand(arena, command, &progress.tx, client_id, time_ms);
            if (std.mem.startsWith(u8, reply, "-")) {
                std.log.warn("Replication: a command of the primary failed: {s}", .{reply});
            }
        }
    }

    fn isWord(value: protocol.RespValue, word: []const u8) bool {
        return std.ascii.eqlIgnoreCase(value.bulk_string, word);
    }

    /// Others can use the server meanwhile.
    fn bringToDisk(self: *Primary, aof: *Aof) !void {
        aof.syncTo(aof.end()) catch {
            const server = self.server;
            try server.turn.take();
            defer server.turn.pass();
            aof.invalidate();
            // It logs a failure, and the next call tries again
            aof.commit(server.databases) catch {};
        };
    }

    /// Tell the primary how much has arrived and is applied, and how much of it is on the disk.
    fn acknowledge(self: *Primary, synced: *Synced) !void {
        const server = self.server;
        const offset = server.repl.repl_offset; // Only this task changes it
        const synced_offset = if (server.aof) |aof| looked: {
            try server.turn.take();
            defer server.turn.pass();
            break :looked synced.look(aof, offset);
        } else null;
        var buffer: [256]u8 = undefined;
        var writer: Io.Writer = .fixed(&buffer);
        // A Zoltraak 0.3.0 does not understand the second one, so it does not replace the first
        writeAcknowledgement(&writer, offset, null) catch unreachable; // proof: 60 bytes
        if (synced_offset != null) {
            writeAcknowledgement(&writer, offset, synced_offset) catch
                unreachable; // proof: 100 bytes
        }
        try stream_io.write_all_timeout(server.io, self.stream, writer.buffered(), self.wait);
    }
};

fn writeAcknowledgement(
    writer: *Io.Writer,
    offset: i64,
    synced_offset: ?i64,
) Io.Writer.Error!void {
    const words_count: u32 = if (synced_offset == null) 3 else 5;
    try writer.print("*{d}\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n", .{words_count});
    try writer.print("${d}\r\n{d}\r\n", .{ std.fmt.count("{d}", .{offset}), offset });
    const synced = synced_offset orelse return;
    try writer.print("$4\r\nFACK\r\n${d}\r\n{d}\r\n", .{ std.fmt.count("{d}", .{synced}), synced });
}

/// How much of what the primary has sent on this link is on the disk of this server.
const Synced = struct {
    /// Null until something is.
    offset: ?i64 = null,
    /// What had arrived when somebody looked, and up to where the log had it. That was not on the
    /// disk then.
    waiting: ?struct { offset: i64, end: Lsn } = null,

    /// `offset` is how much has arrived. Whoever calls this has the turn.
    fn look(self: *Synced, aof: *const Aof, offset: i64) ?i64 {
        if (self.waiting) |waiting| if (aof.isSynced(waiting.end)) {
            self.offset = waiting.offset;
            self.waiting = null;
        };
        // The log does not have everything then
        if (aof.failing or aof.stale) return self.offset;
        if (self.waiting != null or self.offset == offset) return self.offset;
        const end = aof.end();
        if (aof.isSynced(end)) self.offset = offset else {
            self.waiting = .{ .offset = offset, .end = end };
        }
        return self.offset;
    }
};

/// Where the commands of the primary begin that the snapshot does not have.
const StartPoint = struct {
    replid: [replid_len]u8,
    offset: i64,

    /// From `+FULLRESYNC <replication ID> <offset>`.
    fn parse(reply: []const u8) ?StartPoint {
        var words = std.mem.splitScalar(u8, reply, ' ');
        if (!std.mem.eql(u8, words.first(), "+FULLRESYNC")) return null;
        const replid = words.next() orelse return null;
        if (replid.len != replid_len) return null;
        const offset = std.fmt.parseInt(i64, words.next() orelse return null, 10) catch return null;
        if (offset < 0 or words.next() != null) return null;
        return .{ .replid = replid[0..replid_len].*, .offset = offset };
    }
};

test "the start point in the reply to PSYNC" {
    const replid: [replid_len]u8 = @splat('a');
    const start_point = StartPoint.parse("+FULLRESYNC " ++ replid ++ " 12").?;
    try std.testing.expectEqualStrings(&replid, &start_point.replid);
    try std.testing.expectEqual(12, start_point.offset);
    for ([_][]const u8{
        "",
        "+CONTINUE",
        "-NOMASTERLINK Can't SYNC while not connected with my master",
        "+FULLRESYNC " ++ replid,
        "+FULLRESYNC " ++ replid ++ " -1",
        "+FULLRESYNC " ++ replid ++ " x",
        "+FULLRESYNC " ++ replid ++ " 1 2",
        "+FULLRESYNC short 1",
    }) |reply| try std.testing.expectEqual(null, StartPoint.parse(reply));
}
