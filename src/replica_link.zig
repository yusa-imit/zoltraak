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
//!
//! The primary can be a Redis or a Valkey too, which sends its data as an RDB file. It does not say
//! when its commands ran, so what has expired stays until it says that this is gone.

const std = @import("std");
const Allocator = std.mem.Allocator;
const Io = std.Io;

const Aof = @import("storage/aof.zig").Aof;
const Lsn = @import("storage/aof.zig").Lsn;
const clock = @import("utils/clock.zig");
const failover = @import("failover.zig");
const fixed_expiry = @import("fixed_expiry.zig");
const Peer = @import("network/peer.zig").Peer;
const RequestReader = @import("network/request.zig").RequestReader;
const Persistence = @import("storage/persistence.zig").Persistence;
const redis_file = @import("storage/redis_file.zig");
const replid_len = @import("storage/replication.zig").REPLID_LEN;
const Server = @import("server.zig").Server;
const stream_io = @import("network/stream_io.zig");
const TxState = @import("commands/transactions.zig").TxState;

/// How long to wait before the next try.
const pause: Io.Duration = .fromSeconds(1);

/// The same if the primary has something that this server cannot have. It sends all data each time.
const pause_after_refusal: Io.Duration = .fromSeconds(30);

/// How often the primary hears of this server while it puts the data in its place. A Redis gives up
/// a replica that says nothing for `repl-timeout`.
const pulse_interval: Io.Duration = .fromSeconds(1);

/// How often the primary learns how much the replica has, and not only when it asks.
const ack_interval_ms = 1000;

/// How many commands that fail are in the log, before there is only one in 1000 of them.
const failures_told_max = 20;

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
    keepFollowing(server, host, port);
}

fn keepFollowing(server: *Server, host: []const u8, port: u16) void {
    var err_logged: ?anyerror = null;
    while (true) {
        const start_ms = clock.awake_ms(server.io);
        var is_refusal = false;
        follow(server, host, port) catch |err| {
            if (err == error.Canceled) return;
            is_refusal = isRefusal(err);
            // Not every second while the primary is not there
            const is_news = @as(?anyerror, err) != err_logged or server.repl.link == .up;
            if (is_news) std.log.warn(
                "Replication: no link to the primary {s}:{d}: {t}. Trying again every {s}.",
                .{ host, port, err, if (is_refusal) "30 seconds" else "second" },
            );
            err_logged = err;
        };
        setState(server, .down) catch return;
        // A link that was good for a while is worth another try at once
        const lasted: Io.Duration = .fromMilliseconds(clock.awake_ms(server.io) - start_ms);
        if (is_refusal) {
            server.io.sleep(pause_after_refusal, .awake) catch return;
        } else if (lasted.nanoseconds < pause.nanoseconds) {
            server.io.sleep(pause, .awake) catch return;
        }
    }
}

/// Begin to change places with the replica at `host`, which has everything. The one that asks for
/// this looks at `Failover.stage` for how it goes. Whoever calls this has the turn.
pub fn handOver(server: *Server, host: []const u8, port: u16) !void {
    const host_kept = try server.allocator.dupe(u8, host);
    errdefer server.allocator.free(host_kept);
    server.repl.follower = try server.io.concurrent(runHandOver, .{ server, host_kept, port });
}

fn runHandOver(server: *Server, host: []const u8, port: u16) void {
    defer server.allocator.free(host);
    // Whether the other one may lead without this server having heard of it
    var is_asked = false;
    while (true) {
        changePlaces(server, host, port, &is_asked) catch |err| {
            if (err == error.Canceled) return;
            // Only this task changes it
            if (server.repl.role == .replica) return keepFollowing(server, host, port);
            const what = if (is_asked) "has not answered, trying again" else "does not take over";
            std.log.warn("Failover: {s}:{d} {s}: {t}", .{ host, port, what, err });
        };
        if (!is_asked) break;
        server.io.sleep(pause, .awake) catch return;
    }
    server.turn.take() catch return;
    defer server.turn.pass();
    server.repl.failover.?.stage = .failed;
}

/// Ask the replica at `host` to lead, and follow it from then on.
fn changePlaces(server: *Server, host: []const u8, port: u16, is_asked: *bool) !noreturn {
    const wait = seconds(server.state.config.count("repl-timeout"));
    const peer: Peer = try .connect(server.io, host, port, wait);
    defer peer.close();
    var arena_state: std.heap.ArenaAllocator = .init(server.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var other: Primary = .{ .server = server, .peer = peer };
    try other.shakeHands(arena);

    const repl = &server.repl;
    // Nobody writes, so this is where the other one is as well
    const offset = offset: {
        try server.turn.take();
        defer server.turn.pass();
        break :offset repl.repl_offset;
    };
    const next_offset = try std.fmt.allocPrint(arena, "{d}", .{offset + 1});
    const was_asked = is_asked.*;
    is_asked.* = true;
    const ask = [_][]const u8{ "PSYNC", &repl.replid, next_offset, "FAILOVER" };
    var answer = try other.line(arena, try peer.ask(arena, &ask));
    // It says that it leads already, if it has not been heard the last time
    if (answer[0] == '-' and was_asked) {
        answer = try other.line(arena, try peer.ask(arena, ask[0..3]));
    }
    if (answer[0] == '-') {
        std.log.warn("Failover: the replica answers: {s}", .{answer});
        is_asked.* = false;
        return error.Refused;
    }
    const host_kept = try server.allocator.dupe(u8, host);
    {
        errdefer server.allocator.free(host_kept);
        try server.turn.take();
        defer server.turn.pass();
        repl.becomeReplica(host_kept, port);
        // A command that had begun before may have changed something
        repl.is_exact = repl.repl_offset == offset;
        repl.applied_until_ms = null;
        server.progress.restart();
        repl.is_in_transaction = false;
        failover.end(server);
        std.log.info("Failover: {s}:{d} leads now, this server is its replica", .{ host, port });
    }
    try other.startFrom(arena, answer);
    _ = arena_state.reset(.free_all);
    try other.applyCommands(&arena_state);
}

/// Whether the next try would most likely end the same way.
fn isRefusal(err: anyerror) bool {
    return switch (err) {
        error.InvalidData,
        error.InvalidDatabaseIndex,
        error.InvalidRdbFile,
        error.RemovedType,
        error.UnsupportedRdbVersion,
        error.UnsupportedValue,
        => true,
        else => false,
    };
}

/// Where this server is in the stream of its primary, besides the offset. One link leaves it to the
/// next, which may be one to another primary that has the same stream.
pub const Progress = struct {
    /// The database that the last command was for.
    database: u16 = 0,
    /// When the commands that follow ran on the primary.
    time_ms: ?i64 = null,
    /// A transaction may have begun.
    tx: TxState,

    pub fn init(gpa: Allocator) Progress {
        return .{ .tx = .init(gpa) };
    }

    pub fn deinit(self: *Progress) void {
        self.tx.deinit();
    }

    /// All data is there anew.
    fn restart(self: *Progress) void {
        self.tx.reset();
        self.* = .{ .tx = self.tx };
    }
};

const State = @import("storage/replication.zig").LinkState;

fn setState(server: *Server, state: State) Io.Cancelable!void {
    try server.turn.take();
    defer server.turn.pass();
    server.repl.setLink(state);
}

/// One link from its beginning to its end, which is always an error.
fn follow(server: *Server, host: []const u8, port: u16) !noreturn {
    const io = server.io;
    try setState(server, .connecting);
    const wait = seconds(server.state.config.count("repl-timeout"));
    const peer: Peer = try .connect(io, host, port, wait);
    defer peer.close();

    var arena_state: std.heap.ArenaAllocator = .init(server.allocator);
    defer arena_state.deinit();
    var primary: Primary = .{
        .server = server,
        .peer = peer,
    };
    try primary.shakeHands(arena_state.allocator());
    try setState(server, .syncing);
    try primary.catchUp(arena_state.allocator());
    _ = arena_state.reset(.free_all);
    try primary.applyCommands(&arena_state);
}

fn seconds(count: u64) Io.Timeout {
    const raw: Io.Duration = .fromSeconds(@intCast(@min(count, std.math.maxInt(i32))));
    return .{ .duration = .{ .raw = raw, .clock = .awake } };
}

/// The primary, as long as one link to it lasts.
const Primary = struct {
    server: *Server,
    /// It sends a PING now and then if there is nothing else.
    peer: Peer,

    /// Say who we are.
    fn shakeHands(self: *Primary, arena: Allocator) !void {
        if (try self.peer.logIn(arena, self.server.state.config)) |reply| {
            std.log.warn("Replication: the primary answers AUTH with: {s}", .{reply});
            return error.HandshakeFailed;
        }
        const pong = try self.peer.ask(arena, &.{"PING"});
        if (!std.mem.eql(u8, pong, "+PONG")) {
            std.log.warn("Replication: the primary answers PING with: {s}", .{pong});
            return error.HandshakeFailed;
        }
        const config = self.server.state.config;
        const told_port = config.count("replica-announce-port");
        const port = if (told_port > 0) told_port else self.server.config.port;
        const port_text = try std.fmt.allocPrint(arena, "{d}", .{port});
        // An old Redis does not know all of this, and goes on without it
        _ = try self.peer.ask(arena, &.{ "REPLCONF", "listening-port", port_text });
        const host = try config.text(arena, "replica-announce-ip") orelse "";
        if (host.len > 0) _ = try self.peer.ask(arena, &.{ "REPLCONF", "ip-address", host });
        const capabilities = .{ "capa", "eof", "capa", "psync2", "capa", "zoltraak" };
        _ = try self.peer.ask(arena, &(.{"REPLCONF"} ++ capabilities));
    }

    /// The next line that says something. A Redis sends empty ones while it is busy, so that nobody
    /// takes it for dead.
    fn line(self: *Primary, arena: Allocator, first: ?[]const u8) ![]const u8 {
        var text = first orelse try self.peer.line(arena);
        while (text.len == 0) text = try self.peer.line(arena);
        return text;
    }

    /// Ask for what has come since the last link, or for all data if there is no telling.
    fn catchUp(self: *Primary, arena: Allocator) !void {
        const server = self.server;
        // Only this task changes the ID and the offset
        const answer = if (server.repl.is_exact) answer: {
            const offset = try std.fmt.allocPrint(arena, "{d}", .{server.repl.repl_offset + 1});
            break :answer try self.peer.ask(arena, &.{ "PSYNC", &server.repl.replid, offset });
        } else try self.peer.ask(arena, &.{ "PSYNC", "?", "-1" });
        try self.startFrom(arena, try self.line(arena, answer));
    }

    /// Do what the reply to PSYNC says: go on, or take all data.
    fn startFrom(self: *Primary, arena: Allocator, reply: []const u8) !void {
        const server = self.server;
        const goes_on = "+CONTINUE";
        if (!std.mem.startsWith(u8, reply, goes_on)) return self.takeData(arena, reply);
        if (!server.repl.is_exact) return error.HandshakeFailed;
        std.log.info("Replication: the primary goes on where the link was cut", .{});
        try server.turn.take();
        defer server.turn.pass();
        // It has another ID if it has taken the place of the one before
        const id = std.mem.trim(u8, reply[goes_on.len..], " ");
        if (id.len == replid_len) server.repl.replid = id[0..replid_len].*;
        server.repl.heard_ms = clock.awake_ms(server.io);
        server.repl.setLink(.up);
    }

    /// Put the data that follows `reply` in the place of ours.
    fn takeData(self: *Primary, arena: Allocator, reply: []const u8) !void {
        self.server.repl.is_exact = false;
        const start_point = StartPoint.parse(reply) orelse {
            std.log.warn("Replication: the primary answers PSYNC with: {s}", .{reply});
            return error.HandshakeFailed;
        };
        const header = try self.line(arena, null);
        const gpa = self.server.allocator;
        const snapshot = if (std.mem.cutPrefix(u8, header, "$EOF:")) |mark|
            try self.readUntil(gpa, mark)
        else snapshot: {
            if (header.len < 2 or header[0] != '$') return error.HandshakeFailed;
            const len = std.fmt.parseInt(usize, header[1..], 10) catch return error.HandshakeFailed;
            const bytes = try gpa.alloc(u8, len);
            errdefer gpa.free(bytes);
            try self.peer.read(bytes);
            self.server.state.traffic.from_primary.add(len);
            break :snapshot bytes;
        };
        defer gpa.free(snapshot);
        var pulse = try self.server.io.concurrent(beat, .{self.peer});
        defer pulse.cancel(self.server.io);
        try self.replaceData(snapshot, start_point);
        self.server.progress.restart();
        self.server.repl.is_in_transaction = false;
        self.server.repl.is_exact = true;
        std.log.info("Replication: got {d} bytes of data from the primary", .{snapshot.len});
    }

    /// Read what comes before `mark`. A Redis does not know how long its data is when it begins to
    /// send it. After the mark it waits until it hears from the replica. The caller owns the bytes.
    fn readUntil(self: *Primary, gpa: Allocator, mark: []const u8) ![]u8 {
        // One that nobody has chosen at random could be in the data
        if (mark.len != replid_len) return error.HandshakeFailed;
        var bytes: std.ArrayList(u8) = .empty;
        errdefer bytes.deinit(gpa);
        while (!std.mem.endsWith(u8, bytes.items, mark)) {
            try bytes.ensureUnusedCapacity(gpa, 64 * 1024);
            const peer = &self.peer;
            const space = bytes.unusedCapacitySlice();
            const len = try stream_io.read_some_timeout(peer.io, peer.stream, space, peer.wait);
            if (len == 0) return error.EndOfStream;
            self.server.state.traffic.from_primary.add(len);
            bytes.items.len += len;
        }
        bytes.items.len -= mark.len;
        return bytes.toOwnedSlice(gpa);
    }

    /// Let the primary hear of this server until somebody cancels it.
    fn beat(peer: Peer) void {
        while (true) {
            peer.io.sleep(pulse_interval, .awake) catch return;
            stream_io.write_all_timeout(peer.io, peer.stream, "\n", peer.wait) catch return;
        }
    }

    fn replaceData(self: *Primary, snapshot: []const u8, start_point: StartPoint) !void {
        const is_redis = redis_file.isOne(snapshot);
        // Better old data than none
        if (is_redis) try redis_file.check(snapshot) else try Persistence.check(snapshot);
        const server = self.server;
        const databases = server.databases;
        try server.turn.take();
        defer server.turn.pass();
        const protection = server.io.swapCancelProtection(.blocked);
        defer _ = server.io.swapCancelProtection(protection);

        // What has expired meanwhile may be there still for the next command of the primary
        server.turn.clock.stop(server.io);
        server.turn.clock.keeps_expired = true;
        for (databases) |*storage| storage.destroyAll(.now);
        errdefer for (databases) |*storage| storage.destroyAll(.now);
        defer {
            server.state.tracking.everythingChanged();
            for (server.databases) |*database| database.noteOtherKeys();
            if (server.aof) |aof| {
                aof.invalidate();
                // It logs a failure, and the next call tries again
                aof.commit(databases) catch {};
            }
        }
        _ = if (is_redis)
            try redis_file.load(databases, snapshot)
        else
            try Persistence.loadFromBytes(databases, snapshot);
        server.repl.replid = start_point.replid;
        server.repl.repl_offset = start_point.offset;
        server.repl.applied_until_ms = null;
        server.repl.heard_ms = clock.awake_ms(server.io);
        server.repl.setLink(.up);
    }

    /// Apply what the primary sends until the link ends.
    fn applyCommands(self: *Primary, arena_state: *std.heap.ArenaAllocator) !noreturn {
        const server = self.server;
        const io = server.io;
        const registry = &server.client_registry;
        var addr_buf: [64]u8 = undefined;
        const addr = try std.fmt.bufPrint(&addr_buf, "{f}", .{self.peer.stream.socket.address});
        const handle = self.peer.stream.socket.handle;
        const client_id = try registry.registerPrimaryLink(addr, handle, "");
        defer registry.unregisterClient(client_id);
        const progress = &self.server.progress;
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
                server.repl.is_exact = false;
                try self.applyArrived(arena_state, &requests, client_id, &link);
                try server.turn.take();
                defer server.turn.pass();
                const len = unread_len - requests.unreadLen();
                server.repl.repl_offset += @intCast(len);
                server.repl.heard_ms = link.heard_ms;
                if (progress.time_ms) |time| server.repl.applied_until_ms = time;
                server.repl.is_in_transaction = progress.tx.active;
                server.repl.is_exact = true;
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
        const stream = self.peer.stream;
        const len = stream_io.read_some_timeout(io, stream, buffer, interval) catch |err| {
            if (err != error.Timeout) return err;
            const silent_ms = clock.awake_ms(io) - link.heard_ms;
            if (silent_ms < self.peer.wait.duration.raw.toMilliseconds()) return false;
            return error.PrimaryIsSilent;
        };
        if (len == 0) return error.PrimaryClosedConnection;
        self.server.state.traffic.from_primary.add(len);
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
        const progress = &self.server.progress;
        const server = self.server;
        // Others get the turn after some commands and not after each one
        var has_turn = false;
        defer if (has_turn) self.endTurn();
        while (try requests.next(arena_state.allocator())) |words| {
            defer _ = arena_state.reset(.{ .retain_with_limit = arena_kept_max });
            if (words.len == 2 and isWord(words[0], "PING")) {
                progress.time_ms = std.fmt.parseInt(i64, words[1], 10) catch null;
                continue;
            }
            if (words.len == 3 and isWord(words[0], "REPLCONF")) {
                // Only `GETACK *` and `GETACK AOF` ever come, and `TIME <Unix ms>` from a server of
                // version 0.3.0
                if (isWord(words[1], "GETACK")) {
                    link.is_asked = true;
                    if (isWord(words[2], "AOF")) link.is_asked_for_disk = true;
                }
                if (!isWord(words[1], "TIME")) continue;
                progress.time_ms = std.fmt.parseInt(i64, words[2], 10) catch null;
                continue;
            }
            if (!has_turn) {
                try server.turn.take();
                has_turn = true;
                server.turn.started_us = clock.awake_us(server.io);
            }
            try self.apply(arena_state.allocator(), words, client_id);
            if (server.turn.keep(clock.awake_us(server.io))) continue;
            has_turn = false;
            self.endTurn();
        }
    }

    fn endTurn(self: *Primary) void {
        self.server.endApplied();
        self.server.turn.pass();
    }

    /// Whoever calls this has the turn.
    fn apply(
        self: *Primary,
        arena: Allocator,
        sent: []const []const u8,
        client_id: u64,
    ) !void {
        const server = self.server;
        const progress = &self.server.progress;
        const time: Server.RunTime = if (progress.time_ms) |ms| .{ .ms = ms } else .unknown;
        const words = if (time != .unknown) sent else words: {
            server.turn.clock.stop(server.io);
            break :words try fixed_expiry.of(arena, sent, server.turn.clock.nowMs(server.io));
        };
        const failed_before = server.state.statistics.failed_count;
        const reply = try server.applyOne(arena, words, &progress.tx, client_id, time);
        const has_failed = std.mem.startsWith(u8, reply, "-");
        // What follows would go to another database
        if (has_failed and isWord(words[0], "SELECT")) return error.InvalidDatabaseIndex;
        if (has_failed) {
            self.noteFailure(words[0], reply, 1);
        } else if (isWord(words[0], "EXEC")) {
            const count = server.state.statistics.failed_count - failed_before;
            if (count > 0) self.noteFailure("transaction", "it has some with errors", count);
        }
    }

    /// Whoever calls this has the turn.
    fn noteFailure(self: *Primary, name: []const u8, reply: []const u8, count: u64) void {
        const total = &self.server.repl.failed_count;
        total.* += count;
        // There can be one with each command
        if (total.* > failures_told_max and total.* % 1000 != 0) return;
        const text = std.mem.trimEnd(u8, reply, "\r\n");
        std.log.warn("Replication: a {s} of the primary failed, number {d}: {s}", .{
            name, total.*, text,
        });
    }

    fn isWord(value: []const u8, word: []const u8) bool {
        return std.ascii.eqlIgnoreCase(value, word);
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
        const peer = &self.peer;
        try stream_io.write_all_timeout(server.io, peer.stream, writer.buffered(), peer.wait);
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
