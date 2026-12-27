//! Runs three servers as a group, and stops the one that leads again and again while clients work.
//! What a client is told has to be true from then on, whoever leads, and in the end all three have
//! the same data.
//!
//!     group-failures ZOLTRAAK kill|freeze|cut|slow [TURNS]
//!     group-failures POWER-SERVER power [TURNS]
//!
//! `kill` is `kill -9`, and the server starts again later. Now and then a second one goes with it,
//! or it stays away until it can only go on from a snapshot of another one. `freeze` stops all of
//! a process in the middle of what it does, and lets it go on when another one leads: it still
//! believes that it does, and must not answer with what it knows. `cut` takes away the network
//! between it and the others, in one direction or in both, while clients still reach it. `slow` is
//! `kill` in a network where an answer takes longer than the leader waits before it asks again.
//! `power` cuts the power, of all three at once every other time: what no sync had brought to a
//! disk may be gone there (`power_server.zig`).
//!
//! The clients (`Work`) each do something that goes wrong in its own way if a change is lost, made
//! twice, or seen before it is there for good.

const std = @import("std");
const client_mod = @import("group_test_client.zig");

const Allocator = std.mem.Allocator;
const Client = client_mod.Client;
const Io = std.Io;
const Reply = client_mod.Reply;

const nodes_count = 3;
/// How long the servers wait for a leader. As short as this machine allows, for there are many
/// turns.
const raft_timeout_ms = 250;
/// How long everything takes from one server to another with `slow`.
const slow_ms = 20;
/// Longest that anything may take that has to happen.
const patience_ms = 40_000;
/// How long a client waits for a reply before it tries another server.
const reply_timeout_ms = 300;
/// The log can hold this many bytes less than are written while a server stays away.
const log_size = "16mb";
const away_len = 24 * 1024 * 1024;

const Failure = enum { kill, freeze, cut, slow, power };

const Node = struct {
    number: u32,
    port: u16,
    /// For the other servers, which get there through a `Wire`.
    group_port: u16,
    argv: []const []const u8,
    child: ?std.process.Child = null,
    starts_count: u32 = 0,
    /// Has its data in `data`, and what it has said since each start: `log1`, `log2` and so on.
    dir: []const u8,
};

const Cluster = struct {
    io: Io,
    gpa: Allocator,
    nodes: [nodes_count]Node,
    /// From the first one to the second.
    wires: [nodes_count][nodes_count]Wire = undefined,
    stopping: std.atomic.Value(bool) = .init(false),
    /// The number of a server that `Worker` does not go to.
    avoided: std.atomic.Value(u32) = .init(0),
    /// How often a client was told that something is done.
    done_count: std.atomic.Value(u64) = .init(0),

    fn start(self: *Cluster, node: *Node) !void {
        std.debug.assert(node.child == null);
        node.starts_count += 1;
        var buffer: [128]u8 = undefined;
        const path = try logPath(node, &buffer);
        const log = try Io.Dir.cwd().createFile(self.io, path, .{});
        defer log.close(self.io);
        node.child = try std.process.spawn(self.io, .{
            .argv = node.argv,
            .stdin = .pipe,
            .stdout = .{ .file = log },
            .stderr = .{ .file = log },
        });
    }

    fn logPath(node: *const Node, buffer: []u8) ![]const u8 {
        return std.fmt.bufPrint(buffer, "{s}/log{d}", .{ node.dir, node.starts_count });
    }

    /// For whoever has to find out why it did not go on.
    fn describeAll(self: *Cluster) void {
        for (&self.nodes) |*node| {
            std.debug.print("server {d}:\n", .{node.number});
            self.describeOne(node) catch |err| std.debug.print("  {t}\n", .{err});
        }
    }

    fn describeOne(self: *Cluster, node: *const Node) !void {
        var arena_state: std.heap.ArenaAllocator = .init(self.gpa);
        defer arena_state.deinit();
        const arena = arena_state.allocator();
        var path_buffer: [128]u8 = undefined;
        const path = try logPath(node, &path_buffer);
        const log = try Io.Dir.cwd().readFileAlloc(self.io, path, arena, .limited(1 << 26));
        var lines = std.mem.splitScalar(u8, log[log.len -| 8192..], '\n');
        while (lines.next()) |line| {
            if (std.mem.find(u8, line, "Client ") == null) std.debug.print("  {s}\n", .{line});
        }
        if (node.child == null) return;
        var client = try Client.open(self.gpa, self.io, node.port, reply_timeout_ms);
        defer client.close();
        const info = try client.ask(arena, &.{ "INFO", "replication" });
        if (info == .text) std.debug.print("{s}\n", .{info.text});
    }

    fn signal(node: *Node, what: std.posix.SIG) !void {
        try std.posix.kill(node.child.?.id.?, what);
    }

    fn kill(self: *Cluster, node: *Node) !void {
        try signal(node, .KILL);
        const term = try node.child.?.wait(self.io);
        node.child = null;
        if (term != .signal) return error.ServerEndedByItself;
    }

    /// End all of `nodes` at the same moment, and leave them with what their disks may have then.
    fn cutPower(self: *Cluster, nodes: []const *Node, random: std.Random) !void {
        for (nodes) |node| {
            var buffer: [32]u8 = undefined;
            const line = try std.fmt.bufPrint(&buffer, "{d}\n", .{random.int(u64)});
            try node.child.?.stdin.?.writeStreamingAll(self.io, line);
        }
        for (nodes) |node| {
            const term = try node.child.?.wait(self.io);
            node.child = null;
            if (term != .exited or term.exited != 0) return error.ServerEndedByItself;
            const dir = try Io.Dir.cwd().openDir(self.io, node.dir, .{});
            defer dir.close(self.io);
            try dir.deleteTree(self.io, "data");
            try dir.rename("next/data", dir, "data", self.io);
        }
    }

    /// The server that says that it leads. `other_than` does not count.
    fn awaitLeader(self: *Cluster, other_than: ?*const Node) !*Node {
        const start_ms = nowMs(self.io);
        while (nowMs(self.io) - start_ms < patience_ms) {
            for (&self.nodes) |*node| {
                if (node == other_than or node.child == null) continue;
                if (self.leads(node) catch false) return node;
            }
            try self.io.sleep(.fromMilliseconds(5), .awake);
        }
        return error.NoLeader;
    }

    fn leads(self: *Cluster, node: *const Node) !bool {
        var arena_state: std.heap.ArenaAllocator = .init(self.gpa);
        defer arena_state.deinit();
        var client = try Client.open(self.gpa, self.io, node.port, reply_timeout_ms);
        defer client.close();
        const role = try client.ask(arena_state.allocator(), &.{"ROLE"});
        return role == .array and role.array.len > 0 and role.array[0].isText("master");
    }

    fn awaitDone(self: *Cluster, more: u64) !void {
        const until = self.done_count.load(.monotonic) + more;
        const start_ms = nowMs(self.io);
        while (self.done_count.load(.monotonic) < until) {
            if (nowMs(self.io) - start_ms > patience_ms) return error.NoProgress;
            // A client has found something wrong
            if (self.stopping.load(.monotonic)) return error.Stopped;
            try self.io.sleep(.fromMilliseconds(2), .awake);
        }
    }
};

fn nowMs(io: Io) u64 {
    return @intCast(Io.Clock.awake.now(io).toMilliseconds());
}

/// The way from one server to another. What goes through a wire that is cut waits in it.
const Wire = struct {
    io: Io,
    listener: Io.net.Server,
    to_port: u16,
    is_cut: std.atomic.Value(bool) = .init(false),
    /// How long everything takes to get there.
    delay_ms: std.atomic.Value(u32) = .init(0),
    /// The one for what the other server answers.
    back: *Wire,
    connections: Io.Group = .init,

    fn port(self: *const Wire) u16 {
        return self.listener.socket.address.getPort();
    }

    fn carry(self: *Wire) Io.Cancelable!void {
        defer self.connections.cancel(self.io);
        while (true) {
            const from = self.listener.accept(self.io) catch |err| switch (err) {
                error.Canceled => return error.Canceled,
                else => continue,
            };
            self.connections.concurrent(self.io, connect, .{ self, from }) catch
                from.close(self.io);
        }
    }

    fn connect(self: *Wire, from: Io.net.Stream) Io.Cancelable!void {
        defer from.close(self.io);
        const address: Io.net.IpAddress = .{ .ip4 = .loopback(self.to_port) };
        const to = address.connect(self.io, .{ .mode = .stream }) catch return;
        defer to.close(self.io);
        var answers = self.io.concurrent(pump, .{ self.back, to, from }) catch return;
        defer answers.cancel(self.io);
        self.pump(from, to);
        // Nothing comes from the other side any more either
        to.shutdown(self.io, .both) catch {};
    }

    fn pump(self: *Wire, from: Io.net.Stream, to: Io.net.Stream) void {
        self.pumpAll(from, to) catch {};
        from.shutdown(self.io, .both) catch {};
        to.shutdown(self.io, .both) catch {};
    }

    fn pumpAll(self: *Wire, from: Io.net.Stream, to: Io.net.Stream) !void {
        var buffer: [256 * 1024]u8 = undefined;
        var writer = to.writer(self.io, &.{});
        while (true) {
            var data = [_][]u8{&buffer};
            const len = try from.read(self.io, &data);
            if (len == 0) return;
            const wait_ms = self.delay_ms.load(.monotonic);
            if (wait_ms > 0) try self.io.sleep(.fromMilliseconds(wait_ms), .awake);
            while (self.is_cut.load(.monotonic)) try self.io.sleep(.fromMilliseconds(2), .awake);
            try writer.interface.writeAll(buffer[0..len]);
        }
    }
};

/// What came of a command.
const Outcome = union(enum) {
    done: Reply,
    /// The server has refused it, so nothing has happened.
    refused,
    /// The connection has ended, or no reply has come. It may or may not have happened, or happen
    /// some time later.
    unknown,
};

/// One client with its own connection, which goes from server to server until one takes its
/// commands.
const Worker = struct {
    cluster: *Cluster,
    client: ?Client = null,
    at: usize,
    arena_state: std.heap.ArenaAllocator,

    fn init(cluster: *Cluster, number: usize) Worker {
        return .{
            .cluster = cluster,
            .at = number % nodes_count,
            .arena_state = .init(cluster.gpa),
        };
    }

    fn deinit(self: *Worker) void {
        self.leave();
        self.arena_state.deinit();
    }

    fn leave(self: *Worker) void {
        if (self.client) |*client| client.close();
        self.client = null;
        self.at = (self.at + 1) % nodes_count;
    }

    /// The reply is valid until the next call.
    fn run(self: *Worker, words: []const []const u8) !Outcome {
        return self.runAll(&.{words});
    }

    /// Send all commands at once. The outcome is that of the last one.
    fn runAll(self: *Worker, commands: []const []const []const u8) !Outcome {
        _ = self.arena_state.reset(.retain_capacity);
        const io = self.cluster.io;
        const node = &self.cluster.nodes[self.at];
        if (node.number == self.cluster.avoided.load(.monotonic)) {
            self.leave();
            return .refused;
        }
        if (self.client == null) {
            self.client = Client.open(self.cluster.gpa, io, node.port, reply_timeout_ms) catch |err| {
                if (err == error.Canceled) return error.Canceled;
                try io.sleep(.fromMilliseconds(5), .awake);
                self.leave();
                return .refused;
            };
        }
        return self.exchange(&self.client.?, commands) catch |err| switch (err) {
            error.Canceled, error.OutOfMemory, error.InvalidReply, error.WrongReply => return err,
            else => {
                self.leave();
                return .unknown;
            },
        };
    }

    fn exchange(
        self: *Worker,
        client: *Client,
        commands: []const []const []const u8,
    ) !Outcome {
        for (commands) |words| try client.send(words);
        var last: Reply = .none;
        for (commands) |_| last = try client.receive(self.arena_state.allocator());
        if (last == .failure) {
            const is_known = for ([_][]const u8{ "READONLY", "MASTERDOWN", "EXECABORT" }) |start| {
                if (std.mem.startsWith(u8, last.failure, start)) break true;
            } else false;
            if (!is_known) {
                std.debug.print("{s}: {s}\n", .{ commands[commands.len - 1][0], last.failure });
                return error.WrongReply;
            }
            self.leave();
            try self.cluster.io.sleep(.fromMilliseconds(5), .awake);
            return .refused;
        }
        _ = self.cluster.done_count.fetchAdd(1, .monotonic);
        return .{ .done = last };
    }

    fn goesOn(self: *Worker) bool {
        return !self.cluster.stopping.load(.monotonic);
    }

    /// Run a command until it is done, though that may do it more than once.
    fn insist(self: *Worker, words: []const []const u8) !Reply {
        const start_ms = nowMs(self.cluster.io);
        while (nowMs(self.cluster.io) - start_ms < patience_ms) {
            switch (try self.run(words)) {
                .done => |reply| return reply,
                .refused, .unknown => {},
            }
        }
        return error.NoProgress;
    }
};

/// Numbers that the clients have been given, each of which must be given once.
const Numbers = struct {
    io: Io,
    gpa: Allocator,
    mutex: Io.Mutex = .init,
    set: std.AutoHashMapUnmanaged(i64, void) = .empty,
    /// The highest number that anyone has seen.
    max: i64 = 0,
    unknown_count: u64 = 0,

    fn deinit(self: *Numbers) void {
        self.set.deinit(self.gpa);
    }

    fn give(self: *Numbers, number: i64) !void {
        try self.mutex.lock(self.io);
        defer self.mutex.unlock(self.io);
        const entry = try self.set.getOrPut(self.gpa, number);
        if (entry.found_existing) return error.GivenTwice;
        self.max = @max(self.max, number);
    }

    fn see(self: *Numbers, number: i64) !void {
        try self.mutex.lock(self.io);
        defer self.mutex.unlock(self.io);
        self.max = @max(self.max, number);
    }

    fn highest(self: *Numbers) !i64 {
        try self.mutex.lock(self.io);
        defer self.mutex.unlock(self.io);
        return self.max;
    }

    fn noteUnknown(self: *Numbers) !void {
        try self.mutex.lock(self.io);
        defer self.mutex.unlock(self.io);
        self.unknown_count += 1;
    }
};

const Work = struct {
    cluster: *Cluster,
    counted: Numbers,
    popped: Numbers,
    added: Numbers,
    taken: Numbers,
    pushed: Numbers,

    fn init(cluster: *Cluster) Work {
        const numbers: Numbers = .{ .io = cluster.io, .gpa = cluster.gpa };
        return .{
            .cluster = cluster,
            .counted = numbers,
            .popped = numbers,
            .added = numbers,
            .taken = numbers,
            .pushed = numbers,
        };
    }

    fn deinit(self: *Work) void {
        for ([_]*Numbers{
            &self.counted, &self.popped, &self.added, &self.taken, &self.pushed,
        }) |numbers| numbers.deinit();
    }

    /// Whoever counts gets a number that nobody has had, higher than all that were known before.
    /// Whoever reads sees no less than was known before, and what is seen once is there for good.
    fn count(self: *Work, worker: *Worker) !void {
        const numbers = &self.counted;
        while (worker.goesOn()) {
            const known = try numbers.highest();
            switch (try worker.run(&.{ "INCR", "count" })) {
                .done => |reply| {
                    if (reply.integer <= known) return error.CountedBackwards;
                    try numbers.give(reply.integer);
                },
                .refused => {},
                .unknown => try numbers.noteUnknown(),
            }
            const known_then = try numbers.highest();
            const outcome = try worker.run(&.{ "GET", "count" });
            if (outcome != .done) continue;
            const text = if (outcome.done == .text) outcome.done.text else "0";
            const number = try std.fmt.parseInt(i64, text, 10);
            if (number < known_then) return error.OldValueRead;
            try numbers.see(number);
        }
    }

    /// Asks all servers for the number again and again, without waiting for the replies. So one that
    /// has been frozen finds new questions when it goes on, and must not answer them with what it
    /// knew before.
    fn read(self: *Work, worker: *Worker) !void {
        var lines: [nodes_count]Line = @splat(.{});
        defer for (&lines) |*line| line.close(worker.cluster.gpa);
        while (worker.goesOn()) {
            for (&lines, &worker.cluster.nodes) |*line, *node| {
                line.ask(self, node) catch |err| switch (err) {
                    error.Canceled, error.OutOfMemory => return err,
                    else => line.close(worker.cluster.gpa),
                };
                line.hear(self) catch |err| switch (err) {
                    error.Canceled, error.OutOfMemory, error.OldValueRead => return err,
                    error.Timeout => {},
                    else => line.close(worker.cluster.gpa),
                };
            }
            // Not so many that it takes long to answer them all
            try worker.cluster.io.sleep(.fromMilliseconds(20), .awake);
        }
    }

    /// Chance decides which member goes, on the server that leads. It has to be the same one for
    /// all of them.
    fn pop(self: *Work, worker: *Worker) !void {
        var next: i64 = 1;
        while (worker.goesOn()) : (next += 1) {
            var buffer: [32]u8 = undefined;
            const text = try std.fmt.bufPrint(&buffer, "{d}", .{next});
            switch (try worker.run(&.{ "SADD", "pool", text })) {
                .done => try self.added.give(next),
                .refused => {},
                .unknown => try self.added.noteUnknown(),
            }
            if (@mod(next, 3) == 0) continue;
            switch (try worker.run(&.{ "SPOP", "pool" })) {
                .done => |reply| if (reply == .text) {
                    try self.popped.give(try std.fmt.parseInt(i64, reply.text, 10));
                },
                .refused => {},
                .unknown => try self.popped.noteUnknown(),
            }
        }
    }

    /// Two keys always change together, in a transaction or a script.
    fn pair(_: *Work, worker: *Worker) !void {
        const script = "local n = redis.call('INCR', KEYS[1]) " ++
            "redis.call('RPUSH', KEYS[2], n) return n";
        var turn: u32 = 0;
        while (worker.goesOn()) : (turn += 1) {
            _ = if (turn % 2 == 0)
                try worker.run(&.{ "EVAL", script, "2", "pairs", "list" })
            else
                try worker.runAll(&.{
                    &.{"MULTI"},                &.{ "INCR", "pairs" },
                    &.{ "RPUSH", "list", "x" }, &.{"EXEC"},
                });
            const outcome = try worker.runAll(&.{
                &.{"MULTI"}, &.{ "GET", "pairs" }, &.{ "LLEN", "list" }, &.{"EXEC"},
            });
            if (outcome != .done) continue;
            const replies = outcome.done.array;
            if (replies[0] != .text) continue;
            const number = try std.fmt.parseInt(i64, replies[0].text, 10);
            if (number != replies[1].integer) return error.HalfDone;
        }
    }

    /// A key that has expired once does not come back, though the clocks are not the same.
    fn expire(_: *Work, worker: *Worker) !void {
        const io = worker.cluster.io;
        var number: u32 = 0;
        while (worker.goesOn()) : (number += 1) {
            var buffer: [32]u8 = undefined;
            const key = try std.fmt.bufPrint(&buffer, "short:{d}", .{number});
            if (try worker.run(&.{ "SET", key, "x", "PX", "40" }) != .done) continue;
            var has_expired = false;
            for (0..40) |_| {
                const outcome = try worker.run(&.{ "GET", key });
                if (outcome == .done) {
                    if (outcome.done == .none) has_expired = true;
                    if (outcome.done == .text and has_expired) return error.CameBack;
                }
                try io.sleep(.fromMilliseconds(4), .awake);
            }
        }
    }

    fn push(self: *Work, worker: *Worker) !void {
        var next: i64 = 1;
        while (worker.goesOn()) : (next += 1) {
            var buffer: [32]u8 = undefined;
            const text = try std.fmt.bufPrint(&buffer, "{d}", .{next});
            switch (try worker.run(&.{ "RPUSH", "queue", text })) {
                .done => try self.pushed.give(next),
                .refused => {},
                .unknown => try self.pushed.noteUnknown(),
            }
            try worker.cluster.io.sleep(.fromMilliseconds(3), .awake);
        }
    }

    /// Waits for what `push` brings, for so long that the server may lead no more when it comes.
    fn take(self: *Work, worker: *Worker) !void {
        while (worker.goesOn()) switch (try worker.run(&.{ "BLPOP", "queue", "2" })) {
            .done => |reply| if (reply == .array) {
                try self.taken.give(try std.fmt.parseInt(i64, reply.array[1].text, 10));
            },
            .refused => {},
            .unknown => try self.taken.noteUnknown(),
        };
    }

    /// All that is known in the end.
    fn check(self: *Work, worker: *Worker) !void {
        const count_text = (try worker.insist(&.{ "GET", "count" })).text;
        const total = try std.fmt.parseInt(i64, count_text, 10);
        const counted = &self.counted;
        if (total < counted.max) return error.CountLost;
        if (total > counted.set.count() + counted.unknown_count) return error.CountedTooMuch;
        if (total < counted.set.count()) return error.CountLost;

        const pool = (try worker.insist(&.{ "SMEMBERS", "pool" })).array;
        try self.checkMoved(pool, &self.added, &self.popped);
        const queue = (try worker.insist(&.{ "LRANGE", "queue", "0", "-1" })).array;
        try self.checkMoved(queue, &self.pushed, &self.taken);
    }

    /// Whatever went in is still there or has come out once.
    fn checkMoved(_: *Work, left: []const Reply, in: *Numbers, out: *Numbers) !void {
        var lost_count = in.set.count();
        var strange_count: u64 = 0;
        for (left) |reply| {
            const number = try std.fmt.parseInt(i64, reply.text, 10);
            if (out.set.contains(number)) return error.OutAndStillThere;
            if (in.set.contains(number)) lost_count -= 1 else strange_count += 1;
        }
        var numbers = out.set.keyIterator();
        while (numbers.next()) |number| {
            if (in.set.contains(number.*)) lost_count -= 1 else strange_count += 1;
        }
        if (strange_count > in.unknown_count) return error.NobodyPutItIn;
        if (lost_count > out.unknown_count) return error.Lost;
    }
};

/// Questions to one server that may still have no reply.
const Line = struct {
    client: ?Client = null,
    /// What was known when each of them was asked.
    known: std.ArrayList(i64) = .empty,

    fn close(self: *Line, gpa: Allocator) void {
        if (self.client) |*client| client.close();
        self.known.deinit(gpa);
        self.* = .{};
    }

    fn ask(self: *Line, work: *Work, node: *const Node) !void {
        const cluster = work.cluster;
        if (self.client == null) self.client = try .open(cluster.gpa, cluster.io, node.port, 1);
        try self.known.append(cluster.gpa, try work.counted.highest());
        try self.client.?.send(&.{ "GET", "count" });
    }

    fn hear(self: *Line, work: *Work) !void {
        const client = &(self.client orelse return);
        var arena_state: std.heap.ArenaAllocator = .init(work.cluster.gpa);
        defer arena_state.deinit();
        while (self.known.items.len > 0) {
            const reply = try client.receive(arena_state.allocator());
            const known = self.known.orderedRemove(0);
            if (reply != .text) continue;
            const number = try std.fmt.parseInt(i64, reply.text, 10);
            if (number < known) return error.OldValueRead;
            try work.counted.see(number);
        }
    }
};

const Task = *const fn (*Work, *Worker) anyerror!void;
const tasks_all = [_]Task{
    Work.count, Work.count,  Work.pop,  Work.pair, Work.pair, Work.read,
    Work.count, Work.expire, Work.push, Work.take, Work.take, Work.read,
};

fn runTask(task: Task, work: *Work, number: usize) anyerror!void {
    var worker: Worker = .init(work.cluster, number);
    defer worker.deinit();
    task(work, &worker) catch |err| {
        if (err != error.Canceled) {
            std.debug.print("client {d}: {t}\n", .{ number, err });
            work.cluster.stopping.store(true, .monotonic);
        }
        return err;
    };
}

pub fn main(init: std.process.Init) !void {
    const arena = init.arena.allocator();
    const args = try init.minimal.args.toSlice(arena);
    if (args.len < 3) return error.Usage;
    const failure = std.meta.stringToEnum(Failure, args[2]) orelse return error.Usage;
    const turns_count = if (args.len > 3) try std.fmt.parseInt(u32, args[3], 10) else 100;
    var totals: Totals = .{};
    var turns_left = turns_count;
    while (turns_left > 0) {
        // A power cut can also take what a server had made when it started for the first time
        const count = if (failure == .power) @min(turns_left, 10) else turns_left;
        try runCluster(init, args[1], failure, count, &totals);
        turns_left -= count;
    }
    std.debug.print("{t}: {d} turns in {d} s, {d} replies, {d} numbers counted\n", .{
        failure,
        turns_count,
        @divFloor(totals.lasted_ms, 1000),
        totals.replies_count,
        totals.numbers_count,
    });
}

const Totals = struct { lasted_ms: u64 = 0, replies_count: u64 = 0, numbers_count: i64 = 0 };

/// Run three servers from their first start to their end.
fn runCluster(
    init: std.process.Init,
    exe: []const u8,
    failure: Failure,
    turns_count: u32,
    totals: *Totals,
) !void {
    const io = init.io;
    const arena = init.arena.allocator();
    var seed: u64 = undefined;
    io.random(std.mem.asBytes(&seed));
    var prng = std.Random.DefaultPrng.init(seed);

    const root = try std.fmt.allocPrint(arena, ".zig-cache/tmp/group-{x}", .{seed});
    const cluster = try arena.create(Cluster);
    cluster.* = .{ .io = io, .gpa = init.gpa, .nodes = undefined };
    try setNodes(cluster, arena, exe, root);
    var wires: Io.Group = .init;
    defer wires.cancel(io);
    for (&cluster.wires, 0..) |*from, index| for (from, 0..) |*wire, other| {
        if (index != other) try wires.concurrent(io, Wire.carry, .{wire});
    };
    if (failure == .slow) for (&cluster.wires, 0..) |*from, index| for (from, 0..) |*wire, other| {
        if (index != other) wire.delay_ms.store(slow_ms, .monotonic);
    };
    for (&cluster.nodes) |*node| try cluster.start(node);
    defer for (&cluster.nodes) |*node| if (node.child != null) cluster.kill(node) catch {};
    errdefer std.debug.print("the data and the logs of the servers stay in {s}\n", .{root});

    var work: Work = .init(cluster);
    defer work.deinit();
    var tasks: [tasks_all.len]Io.Future(anyerror!void) = undefined;
    for (&tasks, tasks_all, 0..) |*future, task, number| {
        future.* = try io.concurrent(runTask, .{ task, &work, number });
    }
    const start_ms = nowMs(io);
    const result = runTurns(cluster, prng.random(), failure, turns_count);
    const lasted_ms = nowMs(io) - start_ms;
    result catch cluster.describeAll();
    cluster.stopping.store(true, .monotonic);
    var failed: ?anyerror = null;
    for (&tasks) |*task| task.await(io) catch |err| {
        failed = failed orelse err;
    };
    if (failed) |err| return err;
    try result;
    try checkEnd(cluster, &work);
    totals.lasted_ms += lasted_ms;
    totals.replies_count += cluster.done_count.load(.monotonic);
    totals.numbers_count += work.counted.max;
    for (&cluster.nodes) |*node| try cluster.kill(node);
    try Io.Dir.cwd().deleteTree(io, root);
}

fn runTurns(cluster: *Cluster, random: std.Random, failure: Failure, count: u32) !void {
    for (0..count) |turn| {
        if (cluster.stopping.load(.monotonic)) return;
        try cluster.awaitDone(random.uintLessThan(u64, 300));
        const leader = try cluster.awaitLeader(null);
        switch (failure) {
            .kill, .slow => try runKill(cluster, random, leader, turn),
            .freeze => try runFreeze(cluster, random, leader),
            .cut => try runCut(cluster, random, leader),
            .power => try runPower(cluster, random, leader, turn),
        }
    }
    try cluster.awaitDone(500);
}

fn runKill(cluster: *Cluster, random: std.Random, leader: *Node, turn: usize) !void {
    try cluster.kill(leader);
    // Now and then another one with it, so that there is no majority for a while
    const other = &cluster.nodes[leader.number % nodes_count];
    const is_both = turn % 10 == 9;
    if (is_both) try cluster.kill(other);
    if (turn % 10 == 4) {
        try fillLog(cluster);
    } else if (random.boolean()) {
        try cluster.io.sleep(.fromMilliseconds(random.uintLessThan(u32, 600)), .awake);
    }
    try cluster.start(leader);
    if (is_both) try cluster.start(other);
}

fn runPower(cluster: *Cluster, random: std.Random, leader: *Node, turn: usize) !void {
    var nodes: [nodes_count]*Node = undefined;
    for (&nodes, 0..) |*node, index| {
        node.* = &cluster.nodes[(leader.number - 1 + index) % nodes_count];
    }
    const count = if (turn % 2 == 0) nodes_count else random.intRangeAtMost(usize, 1, 2);
    const victims = nodes[0..count];
    try cluster.cutPower(victims, random);
    if (turn % 10 == 5 and count == 1) try fillLog(cluster);
    for (victims) |node| try cluster.start(node);
    if (random.uintLessThan(u32, 3) > 0) return;
    // Once more, while they find out what they have
    try cluster.io.sleep(.fromMilliseconds(random.uintLessThan(u32, 100)), .awake);
    try cluster.cutPower(victims, random);
    for (victims) |node| try cluster.start(node);
}

fn runFreeze(cluster: *Cluster, random: std.Random, leader: *Node) !void {
    // Then the others cannot tell it at once that they have a new leader. If there is nothing for
    // it to write either, for which it would need them, it does not even suspect that. Whoever
    // only reads may be told something old now
    const is_alone = random.boolean();
    if (is_alone) {
        cluster.avoided.store(leader.number, .monotonic);
        try cluster.io.sleep(.fromMilliseconds(20), .awake);
        cutOff(cluster, leader, true, true);
    }
    defer if (is_alone) {
        cutOff(cluster, leader, false, false);
        cluster.avoided.store(0, .monotonic);
    };
    try Cluster.signal(leader, .STOP);
    {
        errdefer Cluster.signal(leader, .CONT) catch {};
        _ = try cluster.awaitLeader(leader);
        try cluster.awaitDone(random.uintLessThan(u64, 200));
        // Somebody should have asked it something after others have been told something new
        const pause_ms = random.uintLessThan(u32, reply_timeout_ms);
        try cluster.io.sleep(.fromMilliseconds(pause_ms), .awake);
    }
    try Cluster.signal(leader, .CONT);
    if (is_alone) try cluster.io.sleep(.fromMilliseconds(raft_timeout_ms / 2), .awake);
}

fn runCut(cluster: *Cluster, random: std.Random, leader: *Node) !void {
    const which = random.uintLessThan(u32, 3);
    cutOff(cluster, leader, which != 1, which != 2);
    defer cutOff(cluster, leader, false, false);
    _ = try cluster.awaitLeader(leader);
    try cluster.awaitDone(random.uintLessThan(u64, 200));
}

/// Whether nothing goes from `node` to the others, and nothing from them to it.
fn cutOff(cluster: *Cluster, node: *const Node, from: bool, to: bool) void {
    const at = node.number - 1;
    for (0..nodes_count) |other| {
        if (other == at) continue;
        cluster.wires[at][other].is_cut.store(from, .monotonic);
        cluster.wires[other][at].is_cut.store(to, .monotonic);
    }
}

/// Write so much that the others have made a snapshot since the log was as the one has it that
/// stays away.
fn fillLog(cluster: *Cluster) !void {
    var worker: Worker = .init(cluster, 0);
    defer worker.deinit();
    const value: [100 * 1024]u8 = @splat('v');
    for (0..away_len / value.len) |number| {
        var buffer: [32]u8 = undefined;
        const key = try std.fmt.bufPrint(&buffer, "big:{d}", .{number % 10});
        _ = try worker.insist(&.{ "SET", key, &value });
    }
}

fn setNodes(cluster: *Cluster, arena: Allocator, exe: []const u8, root: []const u8) !void {
    const io = cluster.io;
    // Ports that are free now, and with all likelihood still are when the servers ask for them
    var listeners: [2 * nodes_count]Io.net.Server = undefined;
    for (&listeners) |*listener| listener.* = try listenForServer(io);
    for (&cluster.nodes, 0..) |*node, index| node.* = .{
        .number = @intCast(index + 1),
        .port = listeners[2 * index].socket.address.getPort(),
        .group_port = listeners[2 * index + 1].socket.address.getPort(),
        .argv = undefined,
        .dir = try std.fmt.allocPrint(arena, "{s}/{d}", .{ root, index + 1 }),
    };
    for (&cluster.wires, 0..) |*wires, from| for (wires, &cluster.nodes, 0..) |*wire, *node, to| {
        if (from == to) continue;
        wire.* = .{
            .io = io,
            .listener = try listenAnywhere(io),
            .to_port = node.group_port,
            .back = &cluster.wires[to][from],
        };
    };
    for (&listeners) |*listener| listener.deinit(io);
    for (&cluster.nodes, 0..) |*node, index| {
        const data_path = try std.fmt.allocPrint(arena, "{s}/data", .{node.dir});
        try Io.Dir.cwd().createDirPath(io, data_path);
        var nodes_text: Io.Writer.Allocating = .init(arena);
        for (&cluster.nodes, 0..) |*other, at| {
            if (at > 0) try nodes_text.writer.writeByte(',');
            const group_port = if (at == index) node.group_port else cluster.wires[index][at].port();
            try nodes_text.writer.print("{d}=127.0.0.1:{d}@{d}", .{
                other.number, other.port, group_port,
            });
        }
        node.argv = try arena.dupe([]const u8, &.{
            exe,
            "--dir",
            data_path,
            "--port",
            try std.fmt.allocPrint(arena, "{d}", .{node.port}),
            "--raft-id",
            try std.fmt.allocPrint(arena, "{d}", .{index + 1}),
            "--raft-nodes",
            nodes_text.written(),
            "--raft-timeout",
            std.fmt.comptimePrint("{d}", .{raft_timeout_ms}),
            "--raft-log-size",
            log_size,
        });
    }
}

/// At a port that the system does not give to clients. Otherwise one of them could have it while a
/// server is not there, which could not come back then.
fn listenForServer(io: Io) !Io.net.Server {
    while (true) {
        var number: u16 = undefined;
        io.random(std.mem.asBytes(&number));
        const address: Io.net.IpAddress = .{ .ip4 = .loopback(20_000 + number % 12_000) };
        return address.listen(io, .{}) catch |err| {
            if (err == error.AddressInUse) continue;
            return err;
        };
    }
}

fn listenAnywhere(io: Io) !Io.net.Server {
    const address: Io.net.IpAddress = .{ .ip4 = .loopback(0) };
    return address.listen(io, .{});
}

fn checkEnd(cluster: *Cluster, work: *Work) !void {
    var worker: Worker = .init(cluster, 0);
    defer worker.deinit();
    try work.check(&worker);

    // Nothing changes any more once the last keys have expired
    var arena_state: std.heap.ArenaAllocator = .init(cluster.gpa);
    defer arena_state.deinit();
    const start_ms = nowMs(cluster.io);
    while (true) {
        _ = arena_state.reset(.retain_capacity);
        const arena = arena_state.allocator();
        const leader = try cluster.awaitLeader(null);
        const want = try describe(cluster, arena, leader);
        const are_same = for (&cluster.nodes) |*node| {
            const found = try describe(cluster, arena, node);
            if (!std.mem.eql(u8, want, found)) break false;
        } else true;
        if (are_same) return;
        if (nowMs(cluster.io) - start_ms > patience_ms) return error.ServersDiffer;
        try cluster.io.sleep(.fromMilliseconds(50), .awake);
    }
}

/// All data of a server, the same text for the same data.
fn describe(cluster: *Cluster, arena: Allocator, node: *const Node) ![]const u8 {
    var client = try Client.open(cluster.gpa, cluster.io, node.port, patience_ms);
    defer client.close();
    _ = try client.ask(arena, &.{"READONLY"});
    const keys = try client.ask(arena, &.{ "KEYS", "*" });
    if (keys != .array) return error.WrongReply;
    var lines: std.ArrayList([]const u8) = .empty;
    for (keys.array) |key| {
        const kind = (try client.ask(arena, &.{ "TYPE", key.text })).text;
        const command: []const []const u8 = if (std.mem.eql(u8, kind, "string"))
            &.{ "GET", key.text }
        else if (std.mem.eql(u8, kind, "list"))
            &.{ "LRANGE", key.text, "0", "-1" }
        else if (std.mem.eql(u8, kind, "set"))
            &.{ "SMEMBERS", key.text }
        else
            &.{ "TYPE", key.text };
        const value = try client.ask(arena, command);
        const ttl = try client.ask(arena, &.{ "PEXPIRETIME", key.text });
        var text: Io.Writer.Allocating = .init(arena);
        try text.writer.print("{s} {s} {d}", .{ key.text, kind, ttl.integer });
        switch (value) {
            .text => |bytes| try text.writer.print(" {x}", .{std.hash.XxHash64.hash(0, bytes)}),
            .array => |items| {
                const words = try arena.alloc([]const u8, items.len);
                for (items, words) |item, *word| word.* = item.text;
                if (kind[0] == 's') std.mem.sort([]const u8, words, {}, isBefore);
                for (words) |word| try text.writer.print(" {s}", .{word});
            },
            // It has expired in between
            else => return error.WrongReply,
        }
        try lines.append(arena, text.written());
    }
    std.mem.sort([]const u8, lines.items, {}, isBefore);
    return std.mem.join(arena, "\n", lines.items);
}

fn isBefore(_: void, a: []const u8, b: []const u8) bool {
    return std.mem.order(u8, a, b) == .lt;
}
