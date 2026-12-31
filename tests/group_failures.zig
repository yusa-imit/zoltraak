//! Runs three servers as a group, and stops the one that leads again and again while clients work
//! (`synod_failures`, which says how). What a client is told has to be true from then on, whoever
//! leads, and in the end all three have the same data.
//!
//!     group-failures ZOLTRAAK kill|freeze|cut|slow [TURNS [cluster [LOG-SIZE]]]
//!     group-failures POWER-SERVER power [TURNS [cluster [LOG-SIZE]]]
//!
//! With `cluster` there is a second group, and slots move from one to the other and back all the
//! time (`second_group.zig`). To freeze or to cut off a server the log has to be so large that no
//! server needs a snapshot. That has the addresses of whoever made it, and so the way that is cut
//! here from that server to the others, which the one that takes the snapshot would use then.
//!
//! The clients (`Work`) each do something that goes wrong in its own way if a change is lost, made
//! twice, or seen before it is there for good.

const std = @import("std");
const client_mod = @import("group_test_client.zig");
const failures = @import("synod_failures");

const Allocator = std.mem.Allocator;
const Client = client_mod.Client;
const Cluster = failures.Cluster;
const Io = std.Io;
const Node = failures.Node;
const Numbers = failures.Numbers;
const Reply = client_mod.Reply;
const SecondGroup = @import("second_group.zig").SecondGroup;
const nodes_count = failures.nodes_count;
const patience_ms = failures.patience_ms;

/// How long the servers wait for a leader. As short as this machine allows, for there are many
/// turns.
const raft_timeout_ms = 250;
/// The log can hold this many bytes less than are written while a server stays away.
const log_size = "16mb";
const away_len = 24 * 1024 * 1024;

const program: failures.Program = .{
    .argv = argvOf,
    .leads = leads,
    .describe = describe,
    .status = statusOf,
    .election_ms = raft_timeout_ms,
};

pub fn main(init: std.process.Init) !void {
    return failures.run(Work, &program, init);
}

fn argvOf(arena: Allocator, start: *const failures.Start) Allocator.Error![]const []const u8 {
    const words = [_][]const u8{
        start.exe,
        "--dir",
        start.data_path,
        "--port",
        try std.fmt.allocPrint(arena, "{d}", .{start.members[start.number - 1].port}),
        "--raft-id",
        try std.fmt.allocPrint(arena, "{d}", .{start.number}),
        "--raft-nodes",
        try start.members_text(arena, .clients_and_group),
        "--raft-timeout",
        std.fmt.comptimePrint("{d}", .{raft_timeout_ms}),
        "--raft-log-size",
        if (start.options.len > 1) start.options[1] else log_size,
    };
    const in_cluster = [_][]const u8{ "--cluster-enabled", "yes" };
    return std.mem.concat(arena, []const u8, &.{
        &words, if (start.options.len > 0) &in_cluster else &.{},
    });
}

fn leads(cluster: *Cluster, node: *const Node) !bool {
    var arena_state: std.heap.ArenaAllocator = .init(cluster.gpa);
    defer arena_state.deinit();
    var client = try Client.open(cluster.gpa, cluster.io, node.port, cluster.reply_timeout_ms);
    defer client.close();
    const role = try client.ask(arena_state.allocator(), &.{"ROLE"});
    return role == .array and role.array.len > 0 and role.array[0].isText("master");
}

fn statusOf(cluster: *Cluster, arena: Allocator, node: *const Node) ![]const u8 {
    var client = try Client.open(cluster.gpa, cluster.io, node.port, cluster.reply_timeout_ms);
    defer client.close();
    const info = try client.ask(arena, &.{ "INFO", "replication" });
    return if (info == .text) info.text else error.WrongReply;
}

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
    /// All servers that may take its commands, of both groups if there are two.
    nodes: []const *const Node,
    client: ?Client = null,
    at: usize,
    arena_state: std.heap.ArenaAllocator,

    fn init(work: *const Work, number: usize) Worker {
        const nodes = work.nodes();
        return .{
            .cluster = work.cluster,
            .nodes = nodes,
            .at = number % nodes.len,
            .arena_state = .init(work.cluster.gpa),
        };
    }

    fn deinit(self: *Worker) void {
        self.leave();
        self.arena_state.deinit();
    }

    fn leave(self: *Worker) void {
        if (self.client) |*client| client.close();
        self.client = null;
        self.at = (self.at + 1) % self.nodes.len;
    }

    /// Go to the server that a reply names: `MOVED slot host:port`.
    fn follow(self: *Worker, message: []const u8) !void {
        const colon = std.mem.findScalarLast(u8, message, ':') orelse return error.WrongReply;
        const port = try std.fmt.parseInt(u16, message[colon + 1 ..], 10);
        self.leave();
        for (self.nodes, 0..) |node, index| {
            if (node.port == port) self.at = index;
        }
    }

    /// The reply is valid until the next call.
    fn run(self: *Worker, words: []const []const u8) !Outcome {
        return self.runAll(&.{words});
    }

    /// Send all commands at once. The outcome is that of the last one.
    fn runAll(self: *Worker, commands: []const []const []const u8) !Outcome {
        _ = self.arena_state.reset(.retain_capacity);
        const io = self.cluster.io;
        const node = self.nodes[self.at];
        const avoided = self.cluster.avoided.load(.monotonic);
        if (avoided > 0 and node == &self.cluster.nodes[avoided - 1]) {
            self.leave();
            return .refused;
        }
        if (self.client == null) {
            const timeout_ms = self.cluster.reply_timeout_ms;
            self.client = Client.open(self.cluster.gpa, io, node.port, timeout_ms) catch |err| {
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
        var moved: ?[]const u8 = null;
        for (commands) |_| {
            last = try client.receive(self.arena_state.allocator());
            if (last == .failure and std.mem.startsWith(u8, last.failure, "MOVED ")) {
                moved = last.failure;
            }
        }
        if (moved) |message| {
            if (last != .failure) return error.WrongReply;
            try self.follow(message);
            return .refused;
        }
        if (last == .failure) {
            const is_known = for ([_][]const u8{
                "READONLY", "MASTERDOWN", "EXECABORT", "CLUSTERDOWN", "TRYAGAIN",
            }) |start| {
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
        return self.cluster.goes_on();
    }

    /// Run a command until it is done, though that may do it more than once.
    fn insist(self: *Worker, words: []const []const u8) !Reply {
        const start_ms = failures.now_ms(self.cluster.io);
        while (failures.now_ms(self.cluster.io) - start_ms < patience_ms) {
            switch (try self.run(words)) {
                .done => |reply| return reply,
                .refused, .unknown => {},
            }
        }
        return error.NoProgress;
    }
};

const Task = *const fn (*Work, *Worker) anyerror!void;
const tasks = [_]Task{
    Work.count, Work.count,  Work.pop,  Work.pair, Work.pair, Work.read,
    Work.count, Work.expire, Work.push, Work.take, Work.take, Work.read,
    Work.move,  Work.stop,
};

const Work = struct {
    cluster: *Cluster,
    counted: Numbers,
    popped: Numbers,
    added: Numbers,
    taken: Numbers,
    pushed: Numbers,
    second: ?*SecondGroup = null,
    nodes_buffer: [2 * nodes_count]*const Node = undefined,

    pub const clients_count = tasks.len;

    pub fn init(cluster: *Cluster) Work {
        const numbers: Numbers = .init(cluster.io, cluster.gpa);
        return .{
            .cluster = cluster,
            .counted = numbers,
            .popped = numbers,
            .added = numbers,
            .taken = numbers,
            .pushed = numbers,
        };
    }

    pub fn deinit(self: *Work) void {
        for ([_]*Numbers{
            &self.counted, &self.popped, &self.added, &self.taken, &self.pushed,
        }) |numbers| numbers.deinit();
        if (self.second) |second| second.destroy();
    }

    pub fn prepare(self: *Work) !void {
        for (&self.cluster.nodes, self.nodes_buffer[0..nodes_count]) |*node, *place| {
            place.* = node;
        }
        if (!SecondGroup.isWanted(self.cluster)) return;
        self.second = try .create(self.cluster);
        self.nodes_buffer = self.second.?.nodes();
    }

    fn nodes(self: *const Work) []const *const Node {
        return if (self.second != null) &self.nodes_buffer else self.nodes_buffer[0..nodes_count];
    }

    fn move(self: *Work, _: *Worker) !void {
        if (self.second) |second| return second.moveSlots();
    }

    fn stop(self: *Work, _: *Worker) !void {
        if (self.second) |second| return second.stopServers();
    }

    pub fn run(self: *Work, number: usize) !void {
        var worker: Worker = .init(self, number);
        defer worker.deinit();
        return tasks[number](self, &worker);
    }

    /// Write so much that the others have made a snapshot since the log was as the one has it that
    /// stays away.
    pub fn fill(self: *Work) !void {
        var worker: Worker = .init(self, 0);
        defer worker.deinit();
        const value: [100 * 1024]u8 = @splat('v');
        // About half of it goes to the second group
        const len: usize = if (self.second != null) 2 * away_len else away_len;
        for (0..len / value.len) |number| {
            var buffer: [32]u8 = undefined;
            const key = try std.fmt.bufPrint(&buffer, "big:{d}", .{number % 10});
            _ = try worker.insist(&.{ "SET", key, &value });
        }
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
                .unknown => try numbers.unknown_note(),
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
        var lines: [2 * nodes_count]Line = @splat(.{});
        defer for (&lines) |*line| line.close(worker.cluster.gpa);
        while (worker.goesOn()) {
            for (lines[0..worker.nodes.len], worker.nodes) |*line, node| {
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
                .unknown => try self.added.unknown_note(),
            }
            if (@mod(next, 3) == 0) continue;
            switch (try worker.run(&.{ "SPOP", "pool" })) {
                .done => |reply| if (reply == .text) {
                    try self.popped.give(try std.fmt.parseInt(i64, reply.text, 10));
                },
                .refused => {},
                .unknown => try self.popped.unknown_note(),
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
                try worker.run(&.{ "EVAL", script, "2", "{pairs}", "{pairs}:list" })
            else
                try worker.runAll(&.{
                    &.{"MULTI"},                        &.{ "INCR", "{pairs}" },
                    &.{ "RPUSH", "{pairs}:list", "x" }, &.{"EXEC"},
                });
            const outcome = try worker.runAll(&.{
                &.{"MULTI"}, &.{ "GET", "{pairs}" }, &.{ "LLEN", "{pairs}:list" }, &.{"EXEC"},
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
                .unknown => try self.pushed.unknown_note(),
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
            .unknown => try self.taken.unknown_note(),
        };
    }

    /// All that is known in the end.
    pub fn check(self: *Work) !void {
        var worker: Worker = .init(self, 0);
        defer worker.deinit();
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
        if (self.second) |second| try second.check();
    }

    fn checkMoved(self: *Work, left: []const Reply, in: *Numbers, out: *Numbers) !void {
        const gpa = self.cluster.gpa;
        const numbers = try gpa.alloc(i64, left.len);
        defer gpa.free(numbers);
        for (left, numbers) |reply, *number| {
            number.* = try std.fmt.parseInt(i64, reply.text, 10);
        }
        return Numbers.moved_check(numbers, in, out);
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

/// All data of a server, the same text for the same data. Waits until none of it goes away.
fn describe(cluster: *Cluster, arena: Allocator, node: *const Node) ![]const u8 {
    const start_ms = failures.now_ms(cluster.io);
    while (failures.now_ms(cluster.io) - start_ms < patience_ms) {
        const described = describeOnce(cluster, arena, node) catch |err|
            if (client_mod.isGone(err)) null else return err;
        if (described) |text| return text;
        try cluster.io.sleep(.fromMilliseconds(5), .awake);
    }
    return error.KeysStillGo;
}

/// Null if a key has gone in between.
fn describeOnce(cluster: *Cluster, arena: Allocator, node: *const Node) !?[]const u8 {
    var opened = try Client.open(cluster.gpa, cluster.io, node.port, patience_ms);
    defer opened.close();
    const client = &opened;
    _ = try client.ask(arena, &.{"READONLY"});
    const keys = try client.ask(arena, &.{ "KEYS", "*" });
    if (keys != .array) return error.WrongReply;
    const kinds = try askEach(arena, client, "TYPE", keys.array);
    const ttls = try askEach(arena, client, "PEXPIRETIME", keys.array);
    for (kinds, ttls) |kind, ttl| if (try isGone(kind) or try isGone(ttl)) return null;
    const commands = try arena.alloc([]const []const u8, keys.array.len);
    for (keys.array, kinds, commands) |key, kind, *words| {
        words.* = try arena.dupe([]const u8, if (std.mem.eql(u8, kind.text, "string"))
            &.{ "GET", key.text }
        else if (std.mem.eql(u8, kind.text, "list"))
            &.{ "LRANGE", key.text, "0", "-1" }
        else if (std.mem.eql(u8, kind.text, "set"))
            &.{ "SMEMBERS", key.text }
        else
            &.{ "TYPE", key.text });
    }
    const values = try client.askAll(arena, commands);
    var lines: std.ArrayList([]const u8) = .empty;
    for (keys.array, kinds, ttls, values) |key, kind_reply, ttl, value| {
        if (try isGone(value)) return null;
        const kind = kind_reply.text;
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
            else => return error.WrongReply,
        }
        try lines.append(arena, text.written());
    }
    std.mem.sort([]const u8, lines.items, {}, isBefore);
    return try std.mem.join(arena, "\n", lines.items);
}

/// What `name` says of each key.
fn askEach(arena: Allocator, client: *Client, name: []const u8, keys: []const Reply) ![]Reply {
    const commands = try arena.alloc([]const []const u8, keys.len);
    for (keys, commands) |key, *words| words.* = try arena.dupe([]const u8, &.{ name, key.text });
    return client.askAll(arena, commands);
}

/// Whether the key has expired, or is one of those that a server still removes after it has given
/// their slot away.
fn isGone(reply: Reply) !bool {
    if (reply != .failure) return reply == .none;
    if (std.mem.startsWith(u8, reply.failure, "MOVED ")) return true;
    std.debug.print("a server says of a key: {s}\n", .{reply.failure});
    return error.WrongReply;
}

fn isBefore(_: void, a: []const u8, b: []const u8) bool {
    return std.mem.order(u8, a, b) == .lt;
}
