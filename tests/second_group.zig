//! A second group beside the one of a failure test (`group_failures.zig`), both of them in one
//! cluster. A quarter of all slots after the other moves from one group to the other and back while
//! servers of both are stopped.

const std = @import("std");
const client_mod = @import("group_test_client.zig");
const failures = @import("synod_failures");

const Allocator = std.mem.Allocator;
const Client = client_mod.Client;
const Cluster = failures.Cluster;
const Io = std.Io;
const Node = failures.Node;
const Reply = client_mod.Reply;
const nodes_count = failures.nodes_count;
const patience_ms = failures.patience_ms;

const slot_count = 16384;
const quarter_len = slot_count / 4;
/// Keys that nobody changes, so that a move takes some time.
const kept_count = 5000;
const kept_len = 400;

pub const SecondGroup = struct {
    first: *Cluster,
    cluster: *Cluster,
    arena_state: std.heap.ArenaAllocator,
    wires: Io.Group = .init,
    /// One server of each group, which stands for the group when slots move to it.
    ids: [2][]const u8 = undefined,
    prng: std.Random.DefaultPrng,
    /// The group that was the last one to say that it gives a quarter of the slots away.
    givers: [4]?usize = @splat(null),
    /// How often a quarter was given away, and how often it is known that it got there.
    given_count: u32 = 0,
    moved_count: u32 = 0,
    /// What was asked for the keys that stay: `SET key value`.
    kept: [kept_count][3][]const u8 = undefined,

    /// Whether the servers of `first` were started for a cluster.
    pub fn isWanted(first: *const Cluster) bool {
        for (first.nodes[0].argv) |word| {
            if (std.mem.eql(u8, word, "--cluster-enabled")) return true;
        }
        return false;
    }

    /// Start three more servers, let the two groups meet, and write the keys that stay.
    pub fn create(first: *Cluster) !*SecondGroup {
        const io = first.io;
        const self = try first.gpa.create(SecondGroup);
        var seed: u64 = undefined;
        io.random(std.mem.asBytes(&seed));
        self.* = .{
            .first = first,
            .cluster = undefined,
            .arena_state = .init(first.gpa),
            .prng = .init(seed),
        };
        const arena = self.arena_state.allocator();
        self.cluster = try arena.create(Cluster);
        self.cluster.* = .{
            .io = io,
            .gpa = first.gpa,
            .program = first.program,
            .reply_timeout_ms = first.reply_timeout_ms,
        };
        errdefer self.destroy();
        const root = std.fs.path.dirname(first.nodes[0].dir).?;
        const own_root = try std.fmt.allocPrint(arena, "{s}/second", .{root});
        const exe = first.nodes[0].argv[0];
        // Otherwise a server of this group could get the port that one of the first will ask for
        for (&first.nodes) |*node| try answerWait(first, node);
        try self.cluster.prepare(arena, exe, &.{"cluster"}, own_root);
        for (&self.cluster.wires, 0..) |*from, index| for (from, 0..) |*wire, other| {
            if (index != other) try self.wires.concurrent(io, failures.Wire.carry, .{wire});
        };
        for (&self.cluster.nodes) |*node| try self.cluster.start(node);
        try self.meet(arena);
        try self.keep(arena);
        return self;
    }

    pub fn destroy(self: *SecondGroup) void {
        const gpa = self.first.gpa;
        for (&self.cluster.nodes) |*node| {
            if (node.child != null) self.cluster.kill(node) catch {};
        }
        self.wires.cancel(self.first.io);
        self.arena_state.deinit();
        gpa.destroy(self);
    }

    fn meet(self: *SecondGroup, arena: Allocator) !void {
        const begin = [_][]const u8{ "CLUSTER", "ADDSLOTSRANGE", "0", "16383" };
        const begun = try askLeader(self.first, arena, &begin);
        // It was asked twice if the leader has changed in between
        const is_begun = begun == .failure and
            std.mem.find(u8, begun.failure, "to groups already") != null;
        if (!begun.isText("OK") and !is_begun) return error.WrongReply;
        const leader = try self.cluster.leader_wait(null);
        const port = try std.fmt.allocPrint(arena, "{d}", .{leader.port});
        const words = [_][]const u8{ "CLUSTER", "MEET", "127.0.0.1", port };
        // Most servers of the group have to know first that there is a cluster
        const io = self.first.io;
        const start_ms = failures.now_ms(io);
        while (!(try askLeader(self.first, arena, &words)).isText("OK")) {
            if (failures.now_ms(io) - start_ms > patience_ms) return error.NoProgress;
            try io.sleep(.fromMilliseconds(20), .awake);
        }
        for ([_]*Cluster{ self.first, self.cluster }, &self.ids) |cluster, *id| {
            id.* = (try askLeader(cluster, arena, &.{ "CLUSTER", "MYID" })).text;
        }
    }

    fn keep(self: *SecondGroup, arena: Allocator) !void {
        for (&self.kept, 0..) |*pair, number| {
            const value = try arena.create([kept_len]u8);
            @memset(value, '.');
            _ = try std.fmt.bufPrint(value, "{d}", .{number});
            pair.* = .{ "SET", try std.fmt.allocPrint(arena, "kept:{d}", .{number}), value };
        }
        var commands: [kept_count][]const []const u8 = undefined;
        for (&commands, &self.kept) |*words, *kept| words.* = kept;
        for (try askLeaderAll(self.first, arena, &commands)) |reply| {
            if (!reply.isText("OK")) return error.WrongReply;
        }
    }

    /// Every server of both groups.
    pub fn nodes(self: *const SecondGroup) [2 * nodes_count]*const Node {
        var all: [2 * nodes_count]*const Node = undefined;
        for (0..nodes_count) |index| {
            all[index] = &self.first.nodes[index];
            all[nodes_count + index] = &self.cluster.nodes[index];
        }
        return all;
    }

    // ---- while the clients work -----------------------------------------------------------------

    /// Move one quarter of the slots after the other, whoever has it.
    pub fn moveSlots(self: *SecondGroup) !void {
        const io = self.first.io;
        const groups = [_]*Cluster{ self.first, self.cluster };
        const random = self.prng.random();
        while (self.first.goes_on()) {
            var arena_state: std.heap.ArenaAllocator = .init(self.first.gpa);
            defer arena_state.deinit();
            const arena = arena_state.allocator();
            const quarter = random.uintLessThan(u32, 4);
            const start = quarter * quarter_len;
            const from = random.uintLessThan(usize, 2);
            // One of them has it. What the other one says, or both if none leads now, is no matter
            for ([_]usize{ from, 1 - from }) |place| {
                const words = [_][]const u8{
                    "CLUSTER",
                    "MIGRATESLOTS",
                    "SLOTSRANGE",
                    try std.fmt.allocPrint(arena, "{d}", .{start}),
                    try std.fmt.allocPrint(arena, "{d}", .{start + quarter_len - 1}),
                    "NODE",
                    self.ids[1 - place],
                };
                if (!try askWhatever(groups[place], arena, &words)) continue;
                self.given_count += 1;
                if (self.givers[quarter] == 1 - place) self.moved_count += 1;
                self.givers[quarter] = place;
            }
            try io.sleep(.fromMilliseconds(random.uintLessThan(u32, 100)), .awake);
            if (random.uintLessThan(u32, 8) > 0) continue;
            const cancel = [_][]const u8{ "CLUSTER", "CANCELSLOTMIGRATIONS" };
            for (groups) |group| _ = try askWhatever(group, arena, &cancel);
        }
    }

    /// Stop the server that leads this group now and then, at another time than those of the first.
    pub fn stopServers(self: *SecondGroup) !void {
        const io = self.first.io;
        // The other one that uses `prng` runs at the same time
        var prng: std.Random.DefaultPrng = .init(self.prng.s[0]);
        const random = prng.random();
        while (true) {
            try io.sleep(.fromMilliseconds(random.intRangeLessThan(u32, 100, 1500)), .awake);
            if (!self.first.goes_on()) return;
            const leader = try self.cluster.leader_wait(null);
            const pause_ms = random.uintLessThan(u32, 600);
            if (random.boolean()) {
                try self.cluster.kill(leader);
                try io.sleep(.fromMilliseconds(pause_ms), .awake);
                try self.cluster.start(leader);
            } else {
                try Cluster.signal(leader, .STOP);
                io.sleep(.fromMilliseconds(pause_ms), .awake) catch |err| {
                    Cluster.signal(leader, .CONT) catch {};
                    return err;
                };
                try Cluster.signal(leader, .CONT);
            }
        }
    }

    // ---- in the end -----------------------------------------------------------------------------

    /// Every key that nobody has changed is in one of the groups, and all servers of the second
    /// group are the same. Then end them.
    pub fn check(self: *SecondGroup) !void {
        var arena_state: std.heap.ArenaAllocator = .init(self.first.gpa);
        defer arena_state.deinit();
        const arena = arena_state.allocator();
        for ([_]*Cluster{ self.first, self.cluster }) |cluster| try quietWait(cluster, arena);
        try self.checkKept(arena);
        try self.checkSame();
        std.debug.print("{d} of {d} moves got to their end before the next one\n", .{
            self.moved_count, self.given_count,
        });
        if (self.moved_count == 0 and self.given_count > 20) return error.NothingMoved;
        for (&self.cluster.nodes) |*node| try self.cluster.kill(node);
    }

    fn checkKept(self: *SecondGroup, arena: Allocator) !void {
        const has_seen = try arena.alloc(bool, kept_count);
        @memset(has_seen, false);
        for ([_]*Cluster{ self.first, self.cluster }) |cluster| {
            var commands: [kept_count][]const []const u8 = undefined;
            for (&commands, &self.kept) |*words, *kept| {
                words.* = try arena.dupe([]const u8, &.{ "GET", kept[1] });
            }
            const replies = try askLeaderAll(cluster, arena, &commands);
            for (has_seen, &self.kept, replies) |*has, *kept, reply| {
                const is_moved = reply == .failure and
                    std.mem.startsWith(u8, reply.failure, "MOVED ");
                if (is_moved) continue;
                if (!reply.isText(kept[2])) return error.KeyLost;
                if (has.*) return error.KeyInBothGroups;
                has.* = true;
            }
        }
        if (std.mem.findScalar(bool, has_seen, false) != null) return error.SlotsWithoutGroup;
    }

    fn checkSame(self: *SecondGroup) !void {
        const io = self.first.io;
        const describe = self.cluster.program.describe;
        const start_ms = failures.now_ms(io);
        while (true) {
            var arena_state: std.heap.ArenaAllocator = .init(self.first.gpa);
            defer arena_state.deinit();
            const arena = arena_state.allocator();
            const want = try describe(self.cluster, arena, &self.cluster.nodes[0]);
            const are_same = for (self.cluster.nodes[1..]) |*node| {
                if (!std.mem.eql(u8, want, try describe(self.cluster, arena, node))) break false;
            } else true;
            if (are_same) return;
            if (failures.now_ms(io) - start_ms > patience_ms) return error.ServersDiffer;
            try io.sleep(.fromMilliseconds(50), .awake);
        }
    }
};

/// Wait until a server has all its ports.
fn answerWait(cluster: *Cluster, node: *const Node) !void {
    const start_ms = failures.now_ms(cluster.io);
    while (failures.now_ms(cluster.io) - start_ms < patience_ms) {
        if (cluster.program.leads(cluster, node)) |_| return else |err| {
            if (err == error.Canceled) return err;
        }
        try cluster.io.sleep(.fromMilliseconds(5), .awake);
    }
    return error.NoAnswer;
}

fn openLeader(cluster: *Cluster) !Client {
    const leader = try cluster.leader_wait(null);
    return .open(cluster.gpa, cluster.io, leader.port, patience_ms);
}

fn askLeader(cluster: *Cluster, arena: Allocator, words: []const []const u8) !Reply {
    return (try askLeaderAll(cluster, arena, &.{words}))[0];
}

/// Ask again if the server did not lead until it had answered everything, so it has to be no matter
/// if the commands run twice.
fn askLeaderAll(
    cluster: *Cluster,
    arena: Allocator,
    commands: []const []const []const u8,
) ![]const Reply {
    const start_ms = failures.now_ms(cluster.io);
    while (failures.now_ms(cluster.io) - start_ms < patience_ms) {
        const leader = try cluster.leader_wait(null);
        if (askAll(cluster, arena, leader, commands)) |replies| {
            if (try stillLeads(cluster, leader)) return replies;
        } else |err| if (!client_mod.isGone(err)) return err;
        try cluster.io.sleep(.fromMilliseconds(20), .awake);
    }
    return error.NoLeader;
}

fn askAll(
    cluster: *Cluster,
    arena: Allocator,
    node: *const Node,
    commands: []const []const []const u8,
) ![]const Reply {
    var client = try Client.open(cluster.gpa, cluster.io, node.port, patience_ms);
    defer client.close();
    return client.askAll(arena, commands);
}

fn stillLeads(cluster: *Cluster, node: *const Node) !bool {
    return cluster.program.leads(cluster, node) catch |err| {
        return if (err == error.Canceled) err else false;
    };
}

/// Returns whether it was OK. The server may be stopped while it does that.
fn askWhatever(cluster: *Cluster, arena: Allocator, words: []const []const u8) !bool {
    const leader = try cluster.leader_wait(null);
    var client = Client.open(cluster.gpa, cluster.io, leader.port, 300) catch |err| {
        return if (err == error.Canceled) err else false;
    };
    defer client.close();
    const reply = client.ask(arena, words) catch |err| {
        return if (err == error.Canceled) err else false;
    };
    return reply.isText("OK");
}

/// Wait until no slots are on their way, and the group has no keys of slots that it has lost.
fn quietWait(cluster: *Cluster, arena: Allocator) !void {
    const start_ms = failures.now_ms(cluster.io);
    while (failures.now_ms(cluster.io) - start_ms < patience_ms) {
        if (isQuiet(cluster, arena)) |is_quiet| {
            if (is_quiet) return;
        } else |err| if (!client_mod.isGone(err)) return err;
        try cluster.io.sleep(.fromMilliseconds(50), .awake);
    }
    return error.NoProgress;
}

fn isQuiet(cluster: *Cluster, arena: Allocator) !bool {
    var client = try openLeader(cluster);
    defer client.close();
    const moves = try client.ask(arena, &.{ "CLUSTER", "GETSLOTMIGRATIONS" });
    if (moves != .array) return error.WrongReply;
    for (moves.array) |move| {
        // `running` and the like, but not of an import that whoever sent it has left there
        const fields = move.array;
        const is_export = for (fields) |field| {
            if (field.isText("EXPORT")) break true;
        } else false;
        if (!is_export) continue;
        for (fields) |field| if (field.isText("running")) return false;
    }
    const keys = try client.ask(arena, &.{ "KEYS", "*" });
    if (keys != .array) return error.WrongReply;
    const commands = try arena.alloc([]const []const u8, keys.array.len);
    for (commands, keys.array) |*words, key| {
        words.* = try arena.dupe([]const u8, &.{ "TYPE", key.text });
    }
    for (try client.askAll(arena, commands)) |reply| if (reply == .failure) return false;
    return true;
}
