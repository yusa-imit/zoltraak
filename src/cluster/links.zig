//! How the groups of a cluster (`docs/adr/0001`) tell each other what they know.
//!
//! The server that leads a group talks to those that lead the others, on the port for clients. It
//! tells all of them at once when something is new, and every second it asks one of them whether
//! both know the same, for what got lost. Both are the same command:
//!
//!     CLUSTER FACTS digest [facts [MEET]]
//!
//! Whoever gets that learns from `facts` (see `table.zig`), and answers with all that it knows, or
//! with nothing if `digest` is that of its own facts. Only with MEET, which is there when somebody
//! has said CLUSTER MEET, a group comes into a cluster by that.
//!
//! Nobody says what may still turn out never to have been: only facts that most servers of the
//! group have in their logs are told.
//!
//! Allocation: a few copies of the table in the form of a text, while groups talk.

const std = @import("std");
const Config = @import("../storage/config.zig").Config;
const Group = @import("../group.zig").Group;
const Peer = @import("../network/peer.zig").Peer;
const Table = @import("table.zig").Table;
const TableGroup = @import("table.zig").Group;
const synod = @import("synod");

const Allocator = std.mem.Allocator;
const Io = std.Io;
const Node = synod.group.Node;

/// More than any table has: each slot apart from its neighbors, and as many groups as there can be.
const facts_len_max = 16 * 1024 * 1024;

/// How often another group is asked when nothing is new.
const interval: Io.Timeout = .{ .duration = .{ .raw = .fromSeconds(1), .clock = .awake } };

/// How long another server has for its answer.
pub const answer_ms = 2000;

pub const Digest = [2 * std.crypto.hash.sha2.Sha256.digest_length]u8;

pub fn digestOf(facts: []const u8) Digest {
    var digest: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(facts, &digest, .{});
    return std.fmt.bytesToHex(digest, .lower);
}

/// All that the table has. Whoever calls this has the turn.
pub fn factsOf(arena: Allocator, table: *const Table) error{OutOfMemory}![]const u8 {
    var text: Io.Writer.Allocating = .init(arena);
    table.write(&text.writer) catch return error.OutOfMemory;
    return text.written();
}

pub const Answer = union(enum) {
    /// What the other server knows. Nothing if it knows the same.
    facts: []const u8,
    /// Why there are none.
    refusal: []const u8,
};

/// What to ask whom.
pub const Question = struct {
    host: []const u8,
    port: u16,
    words: []const []const u8,
};

/// One exchange with another server, without the turn.
fn exchange(io: Io, arena: Allocator, config: *Config, question: *const Question) !Answer {
    const wait: Io.Timeout = .{
        .duration = .{ .raw = .fromMilliseconds(answer_ms), .clock = .awake },
    };
    const peer: Peer = try .connect(io, question.host, question.port, wait);
    defer peer.close();
    if (try peer.logIn(arena, config)) |refusal| return .{ .refusal = refusal[1..] };
    return ask(&peer, arena, question.words);
}

/// CLUSTER FACTS on a connection that is there.
pub fn ask(peer: *const Peer, arena: Allocator, words: []const []const u8) !Answer {
    const reply = try peer.ask(arena, words);
    if (reply.len == 0) return error.InvalidAnswer;
    if (reply[0] == '-') return .{ .refusal = reply[1..] };
    if (reply[0] != '$') return error.InvalidAnswer;
    const len = std.fmt.parseInt(usize, reply[1..], 10) catch return error.InvalidAnswer;
    if (len > facts_len_max) return error.InvalidAnswer;
    const facts = try arena.alloc(u8, len + 2);
    try peer.read(facts);
    return .{ .facts = facts[0..len] };
}

/// An exchange that others wait for only as long as they like.
pub const Asking = struct {
    arena_state: std.heap.ArenaAllocator,
    question: Question,
    future: Io.Future(void) = undefined,
    is_done: Io.Event = .unset,
    outcome: anyerror!Answer = error.Timeout,

    /// `self` and what is in `question` stay where they are until `end`.
    pub fn start(self: *Asking, group: *Group, question: Question) !void {
        self.* = .{ .arena_state = .init(group.gpa), .question = question };
        errdefer self.arena_state.deinit();
        const config = group.server.state.config;
        self.future = try group.io.concurrent(answer, .{ self, group.io, config });
    }

    fn answer(self: *Asking, io: Io, config: *Config) void {
        self.outcome = exchange(io, self.arena_state.allocator(), config, &self.question);
        self.is_done.set(io);
    }

    pub fn end(self: *Asking, io: Io) void {
        self.future.cancel(io);
        self.arena_state.deinit();
    }
};

/// What the task of a group does that keeps the others informed.
pub fn run(group: *Group) Io.Cancelable!void {
    const io = group.io;
    while (true) {
        group.cluster_news.waitTimeout(io, interval) catch |err| switch (err) {
            error.Timeout => {},
            error.Canceled => return error.Canceled,
        };
        const is_new = group.cluster_news.isSet();
        group.cluster_news.reset();
        tellOthers(group, is_new) catch |err| switch (err) {
            error.Canceled => return error.Canceled,
            else => std.log.warn("could not tell the cluster what is new: {t}", .{err}),
        };
    }
}

/// What a group shall hear, and where its servers are. All of it was copied with the turn.
const Message = struct {
    nodes: []const Node,
    words: []const []const u8,
};

/// Tell all others if something is new, and otherwise only ask one of them.
fn tellOthers(group: *Group, is_new: bool) !void {
    const io = group.io;
    if (is_new) try group.settleCluster();
    var arena_state: std.heap.ArenaAllocator = .init(group.gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const messages = try chooseMessages(group, arena, is_new) orelse return;
    var tasks: Io.Group = .init;
    defer tasks.cancel(io);
    for (messages) |*message| try tasks.concurrent(io, tell, .{ group, message });
    try tasks.await(io);
}

/// Null if this server has nothing to say.
fn chooseMessages(group: *Group, arena: Allocator, is_new: bool) !?[]const Message {
    try group.server.turn.take();
    defer group.server.turn.pass();
    const cluster = if (group.cluster) |*cluster| cluster else return null;
    if (!group.host.leads() or cluster.table.cluster == null) return null;
    // Something has come since, and `cluster_news` is set again
    if (!group.isClusterSettled()) return null;
    const own_place = cluster.table.find(&(cluster.own orelse return null)) orelse return null;
    var others_count: usize = 0;
    for (cluster.table.groups.items, 0..) |*other, place| {
        others_count += @intFromBool(place != own_place and !other.isGone());
    }
    if (others_count == 0) return null;

    const facts = try factsOf(arena, &cluster.table);
    const digest = try arena.dupe(u8, &digestOf(facts));
    const all_words = [_][]const u8{ "CLUSTER", "FACTS", digest, facts };
    const words = try arena.dupe([]const u8, all_words[0..if (is_new) 4 else 3]);
    const random_source: std.Random.IoSource = .{ .io = group.io };
    const chosen = random_source.interface().uintLessThan(usize, others_count);
    var messages: std.ArrayList(Message) = .empty;
    var count: usize = 0;
    for (cluster.table.groups.items, 0..) |*other, place| {
        if (place == own_place or other.isGone()) continue;
        defer count += 1;
        if (!is_new and count != chosen) continue;
        const nodes = try nodesOf(arena, other);
        try messages.append(arena, .{ .nodes = nodes, .words = words });
    }
    return messages.items;
}

/// The servers of a group, the one that leads first.
pub fn nodesOf(arena: Allocator, group: *const TableGroup) error{OutOfMemory}![]const Node {
    const known = if (group.nodes) |*nodes| nodes.all() else return &.{};
    const nodes = try arena.dupe(Node, known);
    for (nodes) |*node| node.host = try arena.dupe(u8, node.host);
    for (nodes) |*node| if (node.id == group.leader) std.mem.swap(Node, node, &nodes[0]);
    return nodes;
}

/// Say it to the server that leads the group. If that is another one by now, one of them knows.
fn tell(group: *Group, message: *const Message) Io.Cancelable!void {
    const io = group.io;
    for (message.nodes) |*node| {
        var asking: Asking = undefined;
        const question: Question = .{
            .host = node.host,
            .port = node.port,
            .words = message.words,
        };
        asking.start(group, question) catch return;
        defer asking.end(io);
        asking.is_done.waitTimeout(io, .{
            .duration = .{ .raw = .fromMilliseconds(answer_ms), .clock = .awake },
        }) catch |err| switch (err) {
            error.Timeout => continue,
            error.Canceled => return error.Canceled,
        };
        const answer = asking.outcome catch continue;
        if (answer != .facts) continue;
        if (answer.facts.len == 0) return;
        try group.server.turn.take();
        defer group.server.turn.pass();
        if (!group.host.leads()) return;
        _ = group.learn(answer.facts) catch |err| {
            std.log.warn("could not learn what {f} knows of the cluster: {t}", .{ node.*, err });
        };
        return;
    }
}
