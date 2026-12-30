//! Messages of PUBLISH for the other servers of a cluster.
//!
//! Clients of Redis Cluster publish on any server and listen on any server. So whoever gets a
//! message from a client sends it to all others, of its own group too:
//!
//!     CLUSTER PUBLISH channel message [channel message ...]
//!
//! As in Redis, a message gets there once or not at all: what comes while a server is gone, or
//! while more waits for it than `waiting_len_max`, is lost for that server. Messages from one
//! server arrive in their order.
//!
//! Each of the others has a task here, so that nobody waits for one that is slow. There are none
//! before the first message.
//!
//! Allocation: what waits for each of the others.

const std = @import("std");
const Config = @import("../storage/config.zig").Config;
const Group = @import("../group.zig").Group;
const Outgoing = @import("../storage/pubsub.zig").Outgoing;
const Peer = @import("../network/peer.zig").Peer;
const Table = @import("table.zig").Table;
const synod = @import("synod");

const Allocator = std.mem.Allocator;
const Io = std.Io;
const Node = synod.group.Node;

/// So much may wait for one server.
const waiting_len_max = 32 * 1024 * 1024;
/// More than that is given back once it is sent.
const waiting_len_kept = 64 * 1024;

/// How long a server may take to be there, and to take what is sent.
const patience: Io.Timeout = .{ .duration = .{ .raw = .fromSeconds(2), .clock = .awake } };
/// How long it is left alone when it was not there.
const pause_ms = 100;

/// Of whoever has the turn.
pub const Messages = struct {
    senders: std.ArrayList(*Sender) = .empty,
    /// Those of servers that are none of the cluster any more. Their tasks are about to end.
    leaving: std.ArrayList(*Sender) = .empty,
    /// Whether the cluster may have other servers than when `senders` was made.
    is_old: bool = true,

    /// The tasks have ended.
    pub fn deinit(self: *Messages, gpa: Allocator) void {
        for ([_]*std.ArrayList(*Sender){ &self.senders, &self.leaving }) |senders| {
            for (senders.items) |sender| sender.destroy();
            senders.deinit(gpa);
        }
    }

    /// Send what `outgoing` has to all other servers, and empty it. That is lost for those for
    /// which there is no memory or no task.
    pub fn send(self: *Messages, group: *Group, outgoing: *Outgoing) void {
        if (self.is_old) self.follow(group) catch |err| {
            std.log.warn("cannot send messages to all servers of the cluster: {t}", .{err});
        };
        for (self.senders.items) |sender| sender.add(outgoing);
        outgoing.clear(group.gpa);
    }

    /// Have a task for each of the other servers, and none for those that are gone.
    fn follow(self: *Messages, group: *Group) !void {
        const table = &group.cluster.?.table;
        const own = group.cluster.?.own orelse return;
        self.freeEnded();
        var index = self.senders.items.len;
        while (index > 0) {
            index -= 1;
            const sender = self.senders.items[index];
            if (sender.isInCluster(table)) continue;
            try self.leaving.append(group.gpa, sender);
            sender.end();
            _ = self.senders.orderedRemove(index);
        }
        for (table.groups.items) |*other| {
            const known = if (other.nodes) |*nodes| nodes.all() else continue;
            const is_own = std.mem.eql(u8, &other.id, &own);
            for (known) |*node| {
                if (is_own and node.id == group.options.id) continue;
                const has_one = for (self.senders.items) |sender| {
                    if (sender.isFor(node)) break true;
                } else false;
                if (has_one) continue;
                try self.senders.ensureUnusedCapacity(group.gpa, 1);
                self.senders.appendAssumeCapacity(try .start(group, node));
            }
        }
        self.is_old = false;
    }

    fn freeEnded(self: *Messages) void {
        var index = self.leaving.items.len;
        while (index > 0) {
            index -= 1;
            if (!self.leaving.items[index].has_ended.load(.acquire)) continue;
            self.leaving.swapRemove(index).destroy();
        }
    }
};

/// What sends to one other server.
const Sender = struct {
    gpa: Allocator,
    io: Io,
    config: *Config,
    host: []const u8,
    port: u16,
    mutex: Io.Mutex = .init,
    // Of `mutex`:
    waiting: Outgoing = .{},
    /// The server is none of the cluster any more.
    is_over: bool = false,
    has_more: Io.Event = .unset,
    /// Whether the task has nothing to do with this any more.
    has_ended: std.atomic.Value(bool) = .init(false),

    fn start(group: *Group, node: *const Node) !*Sender {
        const gpa = group.gpa;
        const self = try gpa.create(Sender);
        errdefer gpa.destroy(self);
        self.* = .{
            .gpa = gpa,
            .io = group.io,
            .config = group.server.state.config,
            .host = try gpa.dupe(u8, node.host),
            .port = node.port,
        };
        errdefer gpa.free(self.host);
        try group.tasks.concurrent(group.io, run, .{self});
        return self;
    }

    fn destroy(self: *Sender) void {
        self.waiting.deinit(self.gpa);
        self.gpa.free(self.host);
        self.gpa.destroy(self);
    }

    fn isFor(self: *const Sender, node: *const Node) bool {
        return self.port == node.port and std.mem.eql(u8, self.host, node.host);
    }

    fn isInCluster(self: *const Sender, table: *const Table) bool {
        for (table.groups.items) |*group| {
            const known = if (group.nodes) |*nodes| nodes.all() else continue;
            for (known) |*node| if (self.isFor(node)) return true;
        }
        return false;
    }

    fn end(self: *Sender) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.is_over = true;
        self.has_more.set(self.io);
    }

    fn add(self: *Sender, outgoing: *const Outgoing) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const waiting = &self.waiting;
        if (waiting.bytes.items.len + outgoing.bytes.items.len > waiting_len_max) return;
        waiting.bytes.appendSlice(self.gpa, outgoing.bytes.items) catch return;
        waiting.count += outgoing.count;
        self.has_more.set(self.io);
    }

    fn run(self: *Sender) Io.Cancelable!void {
        defer self.has_ended.store(true, .release);
        return self.work();
    }

    fn work(self: *Sender) Io.Cancelable!void {
        const io = self.io;
        var sending: Outgoing = .{};
        defer sending.deinit(self.gpa);
        var peer: ?Peer = null;
        defer if (peer) |*known| known.close();
        while (true) {
            try self.has_more.wait(io);
            if (!self.take(&sending)) return;
            self.pass(&peer, &sending) catch |err| {
                if (err == error.Canceled) return error.Canceled;
                std.log.debug("messages for {s}:{d} are lost: {t}", .{ self.host, self.port, err });
                if (peer) |*known| known.close();
                peer = null;
                try io.sleep(.fromMilliseconds(pause_ms), .awake);
            };
            sending.clear(self.gpa);
        }
    }

    /// Get all that waits. False if this is over.
    fn take(self: *Sender, sending: *Outgoing) bool {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.has_more.reset();
        std.mem.swap(Outgoing, sending, &self.waiting);
        return !self.is_over;
    }

    fn pass(self: *Sender, peer: *?Peer, sending: *Outgoing) !void {
        var arena_state: std.heap.ArenaAllocator = .init(self.gpa);
        defer arena_state.deinit();
        const arena = arena_state.allocator();
        // It may have been stopped and started again since
        if (peer.*) |*known| if (known.hasEnded()) {
            known.close();
            peer.* = null;
        };
        if (peer.* == null) {
            peer.* = try .connect(self.io, self.host, self.port, patience);
            if (try peer.*.?.logIn(arena, self.config)) |_| return error.LoginRefused;
        }
        var head_buffer: [64]u8 = undefined;
        const head = try std.fmt.bufPrint(
            &head_buffer,
            "*{d}\r\n$7\r\nCLUSTER\r\n$7\r\nPUBLISH\r\n",
            .{2 + 2 * sending.count},
        );
        try sending.bytes.insertSlice(self.gpa, 0, head);
        const reply = try peer.*.?.askRaw(arena, sending.bytes.items);
        if (!std.mem.eql(u8, reply, "+OK")) return error.Refused;
    }
};
