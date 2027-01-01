//! Who listens to which channels, and the messages that wait to be sent to them.
//!
//! A client listens to channels by their names, and with patterns to all whose names match. It
//! gets a message once for each of them. Shard channels are apart from all that: whoever listens to
//! one gets only what is published for shards.
//!
//! Allocation: names and messages are copied, and belong to `PubSub`.

const std = @import("std");
const assert = std.debug.assert;
const glob = @import("../utils/glob.zig");
const ListWriter = @import("../utils/list_writer.zig").ListWriter;
const Reply = @import("../protocol/reply.zig").Reply;

const Allocator = std.mem.Allocator;

/// What a client can listen to.
pub const Kind = enum { channel, pattern, shard };

/// More than that is given back once it is sent.
const waiting_capacity_kept = 16 * 1024;

const Clients = std.AutoArrayHashMapUnmanaged(u64, void);

const Subscriber = struct {
    /// What it listens to. The names belong to `PubSub.listeners`.
    names: std.EnumArray(Kind, std.StringArrayHashMapUnmanaged(void)) = .initFill(.empty),
    is_resp3: bool = false,
    /// Messages in the words of the protocol.
    waiting: std.ArrayList(u8) = .empty,

    fn deinit(self: *Subscriber, gpa: Allocator) void {
        for (&self.names.values) |*names| names.deinit(gpa);
        self.waiting.deinit(gpa);
        self.* = undefined;
    }

    fn hasNames(self: *const Subscriber) bool {
        for (&self.names.values) |*names| {
            if (names.count() > 0) return true;
        }
        return false;
    }
};

/// Messages for other servers, each of them as two words of a command.
pub const Outgoing = struct {
    bytes: std.ArrayList(u8) = .empty,
    count: usize = 0,

    pub fn deinit(self: *Outgoing, gpa: Allocator) void {
        self.bytes.deinit(gpa);
        self.* = undefined;
    }

    fn add(self: *Outgoing, gpa: Allocator, channel: []const u8, message: []const u8) !void {
        const len_before = self.bytes.items.len;
        errdefer self.bytes.shrinkRetainingCapacity(len_before);
        const writer: ListWriter = .init(&self.bytes, gpa);
        for ([_][]const u8{ channel, message }) |word| try writer.writeText(word);
        self.count += 1;
    }

    pub fn clear(self: *Outgoing, gpa: Allocator) void {
        self.count = 0;
        self.bytes.clearRetainingCapacity();
        if (self.bytes.capacity > waiting_capacity_kept) self.bytes.clearAndFree(gpa);
    }
};

pub const PubSub = struct {
    gpa: Allocator,
    /// Who listens to each name. A name goes with the last of them.
    listeners: std.EnumArray(Kind, std.StringArrayHashMapUnmanaged(Clients)) = .initFill(.empty),
    /// Everyone who listens to something.
    subscribers: std.AutoHashMapUnmanaged(u64, Subscriber) = .empty,
    /// Whoever has messages waiting.
    receivers: std.ArrayList(u64) = .empty,
    /// What the other servers of a cluster have to hear.
    outgoing: Outgoing = .{},

    pub fn init(gpa: Allocator) PubSub {
        return .{ .gpa = gpa };
    }

    pub fn deinit(self: *PubSub) void {
        var it = self.subscribers.valueIterator();
        while (it.next()) |subscriber| subscriber.deinit(self.gpa);
        self.subscribers.deinit(self.gpa);
        for (&self.listeners.values) |*listeners| {
            for (listeners.keys(), listeners.values()) |name, *clients| {
                clients.deinit(self.gpa);
                self.gpa.free(name);
            }
            listeners.deinit(self.gpa);
        }
        self.receivers.deinit(self.gpa);
        self.outgoing.deinit(self.gpa);
        self.* = undefined;
    }

    /// `is_resp3` says which protocol the client speaks from now on.
    pub fn subscribe(
        self: *PubSub,
        client: u64,
        kind: Kind,
        name: []const u8,
        is_resp3: bool,
    ) Allocator.Error!void {
        const subscriber = try self.subscribers.getOrPut(self.gpa, client);
        if (!subscriber.found_existing) subscriber.value_ptr.* = .{};
        subscriber.value_ptr.is_resp3 = is_resp3;
        errdefer self.forgetIfDone(client);

        const names = subscriber.value_ptr.names.getPtr(kind);
        if (names.contains(name)) return;
        try names.ensureUnusedCapacity(self.gpa, 1);
        const listeners = self.listeners.getPtr(kind);
        if (listeners.getIndex(name)) |index| {
            try listeners.values()[index].put(self.gpa, client, {});
            names.putAssumeCapacityNoClobber(listeners.keys()[index], {});
            return;
        }
        try listeners.ensureUnusedCapacity(self.gpa, 1);
        const name_owned = try self.gpa.dupe(u8, name);
        errdefer self.gpa.free(name_owned);
        var clients: Clients = .empty;
        try clients.put(self.gpa, client, {});
        listeners.putAssumeCapacityNoClobber(name_owned, clients);
        names.putAssumeCapacityNoClobber(name_owned, {});
    }

    /// The client speaks another protocol from now on.
    pub fn setProtocol(self: *PubSub, client: u64, is_resp3: bool) void {
        const subscriber = self.subscribers.getPtr(client) orelse return;
        subscriber.is_resp3 = is_resp3;
    }

    /// Nothing happens if the client does not listen to that.
    pub fn unsubscribe(self: *PubSub, client: u64, kind: Kind, name: []const u8) void {
        const subscriber = self.subscribers.getPtr(client) orelse return;
        if (!subscriber.names.getPtr(kind).swapRemove(name)) return;
        const listeners = self.listeners.getPtr(kind);
        const index = listeners.getIndex(name).?;
        const clients = &listeners.values()[index];
        assert(clients.swapRemove(client));
        if (clients.count() == 0) {
            clients.deinit(self.gpa);
            const name_owned = listeners.keys()[index];
            listeners.swapRemoveAt(index);
            // It may be `name` itself
            self.gpa.free(name_owned);
        }
        self.forgetIfDone(client);
    }

    /// A client that listens to nothing is no subscriber, but gets what waits for it.
    fn forgetIfDone(self: *PubSub, client: u64) void {
        const subscriber = self.subscribers.getPtr(client).?;
        if (subscriber.hasNames() or subscriber.waiting.items.len > 0) return;
        subscriber.deinit(self.gpa);
        assert(self.subscribers.remove(client));
    }

    /// End all that a client listens to. What waits for it goes too.
    pub fn remove(self: *PubSub, client: u64) void {
        self.drain(client);
        for (std.enums.values(Kind)) |kind| {
            while (self.namesOf(client, kind).len > 0) {
                const names = self.namesOf(client, kind);
                self.unsubscribe(client, kind, names[names.len - 1]);
            }
        }
        assert(!self.subscribers.contains(client));
    }

    /// What a client listens to. A name is good until nobody listens to it.
    pub fn namesOf(self: *const PubSub, client: u64, kind: Kind) []const []const u8 {
        const subscriber = self.subscribers.getPtr(client) orelse return &.{};
        return subscriber.names.getPtr(kind).keys();
    }

    pub fn isSubscriber(self: *const PubSub, client: u64) bool {
        const subscriber = self.subscribers.getPtr(client) orelse return false;
        return subscriber.hasNames();
    }

    /// Every name that somebody listens to.
    pub fn allNames(self: *const PubSub, kind: Kind) []const []const u8 {
        return self.listeners.getPtrConst(kind).keys();
    }

    /// How many clients listen to a name.
    pub fn listenersOf(self: *const PubSub, kind: Kind, name: []const u8) usize {
        const clients = self.listeners.getPtrConst(kind).getPtr(name) orelse return 0;
        return clients.count();
    }

    /// Send a message to whoever listens to `channel` or to a pattern that it matches. Returns how
    /// often it goes out, which may be more than once to the same client.
    pub fn publish(self: *PubSub, channel: []const u8, message: []const u8) Allocator.Error!usize {
        var sent_count: usize = 0;
        if (self.listeners.getPtr(.channel).getPtr(channel)) |clients| {
            for (clients.keys()) |client| {
                try self.send(client, &.{ "message", channel, message });
            }
            sent_count += clients.count();
        }
        const patterns = self.listeners.getPtr(.pattern);
        for (patterns.keys(), patterns.values()) |pattern, *clients| {
            if (!glob.matchGlob(pattern, channel)) continue;
            for (clients.keys()) |client| {
                try self.send(client, &.{ "pmessage", pattern, channel, message });
            }
            sent_count += clients.count();
        }
        return sent_count;
    }

    /// Send a message to whoever listens on any other server of the cluster.
    pub fn publishAbroad(self: *PubSub, channel: []const u8, message: []const u8) !void {
        return self.outgoing.add(self.gpa, channel, message);
    }

    /// Send a message to whoever listens to a shard channel. Returns how many that are.
    pub fn publishToShard(
        self: *PubSub,
        channel: []const u8,
        message: []const u8,
    ) Allocator.Error!usize {
        const clients = self.listeners.getPtr(.shard).getPtr(channel) orelse return 0;
        for (clients.keys()) |client| {
            try self.send(client, &.{ "smessage", channel, message });
        }
        return clients.count();
    }

    /// Nobody can listen to a shard channel here any more, and whoever does learns that.
    pub fn endShardChannel(self: *PubSub, name: []const u8) Allocator.Error!void {
        const channel = try self.gpa.dupe(u8, name);
        defer self.gpa.free(channel);
        while (self.listeners.getPtr(.shard).getPtr(channel)) |clients| {
            const client = clients.keys()[0];
            const count = self.namesOf(client, .shard).len - 1;
            defer self.unsubscribe(client, .shard, channel);
            try self.sendCounted(client, &.{ "sunsubscribe", channel }, count);
        }
    }

    fn send(self: *PubSub, client: u64, words: []const []const u8) Allocator.Error!void {
        return self.sendCounted(client, words, null);
    }

    fn sendCounted(
        self: *PubSub,
        client: u64,
        words: []const []const u8,
        count: ?usize,
    ) Allocator.Error!void {
        const subscriber = self.subscribers.getPtr(client).?;
        const waiting = &subscriber.waiting;
        const len_before = waiting.items.len;
        if (len_before == 0) try self.receivers.ensureUnusedCapacity(self.gpa, 1);
        errdefer waiting.shrinkRetainingCapacity(len_before);
        {
            var reply: Reply = .{
                .gpa = self.gpa,
                .is_resp3 = subscriber.is_resp3,
                .bytes = waiting.*,
            };
            defer waiting.* = reply.bytes;
            try reply.push(words.len + @intFromBool(count != null));
            try reply.texts(words);
            if (count) |number| try reply.integer(number);
        }
        if (len_before == 0) self.receivers.appendAssumeCapacity(client);
    }

    /// Someone who has messages waiting. After `messages`, `drain` has to follow.
    pub fn takeReceiver(self: *PubSub) ?u64 {
        return self.receivers.pop();
    }

    /// What waits for a client. It is good until something changes.
    pub fn messages(self: *const PubSub, client: u64) []const u8 {
        const subscriber = self.subscribers.getPtr(client) orelse return "";
        return subscriber.waiting.items;
    }

    /// What waits for a client is sent, or is for nobody any more.
    pub fn drain(self: *PubSub, client: u64) void {
        const subscriber = self.subscribers.getPtr(client) orelse return;
        subscriber.waiting.clearRetainingCapacity();
        if (subscriber.waiting.capacity > waiting_capacity_kept) {
            subscriber.waiting.clearAndFree(self.gpa);
        }
        self.forgetIfDone(client);
    }
};
