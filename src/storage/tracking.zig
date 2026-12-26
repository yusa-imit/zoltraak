//! Which keys clients keep a copy of, and whom to tell when a key changes (CLIENT TRACKING).
//!
//! The server remembers what a client reads, or the client names prefixes and hears of every key
//! that starts with one. What there is to tell collects until the command is over.
//!
//! Only who has the turn calls this. Allocation: with the allocator of `init`. Whoever changes a
//! key cannot fail, so if there is no memory, the clients are told to forget everything.

const std = @import("std");

const Allocator = std.mem.Allocator;
const testing = std.testing;

pub const channel_name = "__redis__:invalidate";

/// Which keys that a client reads are remembered.
pub const Choice = enum {
    all,
    /// Only those of a command after CLIENT CACHING yes.
    opt_in,
    /// All but those of a command after CLIENT CACHING no.
    opt_out,
};

pub const Options = struct {
    /// The client that is told instead, or 0.
    redirect: u64 = 0,
    choice: Choice = .all,
    /// The client hears of all keys with its prefixes.
    is_broadcast: bool = false,
    /// The client does not hear of what it has changed itself.
    is_noloop: bool = false,
};

pub const Client = struct {
    options: Options,
    /// CLIENT CACHING has said something about the next command.
    is_caching_given: bool = false,
    /// The client that is told instead is gone.
    has_broken_redirect: bool = false,
};

const Ids = std.AutoArrayHashMapUnmanaged(u64, void);

/// Clients that hear of every key with a prefix.
const Audience = struct {
    ids: Ids = .empty,
    /// What has changed since they were told, and who changed it. That is `nobody` if more than
    /// one did.
    changed: std.StringArrayHashMapUnmanaged(u64) = .empty,

    fn deinit(self: *Audience, gpa: Allocator) void {
        self.ids.deinit(gpa);
        self.forgetChanges(gpa);
        self.changed.deinit(gpa);
    }

    fn forgetChanges(self: *Audience, gpa: Allocator) void {
        for (self.changed.keys()) |key| gpa.free(key);
        self.changed.clearRetainingCapacity();
    }
};

/// A client has to forget a key, or all of them if that is null.
const Event = struct { client: u64, key: ?[]const u8 };

/// What a client has to forget: keys, or everything if that is null.
pub const Message = struct { client: u64, keys: ?[]const []const u8 };

/// Nobody has this ID, so it stands for a change that no client made.
pub const nobody = 0;

pub const Tracking = struct {
    gpa: Allocator,
    clients: std.AutoHashMapUnmanaged(u64, Client) = .empty,
    /// Who has read a key since it changed. A client that is gone may still be here.
    readers: std.StringHashMapUnmanaged(Ids) = .empty,
    /// Number of clients in `readers`, each as often as it has read a key.
    reads_count: usize = 0,
    /// Sorted.
    audiences: std.StringArrayHashMapUnmanaged(Audience) = .empty,
    events: std.ArrayList(Event) = .empty,
    /// There was no memory to note what has changed.
    has_lost_changes: bool = false,

    pub fn init(gpa: Allocator) Tracking {
        return .{ .gpa = gpa };
    }

    pub fn deinit(self: *Tracking) void {
        const gpa = self.gpa;
        self.clients.deinit(gpa);
        self.forgetReads();
        self.readers.deinit(gpa);
        for (self.audiences.keys(), self.audiences.values()) |prefix, *audience| {
            gpa.free(prefix);
            audience.deinit(gpa);
        }
        self.audiences.deinit(gpa);
        self.forgetEvents();
        self.events.deinit(gpa);
    }

    fn forgetReads(self: *Tracking) void {
        var readers = self.readers.iterator();
        while (readers.next()) |entry| {
            self.gpa.free(entry.key_ptr.*);
            entry.value_ptr.deinit(self.gpa);
        }
        self.readers.clearRetainingCapacity();
        self.reads_count = 0;
    }

    fn forgetEvents(self: *Tracking) void {
        for (self.events.items) |event| if (event.key) |key| self.gpa.free(key);
        self.events.clearRetainingCapacity();
    }

    pub fn find(self: *const Tracking, client: u64) ?*Client {
        return self.clients.getPtr(client);
    }

    /// Start to track for a client, or change how. The prefixes come to those that it has, and may
    /// not overlap with them.
    pub fn enable(
        self: *Tracking,
        client: u64,
        options: Options,
        prefixes: []const []const u8,
    ) !void {
        try self.clients.put(self.gpa, client, .{ .options = options });
        if (!options.is_broadcast) return;
        if (prefixes.len == 0) return self.join(client, "");
        for (prefixes) |prefix| try self.join(client, prefix);
    }

    fn join(self: *Tracking, client: u64, prefix: []const u8) !void {
        const gpa = self.gpa;
        const entry = try self.audiences.getOrPut(gpa, prefix);
        if (!entry.found_existing) {
            errdefer _ = self.audiences.pop();
            entry.value_ptr.* = .{};
            entry.key_ptr.* = try gpa.dupe(u8, prefix);
        }
        try entry.value_ptr.ids.put(gpa, client, {});
        const Order = struct {
            prefixes: []const []const u8,
            pub fn lessThan(order: @This(), a: usize, b: usize) bool {
                return std.mem.lessThan(u8, order.prefixes[a], order.prefixes[b]);
            }
        };
        self.audiences.sort(Order{ .prefixes = self.audiences.keys() });
    }

    /// Stop to track for a client, also when it goes away.
    pub fn disable(self: *Tracking, client: u64) void {
        const removed = self.clients.fetchRemove(client) orelse return;
        if (self.clients.count() == 0) self.forgetReads();
        if (!removed.value.options.is_broadcast) return;
        var index = self.audiences.count();
        while (index > 0) {
            index -= 1;
            const audience = &self.audiences.values()[index];
            _ = audience.ids.orderedRemove(client);
            if (audience.ids.count() > 0) continue;
            const prefix = self.audiences.keys()[index];
            audience.deinit(self.gpa);
            self.audiences.orderedRemoveAt(index);
            self.gpa.free(prefix);
        }
    }

    /// The prefixes of a client.
    pub fn prefixesOf(self: *const Tracking, arena: Allocator, client: u64) ![]const []const u8 {
        var prefixes: std.ArrayList([]const u8) = .empty;
        for (self.audiences.keys(), self.audiences.values()) |prefix, *audience| {
            if (audience.ids.contains(client)) try prefixes.append(arena, prefix);
        }
        return prefixes.items;
    }

    /// Whether what a command reads has to be remembered.
    pub fn remembers(self: *const Tracking, client: u64) bool {
        if (self.clients.count() == 0) return false;
        const known = self.find(client) orelse return false;
        if (known.options.is_broadcast) return false;
        return switch (known.options.choice) {
            .all => true,
            .opt_in => known.is_caching_given,
            .opt_out => !known.is_caching_given,
        };
    }

    /// A client has read a key. If there are more than `keys_max` keys, another one is given up,
    /// and those who have read it have to forget it. 0 is no limit.
    pub fn noteRead(self: *Tracking, client: u64, key: []const u8, keys_max: usize) !void {
        const gpa = self.gpa;
        const entry = try self.readers.getOrPut(gpa, key);
        if (!entry.found_existing) {
            errdefer self.readers.removeByPtr(entry.key_ptr);
            entry.value_ptr.* = .empty;
            entry.key_ptr.* = try gpa.dupe(u8, key);
        }
        if (!(try entry.value_ptr.getOrPut(gpa, client)).found_existing) self.reads_count += 1;
        if (keys_max == 0) return;
        while (self.readers.count() > keys_max) {
            var readers = self.readers.keyIterator();
            var given_up = readers.next().?.*;
            if (given_up.ptr == entry.key_ptr.ptr) given_up = (readers.next() orelse return).*;
            self.tellReaders(given_up, nobody);
        }
    }

    /// A key has another value, or is gone. `source` is the client that did it.
    pub fn keyChanged(self: *Tracking, key: []const u8, source: u64) void {
        if (self.clients.count() == 0) return;
        for (self.audiences.keys(), self.audiences.values()) |prefix, *audience| {
            if (!std.mem.startsWith(u8, key, prefix)) continue;
            if (audience.changed.getPtr(key)) |known| {
                if (known.* != source) known.* = nobody;
            } else self.noteChange(audience, key, source) catch {
                self.has_lost_changes = true;
            };
        }
        self.tellReaders(key, source);
    }

    fn noteChange(self: *Tracking, audience: *Audience, key: []const u8, source: u64) !void {
        const kept = try self.gpa.dupe(u8, key);
        errdefer self.gpa.free(kept);
        try audience.changed.put(self.gpa, kept, source);
    }

    /// Tell whoever has read a key. They hear no more of it until they read it again.
    fn tellReaders(self: *Tracking, key: []const u8, source: u64) void {
        var removed = self.readers.fetchRemove(key) orelse return;
        defer self.gpa.free(removed.key);
        defer removed.value.deinit(self.gpa);
        self.reads_count -= removed.value.count();
        for (removed.value.keys()) |id| {
            const client = self.find(id) orelse continue;
            if (client.options.is_broadcast) continue;
            if (client.options.is_noloop and id == source) continue;
            self.addEvent(id, removed.key) catch {
                self.has_lost_changes = true;
            };
        }
    }

    fn addEvent(self: *Tracking, client: u64, key: ?[]const u8) !void {
        const kept = if (key) |text| try self.gpa.dupe(u8, text) else null;
        errdefer if (kept) |text| self.gpa.free(text);
        try self.events.append(self.gpa, .{ .client = client, .key = kept });
    }

    /// All keys may be gone.
    pub fn everythingChanged(self: *Tracking) void {
        if (self.clients.count() == 0) return;
        var ids = self.clients.keyIterator();
        while (ids.next()) |id| self.addEvent(id.*, null) catch {
            self.has_lost_changes = true;
        };
        self.forgetReads();
    }

    /// A command of a client is over, so what CLIENT CACHING has said does not count any more.
    pub fn endCommand(self: *Tracking, client: u64) void {
        if (self.clients.count() == 0) return;
        if (self.find(client)) |known| known.is_caching_given = false;
    }

    /// Whether anybody has to be told something.
    pub fn hasNews(self: *const Tracking) bool {
        if (self.events.items.len > 0 or self.has_lost_changes) return true;
        for (self.audiences.values()) |*audience| if (audience.changed.count() > 0) return true;
        return false;
    }

    /// What to tell whom, in this order. `forgetNews` follows.
    pub fn news(self: *Tracking, arena: Allocator) ![]const Message {
        var messages: std.ArrayList(Message) = .empty;
        if (self.has_lost_changes) {
            var ids = self.clients.keyIterator();
            while (ids.next()) |id| try messages.append(arena, .{ .client = id.*, .keys = null });
            return messages.items;
        }
        for (self.events.items) |event| {
            const keys = if (event.key) |key| try arena.dupe([]const u8, &.{key}) else null;
            try messages.append(arena, .{ .client = event.client, .keys = keys });
        }
        for (self.audiences.values()) |*audience| {
            if (audience.changed.count() == 0) continue;
            const Order = struct {
                keys: []const []const u8,
                pub fn lessThan(order: @This(), a: usize, b: usize) bool {
                    return std.mem.lessThan(u8, order.keys[a], order.keys[b]);
                }
            };
            audience.changed.sort(Order{ .keys = audience.changed.keys() });
            for (audience.ids.keys()) |id| {
                const keys = try self.keysFor(arena, audience, id);
                if (keys.len > 0) try messages.append(arena, .{ .client = id, .keys = keys });
            }
        }
        return messages.items;
    }

    fn keysFor(
        self: *const Tracking,
        arena: Allocator,
        audience: *const Audience,
        client: u64,
    ) ![]const []const u8 {
        const all = audience.changed.keys();
        if (!self.find(client).?.options.is_noloop) return all;
        var others: std.ArrayList([]const u8) = .empty;
        for (all, audience.changed.values()) |key, source| {
            if (source != client) try others.append(arena, key);
        }
        return others.items;
    }

    pub fn forgetNews(self: *Tracking) void {
        self.forgetEvents();
        self.has_lost_changes = false;
        for (self.audiences.values()) |*audience| audience.forgetChanges(self.gpa);
    }
};

/// Two of these prefixes for the same client, one of which starts with the other.
pub fn findOverlap(
    known: []const []const u8,
    wanted: []const []const u8,
) ?struct { prefix: []const u8, other: []const u8, is_known: bool } {
    for (wanted, 0..) |prefix, index| {
        for (known) |other| if (overlaps(prefix, other)) {
            return .{ .prefix = prefix, .other = other, .is_known = true };
        };
        for (wanted[index + 1 ..]) |other| if (overlaps(prefix, other)) {
            return .{ .prefix = prefix, .other = other, .is_known = false };
        };
    }
    return null;
}

fn overlaps(a: []const u8, b: []const u8) bool {
    return std.mem.startsWith(u8, a, b) or std.mem.startsWith(u8, b, a);
}

fn expectNews(tracking: *Tracking, expected: []const u8) !void {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var text: std.Io.Writer.Allocating = .init(arena);
    for (try tracking.news(arena)) |message| {
        try text.writer.print("{d}", .{message.client});
        if (message.keys) |keys| {
            for (keys) |key| try text.writer.print(" {s}", .{key});
        } else {
            try text.writer.writeAll(" all");
        }
        try text.writer.writeAll("; ");
    }
    tracking.forgetNews();
    try testing.expectEqualStrings(expected, text.written());
    try testing.expect(!tracking.hasNews());
}

test "who has read a key hears of it once" {
    var tracking: Tracking = .init(testing.allocator);
    defer tracking.deinit();
    try tracking.enable(1, .{}, &.{});
    try tracking.enable(2, .{ .is_noloop = true }, &.{});
    for ([_]u64{ 1, 2 }) |id| try tracking.noteRead(id, "a", 0);
    tracking.keyChanged("b", 9);
    try expectNews(&tracking, "");
    tracking.keyChanged("a", 2);
    try expectNews(&tracking, "1 a; ");
    tracking.keyChanged("a", 9);
    try expectNews(&tracking, "");
    try testing.expectEqual(0, tracking.reads_count);

    try tracking.noteRead(2, "a", 0);
    tracking.disable(2);
    tracking.keyChanged("a", 9);
    tracking.everythingChanged();
    try expectNews(&tracking, "1 all; ");
}

test "a key too many is given up" {
    var tracking: Tracking = .init(testing.allocator);
    defer tracking.deinit();
    try tracking.enable(1, .{}, &.{});
    try tracking.noteRead(1, "a", 1);
    try tracking.noteRead(1, "b", 1);
    try expectNews(&tracking, "1 a; ");
    tracking.keyChanged("b", 9);
    try expectNews(&tracking, "1 b; ");
}

test "who names prefixes hears of all keys with them" {
    var tracking: Tracking = .init(testing.allocator);
    defer tracking.deinit();
    try tracking.enable(1, .{ .is_broadcast = true }, &.{ "b", "a" });
    try tracking.enable(2, .{ .is_broadcast = true, .is_noloop = true }, &.{});
    for ([_][]const u8{ "b1", "a2", "a1", "c", "a2" }) |key| tracking.keyChanged(key, 2);
    for ([_][]const u8{ "a0", "a1" }) |key| tracking.keyChanged(key, 9);
    try expectNews(&tracking, "2 a0 a1; 1 a0 a1 a2; 1 b1; ");
    tracking.disable(2);
    tracking.keyChanged("c", 9);
    try expectNews(&tracking, "");
    tracking.disable(1);
    try testing.expectEqual(0, tracking.audiences.count());

    const known: []const []const u8 = &.{"ab"};
    try testing.expect(findOverlap(known, &.{ "c", "a" }).?.is_known);
    try testing.expectEqualStrings("cd", findOverlap(known, &.{ "c", "cd" }).?.other);
    try testing.expectEqual(null, findOverlap(known, &.{ "c", "b" }));
}
