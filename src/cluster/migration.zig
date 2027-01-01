//! Moving slots to another group (`docs/adr/0001`), on the server that leads the group which has
//! them. `CLUSTER MIGRATESLOTS` starts it, and a task does it.
//!
//! The slots go in rounds, each with about as many keys as others can wait for. In a round
//!
//! 1. the task looks for the keys of the slots, and tells the other group that they come,
//! 2. it sends them, and again those that have changed meanwhile, until few are left,
//! 3. commands for these slots wait, and the task sends the rest,
//! 4. it puts into the log of this group that the other one has the slots. That is the moment when
//!    they move. As soon as the other group knows, the commands go on, and get `MOVED`.
//!
//! Whatever goes wrong before the last step, the slots are still here and nothing has happened to
//! them: the round begins again. What the other group has got by then it drops, either because a
//! new round begins, or as soon as it hears that another server leads here (`Cluster.judge`).
//!
//! `note` learns of each change from what goes into the log, as the servers of the group do.
//!
//! Allocation: the names of the keys of a round, and the values that are in one message.

const std = @import("std");
const command_keys = @import("../commands/command_keys.zig");
const clock = @import("../utils/clock.zig");
const Group = @import("../group.zig").Group;
const Import = @import("cluster.zig").Import;
const keySlot = @import("slot.zig").keySlot;
const links = @import("links.zig");
const Pair = @import("../storage/key_map.zig").Pair;
const Peer = @import("../network/peer.zig").Peer;
const Slots = @import("cluster.zig").Slots;
const synod = @import("synod");
const table_mod = @import("table.zig");

const Allocator = std.mem.Allocator;
const Id = table_mod.Id;
const Io = std.Io;
const Node = synod.group.Node;
const SlotSet = table_mod.SlotSet;
const slot_count = table_mod.slot_count;

/// A round has more keys only if they are all in one slot.
const round_keys_max = 100_000;

/// What one message has at most, but for one value that is longer. The log of the smallest group
/// takes that.
const message_len_max = 256 * 1024;
const message_keys_max = 1000;

/// When so few keys are left, others can wait until they are sent.
const last_keys_max = 1000;

/// After so many times it is the turn of the last ones, however many these are.
const passes_max = 20;

/// How often in a row a round can fail.
const tries_max = 20;
const pause: Io.Duration = .fromMilliseconds(250);

/// How long the other group has for an answer.
const wait: Io.Timeout = .{ .duration = .{ .raw = .fromSeconds(5), .clock = .awake } };

/// How long others look for keys at once, in microseconds.
const slice_us = 500;

const Keys = std.StringArrayHashMapUnmanaged(void);

pub const State = enum { running, success, failed, cancelled };

pub const Migration = struct {
    group: *Group,
    name: Id,
    target: Id,
    /// The server that the user has named.
    target_node: Id,
    /// This server does it as long as it leads without a break.
    term: u64,
    slots: SlotSet,
    /// Those of them that have not moved yet.
    left: SlotSet,
    started_s: i64,
    changed_s: i64,
    state: State = .running,
    is_cancelled: bool = false,
    /// Whether the slots of this round may have moved, so that nobody must say that they do not.
    may_have_given: bool = false,
    /// Whether the task still runs, which can have something to do after the end.
    is_busy: bool = true,
    message: [message_max]u8 = undefined,
    message_len: usize = 0,

    /// The slots that move now.
    round: SlotSet = .empty,
    /// How many rounds have begun.
    count: u64 = 0,
    /// The keys in these slots that the other group does not have as they are now.
    changed: Keys = .empty,
    /// For where the keys of a command are.
    places: std.heap.ArenaAllocator,
    /// Something has happened that nobody can say the keys of.
    has_lost_track: bool = false,
    /// Whether commands for these slots wait.
    holds: bool = false,

    const message_max = 256;

    /// Whoever calls this has the turn.
    pub fn create(group: *Group, target: *const Id, node: *const Id, slots: *const SlotSet) !void {
        const self = try group.gpa.create(Migration);
        errdefer group.gpa.destroy(self);
        const now_s = clock.unix_s(group.io);
        self.* = .{
            .group = group,
            .name = @import("cluster.zig").Cluster.randomId(group.io),
            .target = target.*,
            .target_node = node.*,
            .term = group.termNow(),
            .slots = slots.*,
            .left = slots.*,
            .places = .init(group.gpa),
            .started_s = now_s,
            .changed_s = now_s,
        };
        if (group.migration) |old| self.count = old.count;
        try group.tasks.concurrent(group.io, run, .{self});
        if (group.migration) |old| old.destroy();
        group.migration = self;
    }

    /// The task has ended, or never will begin again.
    pub fn destroy(self: *Migration) void {
        const gpa = self.group.gpa;
        self.forgetKeys();
        self.changed.deinit(gpa);
        self.places.deinit();
        gpa.destroy(self);
    }

    fn forgetKeys(self: *Migration) void {
        for (self.changed.keys()) |key| self.group.gpa.free(key);
        self.changed.clearRetainingCapacity();
    }

    pub fn messageText(self: *const Migration) []const u8 {
        return self.message[0..self.message_len];
    }

    // ---- what others ask, with the turn --------------------------------------------------------

    /// Whether a command for these slots has to wait.
    pub fn holdsBack(self: *const Migration, slots: Slots) bool {
        if (!self.holds) return false;
        return switch (slots) {
            .one => |slot| self.round.isSet(slot),
            .none, .many => false,
        };
    }

    /// A command has changed something in database 0, or in another one.
    pub fn note(self: *Migration, database: u16, words: []const []const u8) void {
        if (database != 0 or self.round.count() == 0) return;
        self.noteKeys(words) catch {
            self.has_lost_track = true;
        };
    }

    fn noteKeys(self: *Migration, words: []const []const u8) !void {
        defer _ = self.places.reset(.{ .retain_with_limit = 4096 });
        const keys = try command_keys.find(self.places.allocator(), words);
        if (keys.len == 0 and !isWithoutKeys(words[0])) return error.UnknownKeys;
        for (keys) |key| try self.add(words[key.index]);
    }

    fn add(self: *Migration, key: []const u8) error{OutOfMemory}!void {
        if (!self.round.isSet(keySlot(key))) return;
        const gpa = self.group.gpa;
        const entry = try self.changed.getOrPut(gpa, key);
        if (entry.found_existing) return;
        entry.key_ptr.* = gpa.dupe(u8, key) catch |err| {
            _ = self.changed.pop();
            return err;
        };
    }

    // ---- the task ------------------------------------------------------------------------------

    fn run(self: *Migration) Io.Cancelable!void {
        const io = self.group.io;
        const outcome: State = self.moveAll() catch |err| switch (err) {
            error.Canceled => return error.Canceled,
            error.IsCancelled => .cancelled,
            else => .failed,
        };
        {
            try self.group.server.turn.take();
            defer self.group.server.turn.pass();
            self.release();
            self.round = .empty;
            self.forgetKeys();
            self.state = outcome;
            self.changed_s = clock.unix_s(io);
        }
        if (outcome != .success and !self.may_have_given) try self.discard();
        try self.group.server.turn.take();
        defer self.group.server.turn.pass();
        self.is_busy = false;
    }

    fn moveAll(self: *Migration) !State {
        var tries: u32 = 0;
        while (true) {
            self.moveRound() catch |err| switch (err) {
                error.Canceled, error.IsCancelled, error.NotLeading => return err,
                else => {
                    tries += 1;
                    if (err != error.Refused) self.say("{t}", .{err});
                    if (tries == tries_max) return err;
                    try self.group.io.sleep(pause, .awake);
                    continue;
                },
            };
            tries = 0;
            self.say("", .{});
            if (self.left.count() == 0) return .success;
        }
    }

    /// For whoever asks how it goes.
    fn say(self: *Migration, comptime format: []const u8, args: anytype) void {
        self.group.server.turn.takeUncancelable();
        defer self.group.server.turn.pass();
        const text = std.fmt.bufPrint(&self.message, format, args) catch &self.message;
        self.message_len = text.len;
        for (text) |*byte| if (byte.* < ' ') {
            byte.* = ' ';
        };
    }

    /// Take the turn if there still is something to do.
    fn takeTurn(self: *Migration) !void {
        try self.takeTurnToEnd();
        if (!self.is_cancelled) return;
        self.passTurn();
        return error.IsCancelled;
    }

    /// The same when it is too late to cancel the round.
    fn takeTurnToEnd(self: *Migration) !void {
        const group = self.group;
        try group.server.turn.take();
        errdefer group.server.turn.pass();
        if (!group.host.leads() or group.termNow() != self.term) return error.NotLeading;
        group.server.turn.startCommand(null);
    }

    /// The same, when all that this group knows of the cluster is there for good. The other group
    /// must not hear of anything that may turn out never to have been.
    fn takeTurnSettled(self: *Migration, end: enum { may_cancel, to_end }) !void {
        while (true) {
            try self.group.settleCluster();
            try if (end == .to_end) self.takeTurnToEnd() else self.takeTurn();
            if (self.group.isClusterSettled()) return;
            self.passTurn();
        }
    }

    fn passTurn(self: *Migration) void {
        self.group.server.turn.pass();
    }

    fn moveRound(self: *Migration) !void {
        const group = self.group;
        var arena_state: std.heap.ArenaAllocator = .init(group.gpa);
        defer arena_state.deinit();
        const arena = arena_state.allocator();
        try self.findKeys();
        defer self.endRound();
        const link = try self.connect(arena);
        defer link.peer.close();
        var sender: Sender = .{ .migration = self, .link = &link };
        for (1..passes_max + 1) |pass| {
            var keys, const is_last = try self.takeChanged(pass == passes_max);
            defer {
                for (keys.keys()) |key| group.gpa.free(key);
                keys.deinit(group.gpa);
            }
            try sender.send(keys.keys());
            if (is_last) break;
        }
        try self.give();
        // Whatever becomes of this, the slots have moved, and `links.zig` tells everyone too
        self.tell(&link, arena) catch |err| {
            if (err == error.Canceled) return error.Canceled;
            try self.awaitTold(arena);
        };
    }

    fn endRound(self: *Migration) void {
        self.group.server.turn.takeUncancelable();
        defer self.group.server.turn.pass();
        self.release();
        self.round = .empty;
        self.forgetKeys();
    }

    fn release(self: *Migration) void {
        self.holds = false;
        self.group.slots_released.set(self.group.io);
    }

    // ---- 1. the keys, and the other group ------------------------------------------------------

    /// Begin a round with as many of the slots that are left as may have few enough keys, and give
    /// up some of them if these have more.
    fn findKeys(self: *Migration) !void {
        const group = self.group;
        var cursor: u64 = 0;
        var is_first = true;
        while (is_first or cursor != 0) : (is_first = false) {
            try self.takeTurn();
            defer self.passTurn();
            if (is_first) {
                self.forgetKeys();
                self.has_lost_track = false;
                self.may_have_given = false;
                self.round = self.left;
                self.keepSlots(self.guessSlots());
                self.count += 1;
            }
            const places = &group.server.databases[0].data.map.places;
            const start_us = clock.awake_us(group.io);
            while (true) {
                cursor = try places.scan(cursor, Finder{ .migration = self });
                if (self.changed.count() > round_keys_max) self.halve();
                if (cursor == 0 or clock.awake_us(group.io) - start_us >= slice_us) break;
            }
        }
    }

    const Finder = struct {
        migration: *Migration,

        pub fn visit(self: Finder, pair: *const Pair, _: *const i64) !void {
            try self.migration.add(pair.key());
        }
    };

    /// How many slots have about three quarters of the keys of a round, if none has more than the
    /// next one. To begin with too many costs time: their keys are noted, and forgotten again.
    fn guessSlots(self: *Migration) usize {
        const keys_count = self.group.server.databases[0].data.count();
        const own_count = self.group.cluster.?.ownSlots().count();
        return @max(1, round_keys_max / 4 * 3 * own_count / @max(1, keys_count));
    }

    /// Leave all but the first `count` slots for later.
    fn keepSlots(self: *Migration, count: usize) void {
        var slots = self.round.iterator(.{});
        var place: usize = 0;
        while (slots.next()) |slot| : (place += 1) {
            if (place >= count) self.round.unset(slot);
        }
    }

    /// Leave half of the slots for later.
    fn halve(self: *Migration) void {
        const count = self.round.count();
        if (count == 1) return;
        self.keepSlots(count / 2);
        var index = self.changed.count();
        while (index > 0) {
            index -= 1;
            const key = self.changed.keys()[index];
            if (self.round.isSet(keySlot(key))) continue;
            self.changed.swapRemoveAt(index);
            self.group.gpa.free(key);
        }
    }

    const Link = struct {
        peer: Peer,
        /// How each message begins: whose import this is, and which one.
        source: []const u8,
        term: []const u8,
        count: []const u8,
    };

    /// Find the server that leads the other group, and tell it what comes.
    fn connect(self: *Migration, arena: Allocator) !Link {
        const group = self.group;
        const nodes, const link_start, const slots, const facts = start: {
            try self.takeTurnSettled(.may_cancel);
            defer self.passTurn();
            const cluster = &group.cluster.?;
            const place = cluster.table.find(&self.target) orelse return error.UnknownGroup;
            const nodes = try links.nodesOf(arena, &cluster.table.groups.items[place]);
            const link: Link = .{
                .peer = undefined,
                .source = try arena.dupe(u8, &cluster.own.?),
                .term = try std.fmt.allocPrint(arena, "{d}", .{self.term}),
                .count = try std.fmt.allocPrint(arena, "{d}", .{self.count}),
            };
            const ranges: table_mod.SlotRanges = .{ .set = &self.round };
            const slots = try std.fmt.allocPrint(arena, "{f}", .{ranges});
            break :start .{ nodes, link, slots, try links.factsOf(arena, &cluster.table) };
        };
        const words = [_][]const u8{
            "CLUSTER",    "IMPORT", "BEGIN", link_start.source, link_start.term, link_start.count,
            &self.target, slots,    facts,
        };
        var last_error: anyerror = error.NoServerThere;
        for (nodes) |*node| {
            const peer = Peer.connect(group.io, node.host, node.port, wait) catch |err| {
                if (err == error.Canceled) return error.Canceled;
                last_error = err;
                continue;
            };
            var link = link_start;
            link.peer = peer;
            self.begin(&link, arena, &words) catch |err| {
                peer.close();
                if (err == error.Canceled) return error.Canceled;
                last_error = err;
                continue;
            };
            return link;
        }
        return last_error;
    }

    fn begin(
        self: *Migration,
        link: *const Link,
        arena: Allocator,
        words: []const []const u8,
    ) !void {
        if (try link.peer.logIn(arena, self.group.server.state.config)) |refusal| {
            self.say("{s}", .{refusal[1..]});
            return error.Refused;
        }
        try self.expectOk(link, arena, words);
    }

    fn expectOk(
        self: *Migration,
        link: *const Link,
        arena: Allocator,
        words: []const []const u8,
    ) !void {
        const reply = try link.peer.ask(arena, words);
        if (std.mem.eql(u8, reply, "+OK")) return;
        self.say("the other group says: {s}", .{std.mem.trimStart(u8, reply, "-")});
        return error.Refused;
    }

    // ---- 2. and 3. what has changed ------------------------------------------------------------

    /// The keys to send now, and whether they are the last ones. Then nothing changes any more.
    fn takeChanged(self: *Migration, has_to_end: bool) !struct { Keys, bool } {
        try self.takeTurn();
        defer self.passTurn();
        if (self.has_lost_track) return error.HasLostTrack;
        const is_last = has_to_end or self.changed.count() <= last_keys_max;
        if (is_last) {
            self.group.slots_released.reset();
            self.holds = true;
        }
        defer self.changed = .empty;
        return .{ self.changed, is_last };
    }

    /// What the keys have, message by message.
    const Sender = struct {
        migration: *Migration,
        link: *const Link,

        fn send(self: *const Sender, keys: []const []const u8) !void {
            var rest = keys;
            while (rest.len > 0) {
                var arena_state: std.heap.ArenaAllocator = .init(self.migration.group.gpa);
                defer arena_state.deinit();
                rest = rest[try self.sendSome(arena_state.allocator(), rest)..];
            }
        }

        /// Returns how many of the keys the message had.
        fn sendSome(self: *const Sender, arena: Allocator, keys: []const []const u8) !usize {
            const migration = self.migration;
            var words: std.ArrayList([]const u8) = .empty;
            const link = self.link;
            try words.appendSlice(arena, &.{
                "CLUSTER", "IMPORT", "KEYS", link.source, link.term, link.count,
            });
            var len: usize = 0;
            var count: usize = 0;
            const long: ?[3][]const u8 = long: {
                try migration.takeTurn();
                defer migration.passTurn();
                defer migration.group.recordTurn() catch {}; // It may have found some expired
                const storage = &migration.group.server.databases[0];
                while (count < @min(keys.len, message_keys_max) and len < message_len_max) {
                    const key = keys[count];
                    // Nothing stands for a key that is not there
                    const value = try storage.dumpValue(arena, key) orelse "";
                    const found = storage.data.getPtr(key);
                    const expires_at = if (found) |it| it.getExpiration() orelse 0 else 0;
                    const expiry = try std.fmt.allocPrint(arena, "{d}", .{expires_at});
                    if (value.len > message_len_max) {
                        // On its own, after those before it
                        if (count > 0) break;
                        break :long .{ key, expiry, value };
                    }
                    try words.appendSlice(arena, &.{ key, expiry, value });
                    len += key.len + value.len;
                    count += 1;
                }
                break :long null;
            };
            if (long) |parts| {
                try self.sendLong(arena, parts[0], parts[1], parts[2]);
                return 1;
            }
            try migration.expectOk(link, arena, words.items);
            return count;
        }

        /// A value that is too long for one message.
        fn sendLong(
            self: *const Sender,
            arena: Allocator,
            key: []const u8,
            expiry: []const u8,
            value: []const u8,
        ) !void {
            const link = self.link;
            var sent: usize = 0;
            while (sent < value.len) {
                const part = value[sent..@min(value.len, sent + message_len_max)];
                const start = try std.fmt.allocPrint(arena, "{d}", .{sent});
                try self.migration.expectOk(link, arena, &.{
                    "CLUSTER", "IMPORT", "PART", link.source, link.term, link.count,
                    key,       start,    part,
                });
                sent += part.len;
            }
            try self.migration.expectOk(link, arena, &.{
                "CLUSTER", "IMPORT", "WHOLE", link.source, link.term, link.count, key, expiry,
            });
        }
    };

    // ---- 4. the move ---------------------------------------------------------------------------

    /// The other group has everything, so let it have the slots. When this returns they are there
    /// for good.
    fn give(self: *Migration) !void {
        const group = self.group;
        {
            try self.takeTurn();
            defer self.passTurn();
            if (self.has_lost_track) return error.HasLostTrack;
            const cluster = &group.cluster.?;
            // Each slot gets a higher number than it had, and one is enough for all of them
            var epoch: u48 = 0;
            var slots = self.round.iterator(.{});
            while (slots.next()) |slot| epoch = @max(epoch, cluster.table.owners[slot].epoch);
            const ranges: table_mod.SlotRanges = .{ .set = &self.round };
            const facts = try std.fmt.allocPrint(group.gpa, "slots {s} {d} {f}\n", .{
                self.target, epoch + 1, ranges,
            });
            defer group.gpa.free(facts);
            self.may_have_given = true;
            try group.changeCluster(.{ .facts = facts });
            self.left = self.left.differenceWith(self.round);
            self.changed_s = clock.unix_s(group.io);
            group.server.deliver(null);
        }
        try self.takeTurnSettled(.to_end);
        self.passTurn();
    }

    fn tell(self: *Migration, link: *const Link, arena: Allocator) !void {
        const facts = facts: {
            try self.takeTurnSettled(.to_end);
            defer self.passTurn();
            break :facts try links.factsOf(arena, &self.group.cluster.?.table);
        };
        const words = [_][]const u8{ "CLUSTER", "FACTS", &links.digestOf(facts), facts };
        if (try links.ask(&link.peer, arena, &words) != .facts) return error.Refused;
    }

    /// The server that led the other group is gone. Give the next one some time to hear of it.
    fn awaitTold(self: *Migration, arena: Allocator) !void {
        for (0..tries_max) |_| {
            const nodes = nodes: {
                try self.takeTurnToEnd();
                defer self.passTurn();
                const table = &self.group.cluster.?.table;
                const place = table.find(&self.target) orelse return;
                break :nodes try links.nodesOf(arena, &table.groups.items[place]);
            };
            for (nodes) |*node| {
                const peer = Peer.connect(self.group.io, node.host, node.port, wait) catch |err| {
                    if (err == error.Canceled) return error.Canceled;
                    continue;
                };
                defer peer.close();
                const config = self.group.server.state.config;
                if (peer.logIn(arena, config) catch continue != null) continue;
                const link: Link = .{ .peer = peer, .source = "", .term = "", .count = "" };
                self.tell(&link, arena) catch |err| switch (err) {
                    error.Canceled, error.NotLeading, error.IsCancelled => |end| return end,
                    else => continue,
                };
                return;
            }
            try self.group.io.sleep(pause, .awake);
        }
    }

    // ---- after the end -------------------------------------------------------------------------

    /// Tell the other group that nothing comes any more. If nobody there hears that, it finds out
    /// when another server leads here, or when the next slots come from here.
    fn discard(self: *Migration) Io.Cancelable!void {
        for (0..tries_max) |_| {
            self.tryDiscard() catch |err| switch (err) {
                error.Canceled => return error.Canceled,
                error.NotLeading => return,
                else => {
                    try self.group.io.sleep(pause, .awake);
                    continue;
                },
            };
            return;
        }
    }

    fn tryDiscard(self: *Migration) !void {
        const group = self.group;
        var arena_state: std.heap.ArenaAllocator = .init(group.gpa);
        defer arena_state.deinit();
        const arena = arena_state.allocator();
        const nodes, const source = start: {
            try group.server.turn.take();
            defer group.server.turn.pass();
            if (!group.host.leads() or group.termNow() != self.term) return error.NotLeading;
            const cluster = &group.cluster.?;
            const place = cluster.table.find(&self.target) orelse return;
            const nodes = try links.nodesOf(arena, &cluster.table.groups.items[place]);
            break :start .{ nodes, try arena.dupe(u8, &cluster.own.?) };
        };
        const term = try std.fmt.allocPrint(arena, "{d}", .{self.term});
        const count = try std.fmt.allocPrint(arena, "{d}", .{self.count});
        for (nodes) |*node| {
            const peer = Peer.connect(group.io, node.host, node.port, wait) catch |err| {
                if (err == error.Canceled) return error.Canceled;
                continue;
            };
            defer peer.close();
            if (try peer.logIn(arena, group.server.state.config) != null) continue;
            const words = [_][]const u8{ "CLUSTER", "IMPORT", "END", source, term, count };
            if (std.mem.eql(u8, try peer.ask(arena, &words), "+OK")) return;
        }
        return error.NoServerThere;
    }
};

/// These change no keys. Of any other command without keys nobody can say what it does to them.
fn isWithoutKeys(name: []const u8) bool {
    for ([_][]const u8{ "SELECT", "MULTI", "EXEC", "FUNCTION", "SCRIPT" }) |known| {
        if (std.ascii.eqlIgnoreCase(name, known)) return true;
    }
    return false;
}
