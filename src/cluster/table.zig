//! Which group of a cluster has which slot, and where its servers are, as far as this group knows:
//! see `docs/adr/0001`.
//!
//! The table consists of facts, and each has a version that only grows. Of two versions the higher
//! one holds, so tables can be merged in any order and as often as one likes. Only the owner of a
//! slot makes a new fact about it, and only a group itself about its servers.
//!
//! In the log, in snapshots and between the groups the facts are lines of text:
//!
//!     cluster ID
//!     group ID VERSION TERM LEADER NODES      without any NODES the group is gone
//!     slots ID EPOCH 0-99 200 300-16383
//!
//! Allocation: the text of the servers of each group.

const std = @import("std");
const slot_mod = @import("slot.zig");
const synod = @import("synod");

const Allocator = std.mem.Allocator;
const Io = std.Io;
const Node = synod.group.Node;
const Nodes = synod.group.Nodes;
const assert = std.debug.assert;

pub const slot_count = slot_mod.slot_count;

pub const SlotSet = std.StaticBitSet(slot_count);

/// How many groups a cluster can have. Redis advises against more than 1000 servers.
pub const groups_max = 512;

/// Hexadecimal digits, as clients know them from Redis.
pub const Id = [40]u8;

pub fn isId(text: []const u8) bool {
    if (text.len != @typeInfo(Id).array.len) return false;
    for (text) |digit| switch (digit) {
        '0'...'9', 'a'...'f' => {},
        else => return false,
    };
    return true;
}

pub const Group = struct {
    id: Id,
    /// How often the servers of the group have changed. 0 if nobody has said anything of them yet.
    version: u64 = 0,
    /// Not there while `version` is 0, or if the group is gone.
    nodes: ?Nodes = null,
    /// When `leader` came to lead. 0 if nobody has said it yet.
    term: u64 = 0,
    leader: u32 = 0,

    /// Whether it has left the cluster, or all its servers are gone. If it is there after all it
    /// says so itself, with a higher version.
    pub fn isGone(self: *const Group) bool {
        return self.version > 0 and self.nodes == null;
    }

    /// Whom to ask first.
    pub fn leading(self: *const Group) ?*const Node {
        const nodes = if (self.nodes) |*nodes| nodes else return null;
        return nodes.find(self.leader) orelse &nodes.all()[0];
    }
};

pub const Owner = packed struct(u64) {
    /// A place in `Table.groups`. It says nothing while `epoch` is 0.
    group: u16 = 0,
    /// How often the slot has got an owner. 0 is a slot of which nothing is known.
    epoch: u48 = 0,
};

pub const Error = error{
    /// That is no list of facts.
    InvalidFacts,
    /// They are about another cluster.
    OtherCluster,
    TooManyGroups,
    OutOfMemory,
};

pub const Table = struct {
    /// Which cluster this is. None if this group is in none yet.
    cluster: ?Id = null,
    groups: std.ArrayList(Group) = .empty,
    owners: [slot_count]Owner = @splat(.{}),

    pub fn deinit(self: *Table, gpa: Allocator) void {
        for (self.groups.items) |*group| if (group.nodes) |*nodes| nodes.deinit(gpa);
        self.groups.deinit(gpa);
        self.* = undefined;
    }

    pub fn find(self: *const Table, id: *const Id) ?u16 {
        for (self.groups.items, 0..) |*group, place| {
            if (std.mem.eql(u8, &group.id, id)) return @intCast(place);
        }
        return null;
    }

    /// The group that has `slot`, or null if nobody has said so yet.
    pub fn ownerOf(self: *const Table, slot: u16) ?*const Group {
        const owner = self.owners[slot];
        return if (owner.epoch == 0) null else &self.groups.items[owner.group];
    }

    pub fn has(self: *const Table, id: *const Id, slot: u16) bool {
        const group = self.ownerOf(slot) orelse return false;
        return std.mem.eql(u8, &group.id, id);
    }

    /// All slots that a group has.
    pub fn slotsOf(self: *const Table, id: *const Id) SlotSet {
        var set: SlotSet = .empty;
        const place = self.find(id) orelse return set;
        var ranges = self.rangesOf(place);
        while (ranges.next()) |range| range.addTo(&set);
        return set;
    }

    /// Learn what `facts` say that is new. Returns whether anything was. After an error the table
    /// is as before, but for `OutOfMemory`: then it may have a part of the facts.
    pub fn merge(self: *Table, gpa: Allocator, facts: []const u8) Error!bool {
        try self.check(gpa, facts);
        var is_new = false;
        var lines: Lines = .init(facts);
        while (try lines.next()) |fact| {
            const is_fact_new = switch (fact) {
                .cluster => |id| self.mergeCluster(id),
                .group => |group| try self.mergeGroup(gpa, &group),
                .slots => |slots| try self.mergeSlots(gpa, &slots),
            };
            is_new = is_new or is_fact_new;
        }
        return is_new;
    }

    /// Write those of `facts` that `merge` would learn something from. It has to be able to take
    /// them.
    pub fn writeNews(self: *const Table, facts: []const u8, writer: *Io.Writer) !void {
        var lines: Lines = .init(facts);
        while (try lines.next()) |fact| switch (fact) {
            .cluster => |id| if (self.cluster == null) try writer.print("cluster {s}\n", .{id}),
            .group => |group| {
                if (self.find(group.id)) |place| {
                    const known = &self.groups.items[place];
                    if (group.version <= known.version and group.term <= known.term) continue;
                }
                try writer.print("group {s} {d} {d} {d} {s}\n", .{
                    group.id, group.version, group.term, group.leader, group.nodes,
                });
            },
            .slots => |slots| try self.writeNewSlots(&slots, writer),
        };
    }

    fn writeNewSlots(self: *const Table, fact: *const Fact.Slots, writer: *Io.Writer) !void {
        var has_new = false;
        var ranges = std.mem.splitScalar(u8, fact.ranges, ' ');
        while (ranges.next()) |text| {
            const range: Range = try .parse(text);
            var slot: u32 = range.first;
            while (slot < range.end()) : (slot += 1) {
                const first = slot;
                while (slot < range.end() and self.owners[slot].epoch < fact.epoch) slot += 1;
                if (slot == first) continue;
                if (!has_new) try writer.print("slots {s} {d}", .{ fact.id, fact.epoch });
                has_new = true;
                const new: Range = .{ .first = @intCast(first), .last = @intCast(slot - 1) };
                try writer.print(" {f}", .{new});
            }
        }
        if (has_new) try writer.writeByte('\n');
    }

    /// Whether `merge` could take them.
    pub fn check(self: *const Table, gpa: Allocator, facts: []const u8) Error!void {
        var cluster = self.cluster;
        var unknown: std.AutoHashMapUnmanaged(Id, void) = .empty;
        defer unknown.deinit(gpa);
        var lines: Lines = .init(facts);
        while (try lines.next()) |fact| switch (fact) {
            .cluster => |id| {
                if (cluster) |known| if (!std.mem.eql(u8, &known, id)) return error.OtherCluster;
                cluster = id.*;
            },
            .group => |group| {
                var nodes = try group.parseNodes(gpa);
                if (nodes) |*some| some.deinit(gpa);
                if (self.find(group.id) == null) try unknown.put(gpa, group.id.*, {});
            },
            .slots => |slots| {
                var ranges = std.mem.splitScalar(u8, slots.ranges, ' ');
                while (ranges.next()) |range| _ = try Range.parse(range);
                if (self.find(slots.id) == null) try unknown.put(gpa, slots.id.*, {});
            },
        };
        const group_count = self.groups.items.len + unknown.count();
        if (group_count > groups_max) return error.TooManyGroups;
    }

    fn mergeCluster(self: *Table, id: *const Id) bool {
        if (self.cluster != null) return false;
        self.cluster = id.*;
        return true;
    }

    fn placeOf(self: *Table, gpa: Allocator, id: *const Id) error{OutOfMemory}!u16 {
        if (self.find(id)) |place| return place;
        try self.groups.append(gpa, .{ .id = id.* });
        return @intCast(self.groups.items.len - 1);
    }

    fn mergeGroup(self: *Table, gpa: Allocator, fact: *const Fact.Servers) Error!bool {
        const is_unknown = self.find(fact.id) == null;
        const group = &self.groups.items[try self.placeOf(gpa, fact.id)];
        const has_newer_nodes = fact.version > group.version;
        if (has_newer_nodes) {
            const nodes = try fact.parseNodes(gpa);
            if (group.nodes) |*old| old.deinit(gpa);
            group.nodes = nodes;
            group.version = fact.version;
        }
        const has_newer_leader = fact.term > group.term;
        if (has_newer_leader) {
            group.term = fact.term;
            group.leader = fact.leader;
        }
        return is_unknown or has_newer_nodes or has_newer_leader;
    }

    fn mergeSlots(self: *Table, gpa: Allocator, fact: *const Fact.Slots) Error!bool {
        const place = try self.placeOf(gpa, fact.id);
        var is_new = false;
        var ranges = std.mem.splitScalar(u8, fact.ranges, ' ');
        while (ranges.next()) |text| {
            const range: Range = try .parse(text);
            for (self.owners[range.first..range.end()]) |*owner| {
                if (owner.epoch >= fact.epoch) continue;
                owner.* = .{ .group = place, .epoch = fact.epoch };
                is_new = true;
            }
        }
        return is_new;
    }

    /// Write all facts. Tables that say the same give the same text.
    pub fn write(self: *const Table, writer: *Io.Writer) Io.Writer.Error!void {
        if (self.cluster) |id| try writer.print("cluster {s}\n", .{id});
        var order_buffer: [groups_max]u16 = undefined;
        const order = order_buffer[0..self.groups.items.len];
        for (order, 0..) |*place, count| place.* = @intCast(count);
        std.mem.sort(u16, order, self.groups.items, isBefore);
        for (order) |place| try writeGroup(writer, &self.groups.items[place]);
        // Those with the same owner and epoch have a line together
        var done: std.StaticBitSet(slot_count) = .empty;
        for (0..slot_count) |slot| {
            const owner = self.owners[slot];
            if (owner.epoch == 0 or done.isSet(slot)) continue;
            const id = self.groups.items[owner.group].id;
            try writer.print("slots {s} {d}", .{ id, owner.epoch });
            var ranges = self.rangesFrom(@intCast(slot), owner);
            while (ranges.next()) |range| {
                done.setRangeValue(.{ .start = range.first, .end = range.end() }, true);
                try writer.print(" {f}", .{range});
            }
            try writer.writeByte('\n');
        }
    }

    fn isBefore(groups: []const Group, a: u16, b: u16) bool {
        return std.mem.lessThan(u8, &groups[a].id, &groups[b].id);
    }

    /// That a group is gone, of which `known` is all that was known.
    pub fn writeGone(writer: *Io.Writer, known: *const Group) Io.Writer.Error!void {
        return writeGroup(writer, &.{
            .id = known.id,
            .version = known.version + 1,
            .term = known.term,
            .leader = known.leader,
        });
    }

    pub fn writeGroup(writer: *Io.Writer, group: *const Group) Io.Writer.Error!void {
        var buffer: [Nodes.record_len_max]u8 = undefined;
        const nodes = if (group.nodes) |*nodes| nodes.record(&buffer) else "";
        try writer.print("group {s} {d} {d} {d} {s}\n", .{
            group.id, group.version, group.term, group.leader, nodes,
        });
    }

    fn rangesFrom(self: *const Table, slot: u16, owner: Owner) Ranges {
        return .{ .table = self, .owner = owner, .slot = slot, .any_epoch = false };
    }

    /// The slots that the group at `place` has.
    pub fn rangesOf(self: *const Table, place: u16) Ranges {
        return .{ .table = self, .owner = .{ .group = place }, .slot = 0, .any_epoch = true };
    }

    pub const Ranges = struct {
        table: *const Table,
        owner: Owner,
        slot: u32,
        any_epoch: bool,

        pub fn next(self: *Ranges) ?Range {
            while (self.slot < slot_count and !self.fits()) self.slot += 1;
            if (self.slot == slot_count) return null;
            const first = self.slot;
            while (self.slot < slot_count and self.fits()) self.slot += 1;
            return .{ .first = @intCast(first), .last = @intCast(self.slot - 1) };
        }

        fn fits(self: *const Ranges) bool {
            const owner = self.table.owners[self.slot];
            if (owner.epoch == 0 or owner.group != self.owner.group) return false;
            return self.any_epoch or owner.epoch == self.owner.epoch;
        }
    };
};

/// What a line says. The parts are those of the text.
const Fact = union(enum) {
    cluster: *const Id,
    group: Servers,
    slots: Slots,

    const Servers = struct {
        id: *const Id,
        version: u64,
        term: u64,
        leader: u32,
        nodes: []const u8,

        fn parseNodes(self: *const Servers, gpa: Allocator) Error!?Nodes {
            if (self.nodes.len == 0) return null;
            if (self.version == 0) return error.InvalidFacts;
            return Nodes.parse_record(gpa, self.nodes) catch |err| switch (err) {
                error.OutOfMemory => error.OutOfMemory,
                error.InvalidNodes, error.TooManyNodes => error.InvalidFacts,
            };
        }
    };

    const Slots = struct {
        id: *const Id,
        epoch: u48,
        ranges: []const u8,
    };

    const Kind = std.meta.Tag(Fact);

    fn parse(line: []const u8) error{InvalidFacts}!Fact {
        var words = std.mem.splitScalar(u8, line, ' ');
        const kind = std.meta.stringToEnum(Kind, words.first()) orelse return error.InvalidFacts;
        const id_text = words.next() orelse return error.InvalidFacts;
        if (!isId(id_text)) return error.InvalidFacts;
        const id: *const Id = id_text[0..@typeInfo(Id).array.len];
        switch (kind) {
            .cluster => {
                if (words.next() != null) return error.InvalidFacts;
                return .{ .cluster = id };
            },
            .group => return .{ .group = .{
                .id = id,
                .version = try parseNumber(u64, words.next()),
                .term = try parseNumber(u64, words.next()),
                .leader = try parseNumber(u32, words.next()),
                .nodes = words.rest(),
            } },
            .slots => {
                const epoch = try parseNumber(u48, words.next());
                if (epoch == 0) return error.InvalidFacts;
                return .{ .slots = .{ .id = id, .epoch = epoch, .ranges = words.rest() } };
            },
        }
    }
};

/// Whether `facts` are those of a group that is in a cluster.
pub fn namesCluster(facts: []const u8) bool {
    return std.mem.startsWith(u8, facts, "cluster ");
}

const Lines = struct {
    lines: std.mem.SplitIterator(u8, .scalar),

    fn init(facts: []const u8) Lines {
        return .{ .lines = std.mem.splitScalar(u8, facts, '\n') };
    }

    fn next(self: *Lines) error{InvalidFacts}!?Fact {
        const line = self.lines.next() orelse return null;
        // The last line ends as all others do
        if (line.len == 0 and self.lines.peek() == null) return null;
        return try .parse(line);
    }
};

/// Slots beside each other: `5` or `5-7`.
pub const Range = struct {
    first: u16,
    last: u16,

    pub fn end(self: Range) usize {
        return @as(usize, self.last) + 1;
    }

    pub fn addTo(self: Range, set: *SlotSet) void {
        set.setRangeValue(.{ .start = self.first, .end = self.end() }, true);
    }

    pub fn parse(text: []const u8) error{InvalidFacts}!Range {
        const dash = std.mem.findScalar(u8, text, '-');
        const first = try parseNumber(u16, text[0 .. dash orelse text.len]);
        const last = if (dash) |place| try parseNumber(u16, text[place + 1 ..]) else first;
        if (first > last or last >= slot_count) return error.InvalidFacts;
        return .{ .first = first, .last = last };
    }

    pub fn format(self: Range, writer: *Io.Writer) Io.Writer.Error!void {
        try writer.print("{d}", .{self.first});
        if (self.last != self.first) try writer.print("-{d}", .{self.last});
    }
};

/// Ranges with a space between them. None is no set.
pub fn parseSlots(text: []const u8) error{InvalidFacts}!SlotSet {
    var set: SlotSet = .empty;
    var ranges = std.mem.splitScalar(u8, text, ' ');
    while (ranges.next()) |range| (try Range.parse(range)).addTo(&set);
    return set;
}

/// A set as `parseSlots` reads it.
pub const SlotRanges = struct {
    set: *const SlotSet,

    pub fn format(self: SlotRanges, writer: *Io.Writer) Io.Writer.Error!void {
        var slot: usize = 0;
        var is_first = true;
        while (slot < slot_count) : (slot += 1) {
            const first = slot;
            while (slot < slot_count and self.set.isSet(slot)) slot += 1;
            if (slot == first) continue;
            if (!is_first) try writer.writeByte(' ');
            is_first = false;
            const range: Range = .{ .first = @intCast(first), .last = @intCast(slot - 1) };
            try writer.print("{f}", .{range});
        }
    }
};

/// `parseInt` takes signs and underscores too.
pub fn parseNumber(comptime T: type, text: ?[]const u8) error{InvalidFacts}!T {
    const digits = text orelse return error.InvalidFacts;
    for (digits) |digit| if (!std.ascii.isDigit(digit)) return error.InvalidFacts;
    return std.fmt.parseInt(T, digits, 10) catch error.InvalidFacts;
}
