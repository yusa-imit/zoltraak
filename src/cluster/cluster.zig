//! The part that a group of servers has in a cluster (`docs/adr/0001`): which group it is, what it
//! knows of the others, and where a client has to go with a key.
//!
//! All of it belongs to the data of the group. Whoever leads puts what is new into the log, in one
//! of these records, and every server of the group learns it from there:
//!
//!     shard ID        this group has that ID from now on
//!     facts LINES     see `table.zig`
//!
//! Allocation: the table.

const std = @import("std");
const command_keys = @import("../commands/command_keys.zig");
const keySlot = @import("slot.zig").keySlot;
const synod = @import("synod");
const table_mod = @import("table.zig");

const Allocator = std.mem.Allocator;
const Id = table_mod.Id;
const Io = std.Io;
const Node = synod.group.Node;
const Nodes = synod.group.Nodes;
const Table = table_mod.Table;

pub const Cluster = struct {
    /// Null until the group has been told by the one that leads it for the first time.
    own: ?Id = null,
    table: Table = .{},

    const shard_prefix = "shard ";
    const facts_prefix = "facts ";

    /// What a record of the log is that begins like one about the cluster.
    pub const Record = union(enum) {
        shard: *const Id,
        facts: []const u8,

        /// Null if it is about something else.
        pub fn parse(record: []const u8) ?Record {
            if (std.mem.cutPrefix(u8, record, facts_prefix)) |facts| return .{ .facts = facts };
            const id = std.mem.cutPrefix(u8, record, shard_prefix) orelse return null;
            return if (table_mod.isId(id)) .{ .shard = id[0..@typeInfo(Id).array.len] } else null;
        }

        pub fn write(self: Record, writer: *Io.Writer) Io.Writer.Error!void {
            switch (self) {
                .shard => |id| try writer.print(shard_prefix ++ "{s}", .{id}),
                .facts => |facts| try writer.print(facts_prefix ++ "{s}", .{facts}),
            }
        }
    };

    pub fn deinit(self: *Cluster, gpa: Allocator) void {
        self.table.deinit(gpa);
    }

    pub fn clear(self: *Cluster, gpa: Allocator) void {
        self.table.deinit(gpa);
        self.* = .{};
    }

    pub fn randomId(io: Io) Id {
        var bytes: [@typeInfo(Id).array.len / 2]u8 = undefined;
        io.random(&bytes);
        return std.fmt.bytesToHex(bytes, .lower);
    }

    /// Whether `follow` could go by it.
    pub fn check(self: *const Cluster, gpa: Allocator, record: Record) table_mod.Error!void {
        switch (record) {
            .shard => {},
            .facts => |facts| try self.table.check(gpa, facts),
        }
    }

    pub fn follow(self: *Cluster, gpa: Allocator, record: Record) table_mod.Error!void {
        switch (record) {
            .shard => |id| self.own = id.*,
            .facts => |facts| _ = try self.table.merge(gpa, facts),
        }
    }

    /// All of it as records, each with its length before it.
    pub fn write(self: *const Cluster, writer: *Io.Writer) Io.Writer.Error!void {
        const own = self.own orelse return writer.writeInt(u32, 0, .little);
        try writer.writeInt(u32, shard_prefix.len + own.len, .little);
        try writer.print(shard_prefix ++ "{s}", .{own});
        var counter: Io.Writer.Discarding = .init(&.{});
        try self.table.write(&counter.writer);
        const len = counter.fullCount();
        try writer.writeInt(u32, @intCast(facts_prefix.len + len), .little);
        try writer.writeAll(facts_prefix);
        try self.table.write(writer);
    }

    /// Read what `write` has written.
    pub fn read(self: *Cluster, gpa: Allocator, reader: *Io.Reader) !void {
        for (0..2) |_| {
            const len = try reader.takeInt(u32, .little);
            if (len == 0) return;
            const record = try reader.readAlloc(gpa, len);
            defer gpa.free(record);
            try self.follow(gpa, Record.parse(record) orelse return error.InvalidFacts);
        }
    }

    /// What this group has to tell of itself, if the table does not have it yet: where its servers
    /// are and which one leads. Null if it has.
    pub fn newsOfOwn(
        self: *const Cluster,
        writer: *Io.Writer.Allocating,
        nodes: *const Nodes,
        term: u64,
        leader: u32,
    ) error{OutOfMemory}!?[]const u8 {
        const own = self.own orelse return null;
        var known: table_mod.Group = .{ .id = own };
        if (self.table.find(&own)) |place| known = self.table.groups.items[place];
        const has_nodes = if (known.nodes) |*old| isSame(old, nodes) else false;
        if (has_nodes and known.term == term) return null;
        if (!has_nodes) known.version += 1;
        known.nodes = nodes.*;
        known.term = term;
        known.leader = leader;
        Table.writeGroup(&writer.writer, &known) catch return error.OutOfMemory;
        return writer.written();
    }

    fn isSame(a: *const Nodes, b: *const Nodes) bool {
        var buffers: [2][Nodes.record_len_max]u8 = undefined;
        return std.mem.eql(u8, a.record(&buffers[0]), b.record(&buffers[1]));
    }

    // ---- where a client has to go --------------------------------------------------------------

    /// Who asks, and what this server is in its group.
    pub const Asker = struct {
        /// Whether this server leads its group.
        is_primary: bool,
        /// The one that does, if this server knows of any.
        leader: ?*const Node,
        /// Whether the command only reads and its client does not mind old data.
        may_be_old: bool,
    };

    pub const Route = union(enum) {
        /// It can run here.
        here,
        /// The keys are in different slots.
        cross_slot,
        /// Nobody has said yet whose slot it is.
        not_served,
        /// This group has it, but nobody leads the group now.
        no_leader,
        moved: struct { slot: u16, node: *const Node },
    };

    /// Where a command with these keys can run.
    pub fn route(self: *const Cluster, slots: Slots, asker: Asker) Route {
        const slot = switch (slots) {
            .none => return .here,
            .many => return .cross_slot,
            .one => |slot| slot,
        };
        const group = self.table.ownerOf(slot) orelse return .not_served;
        const own = self.own orelse return .not_served;
        if (!std.mem.eql(u8, &group.id, &own)) {
            const node = group.leading() orelse return .not_served;
            return .{ .moved = .{ .slot = slot, .node = node } };
        }
        if (asker.is_primary or asker.may_be_old) return .here;
        const node = asker.leader orelse return .no_leader;
        return .{ .moved = .{ .slot = slot, .node = node } };
    }
};

/// The slots of some keys.
pub const Slots = union(enum) {
    none,
    one: u16,
    many,

    pub fn of(arena: Allocator, words: []const []const u8) !Slots {
        var slots: Slots = .none;
        if (command_keys.shardChannels(words)) |channels| {
            for (channels) |channel| slots = slots.with(keySlot(channel));
            return slots;
        }
        for (try command_keys.find(arena, words)) |key| {
            slots = slots.with(keySlot(words[key.index]));
        }
        return slots;
    }

    pub fn with(self: Slots, slot: u16) Slots {
        return switch (self) {
            .none => .{ .one = slot },
            .one => |other| if (slot == other) self else .many,
            .many => .many,
        };
    }

    pub fn join(self: Slots, other: Slots) Slots {
        return switch (other) {
            .none => self,
            .one => |slot| self.with(slot),
            .many => .many,
        };
    }
};
