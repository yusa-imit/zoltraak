//! The part that a group of servers has in a cluster (`docs/adr/0001`): which group it is, what it
//! knows of the others, and where a client has to go with a key.
//!
//! All of it belongs to the data of the group. Whoever leads puts what is new into the log, in one
//! of these records, and every server of the group learns it from there:
//!
//!     shard ID                          this group has that ID from now on
//!     reset ID                          and is in no cluster any more
//!     facts LINES                       see `table.zig`
//!     import SOURCE TERM COUNT RANGES   another group begins to send these slots
//!     discard                           that ends, and what has come is not needed
//!     whole EXPIRY KEY                  a long value has come in parts, and this was the last one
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
const SlotSet = table_mod.SlotSet;
const Table = table_mod.Table;

/// Slots on their way from another group to this one (`migration.zig`). What has come of their keys
/// is in a database that no client can see. This group has the slots as soon as the other one says
/// so, which it only does when all of it is here.
pub const Import = struct {
    source: Id,
    number: Number,
    slots: SlotSet,

    /// What an old connection still brings has a lower one.
    pub const Number = struct {
        /// When the server came to lead that sends the slots.
        term: u64,
        /// How many times it had begun before.
        count: u64,

        pub fn order(a: Number, b: Number) std.math.Order {
            const terms = std.math.order(a.term, b.term);
            return if (terms == .eq) std.math.order(a.count, b.count) else terms;
        }
    };

    fn parse(text: []const u8) error{InvalidFacts}!Import {
        var words = std.mem.splitScalar(u8, text, ' ');
        const source = words.first();
        if (!table_mod.isId(source)) return error.InvalidFacts;
        const term = try table_mod.parseNumber(u64, words.next());
        const count = try table_mod.parseNumber(u64, words.next());
        return .{
            .source = source[0..@typeInfo(Id).array.len].*,
            .number = .{ .term = term, .count = count },
            .slots = try table_mod.parseSlots(words.rest()),
        };
    }

    pub fn format(self: *const Import, writer: *Io.Writer) Io.Writer.Error!void {
        const ranges: table_mod.SlotRanges = .{ .set = &self.slots };
        try writer.print("{s} {d} {d} {f}", .{
            self.source, self.number.term, self.number.count, ranges,
        });
    }
};

pub const Cluster = struct {
    /// Null until the group has been told by the one that leads it for the first time.
    own: ?Id = null,
    table: Table = .{},
    /// There is only one at a time.
    import: ?Import = null,

    /// What a record of the log is about that has no commands but something about the cluster.
    pub const Record = union(enum) {
        shard: *const Id,
        reset: *const Id,
        facts: []const u8,
        import: Import,
        /// The import ends, and nobody needs what has come.
        discard,
        whole: Whole,

        /// Null if it is about something else. Then it begins with a `*` or a `#`.
        pub fn parse(record: []const u8) error{InvalidFacts}!?Record {
            const kind_len_max = 8;
            const start = record[0..@min(record.len, kind_len_max)];
            const space = std.mem.findScalar(u8, start, ' ') orelse return null;
            const kind = std.meta.stringToEnum(std.meta.Tag(Record), record[0..space]) orelse
                return null;
            const text = record[space + 1 ..];
            return switch (kind) {
                .shard => .{ .shard = try parseId(text) },
                .reset => .{ .reset = try parseId(text) },
                .facts => .{ .facts = text },
                .import => .{ .import = try .parse(text) },
                .discard => .discard,
                .whole => .{ .whole = try .parse(text) },
            };
        }

        fn parseId(text: []const u8) error{InvalidFacts}!*const Id {
            if (!table_mod.isId(text)) return error.InvalidFacts;
            return text[0..@typeInfo(Id).array.len];
        }

        pub fn write(self: *const Record, writer: *Io.Writer) Io.Writer.Error!void {
            try writer.print("{t} ", .{self.*});
            switch (self.*) {
                .shard, .reset => |id| try writer.writeAll(id),
                .facts => |facts| try writer.writeAll(facts),
                .import => |*import| try writer.print("{f}", .{import}),
                .discard => {},
                .whole => |whole| try writer.print("{d} {s}", .{ whole.expires_at, whole.key }),
            }
        }
    };

    /// A key of an import whose value was too long for one message is here as a whole: what is
    /// there as a string becomes what DUMP has made of the value.
    pub const Whole = struct {
        /// In Unix milliseconds. 0 if the key does not expire.
        expires_at: i64,
        key: []const u8,

        fn parse(text: []const u8) error{InvalidFacts}!Whole {
            const space = std.mem.findScalar(u8, text, ' ') orelse return error.InvalidFacts;
            const expires_at = try table_mod.parseNumber(u63, text[0..space]);
            return .{ .expires_at = expires_at, .key = text[space + 1 ..] };
        }
    };

    pub fn ownSlots(self: *const Cluster) SlotSet {
        return if (self.own) |*own| self.table.slotsOf(own) else .empty;
    }

    /// What has to happen to the keys that have come with an import.
    pub const Verdict = enum { keep, drop, take };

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
    pub fn check(self: *const Cluster, gpa: Allocator, record: *const Record) table_mod.Error!void {
        switch (record.*) {
            .facts => |facts| try self.table.check(gpa, facts),
            .shard, .reset, .import, .discard, .whole => {},
        }
    }

    /// Whoever calls this has to see to the keys. For `whole` that is all there is to do.
    pub fn follow(
        self: *Cluster,
        gpa: Allocator,
        record: *const Record,
    ) table_mod.Error!Verdict {
        switch (record.*) {
            .shard => |id| self.own = id.*,
            .reset => |id| {
                self.clear(gpa);
                self.own = id.*;
            },
            .facts => |facts| {
                if (!try self.table.merge(gpa, facts)) return .keep;
                const verdict = self.judge();
                if (verdict != .keep) self.import = null;
                return verdict;
            },
            .import => |import| {
                self.import = import;
                return .drop; // Of what an older one has brought
            },
            .discard => {
                self.import = null;
                return .drop;
            },
            .whole => {},
        }
        return .keep;
    }

    /// What the table says about the import.
    fn judge(self: *const Cluster) Verdict {
        const import = if (self.import) |*import| import else return .keep;
        if (import.slots.subsetOf(self.table.slotsOf(&self.own.?))) return .take;
        if (!import.slots.subsetOf(self.table.slotsOf(&import.source))) return .drop;
        // Whoever has told of a new leader there had all that the old one could still get into its
        // log. So the slots stay where they are, as far as that one is concerned
        const source = self.table.groups.items[self.table.find(&import.source).?];
        return if (source.term > import.number.term) .drop else .keep;
    }

    /// All of it as records, each with its length before it, and a zero behind them.
    pub fn write(self: *const Cluster, writer: *Io.Writer) Io.Writer.Error!void {
        if (self.own) |*own| {
            try writeSized(writer, .{ .shard = own });
            var counter: Io.Writer.Discarding = .init(&.{});
            try self.table.write(&counter.writer);
            const start = @tagName(Record.facts) ++ " ";
            try writer.writeInt(u32, @intCast(start.len + counter.fullCount()), .little);
            try writer.writeAll(start);
            try self.table.write(writer);
            if (self.import) |import| try writeSized(writer, .{ .import = import });
        }
        try writer.writeInt(u32, 0, .little);
    }

    fn writeSized(writer: *Io.Writer, record: Record) Io.Writer.Error!void {
        var counter: Io.Writer.Discarding = .init(&.{});
        try record.write(&counter.writer);
        try writer.writeInt(u32, @intCast(counter.fullCount()), .little);
        try record.write(writer);
    }

    /// Read what `write` has written.
    pub fn read(self: *Cluster, gpa: Allocator, reader: *Io.Reader) !void {
        while (true) {
            const len = try reader.takeInt(u32, .little);
            if (len == 0) return;
            const bytes = try reader.readAlloc(gpa, len);
            defer gpa.free(bytes);
            const record = try Record.parse(bytes) orelse return error.InvalidFacts;
            _ = try self.follow(gpa, &record); // The keys are where they belong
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
