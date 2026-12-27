//! The servers of a group (see `group.zig`): their numbers and where they are.
//!
//!     1=10.0.0.1:6379,2=db-2:6379@7000,3=[::1]:6379
//!
//! PORT is the one for clients. The others of the group reach a server at that plus 10,000, or at
//! what comes after an @. The setting `raft-nodes` names the servers that a new group begins with,
//! or for a server that is to come into a group later, those that are in it, and this one with a
//! `+` in front of its number.
//!
//! From then on the list is a part of the data. RAFT ADD and RAFT REMOVE change it, the change
//! goes into the log, and snapshots have it (`writeRecord`). A server that is to go has a `-` in
//! front of its number until the others do without it.
//!
//! Allocation: one text for each list.

const std = @import("std");

const Allocator = std.mem.Allocator;
const net = std.Io.net;
const assert = std.debug.assert;

/// How many servers a group can have.
pub const nodes_max = 7;

/// Redis Cluster has the same rule.
const port_distance = 10_000;

pub const Node = struct {
    /// Not 0.
    id: u32,
    host: []const u8,
    /// For clients.
    port: u16,
    /// For the others of the group.
    group_port: u16,
    state: State = .member,

    pub const State = enum { member, joining, leaving };

    /// Read ID=HOST:PORT or ID=HOST:PORT@OTHER.
    pub fn parse(text: []const u8) error{InvalidNodes}!Node {
        const entry = std.mem.trim(u8, text, " ");
        const equals = std.mem.findScalar(u8, entry, '=') orelse return error.InvalidNodes;
        const state: State = if (equals == 0) return error.InvalidNodes else switch (entry[0]) {
            '+' => .joining,
            '-' => .leaving,
            '0'...'9' => .member,
            else => return error.InvalidNodes,
        };
        const digits = entry[@intFromBool(state != .member)..equals];
        const id = try number(u32, digits);
        if (id == 0) return error.InvalidNodes;
        var node = try parseAddress(entry[equals + 1 ..]);
        node.id = id;
        node.state = state;
        return node;
    }

    /// Read HOST:PORT or HOST:PORT@OTHER. The number is missing then.
    pub fn parseAddress(address: []const u8) error{InvalidNodes}!Node {
        const colon = std.mem.findScalarLast(u8, address, ':') orelse return error.InvalidNodes;
        const ports = address[colon + 1 ..];
        const at = std.mem.findScalar(u8, ports, '@');
        const port = try number(u16, ports[0 .. at orelse ports.len]);
        const group_port = if (at) |place|
            try number(u16, ports[place + 1 ..])
        else
            std.math.add(u16, port, port_distance) catch return error.InvalidNodes;
        const host = std.mem.trim(u8, address[0..colon], "[]");
        if (port == 0 or group_port == 0 or port == group_port) return error.InvalidNodes;
        if (net.IpAddress.parse(host, port)) |_| {} else |_| {
            _ = net.HostName.init(host) catch return error.InvalidNodes;
        }
        return .{ .id = 0, .host = host, .port = port, .group_port = group_port };
    }

    /// `parseInt` takes signs and underscores too.
    fn number(comptime T: type, digits: []const u8) error{InvalidNodes}!T {
        for (digits) |digit| if (!std.ascii.isDigit(digit)) return error.InvalidNodes;
        return std.fmt.parseInt(T, digits, 10) catch error.InvalidNodes;
    }

    pub fn isAt(self: *const Node, other: *const Node) bool {
        return self.port == other.port and self.group_port == other.group_port and
            std.mem.eql(u8, self.host, other.host);
    }

    pub fn format(self: *const Node, writer: *std.Io.Writer) std.Io.Writer.Error!void {
        const sign = switch (self.state) {
            .member => "",
            .joining => "+",
            .leaving => "-",
        };
        const is_v6 = std.mem.findScalar(u8, self.host, ':') != null;
        try writer.print("{s}{d}={s}{s}{s}:{d}@{d}", .{
            sign,                   self.id,   if (is_v6) "[" else "", self.host,
            if (is_v6) "]" else "", self.port, self.group_port,
        });
    }
};

pub const Nodes = struct {
    /// The hosts are parts of it.
    text: []const u8,
    buffer: [nodes_max]Node,
    len: usize,
    /// The highest number that a server has ever had. A new one gets a higher one: whoever comes
    /// back with an old number and without its data could vote twice.
    id_last: u32,

    pub const ParseError = error{ InvalidNodes, TooManyNodes, OutOfMemory };

    /// Read a list. It is in the order of the numbers then.
    pub fn parse(gpa: Allocator, text: []const u8) ParseError!Nodes {
        var self: Nodes = .{
            .text = try gpa.dupe(u8, text),
            .buffer = undefined,
            .len = 0,
            .id_last = 0,
        };
        errdefer gpa.free(self.text);
        var entries = std.mem.splitScalar(u8, self.text, ',');
        while (entries.next()) |entry| {
            const node: Node = try .parse(entry);
            if (self.len == nodes_max) return error.TooManyNodes;
            for (self.all()) |*other| {
                const is_same_host = std.mem.eql(u8, node.host, other.host);
                if (node.id == other.id or is_same_host and
                    (node.port == other.port or node.group_port == other.group_port))
                {
                    return error.InvalidNodes;
                }
            }
            self.buffer[self.len] = node;
            self.len += 1;
        }
        std.mem.sort(Node, self.buffer[0..self.len], {}, isBefore);
        self.id_last = self.buffer[self.len - 1].id;
        return self;
    }

    fn isBefore(_: void, a: Node, b: Node) bool {
        return a.id < b.id;
    }

    pub fn deinit(self: *Nodes, gpa: Allocator) void {
        gpa.free(self.text);
        self.* = undefined;
    }

    pub fn all(self: *const Nodes) []const Node {
        return self.buffer[0..self.len];
    }

    pub fn find(self: *const Nodes, id: u64) ?*const Node {
        for (self.all()) |*node| if (node.id == id) return node;
        return null;
    }

    pub fn count(self: *const Nodes, state: Node.State) usize {
        var found: usize = 0;
        for (self.all()) |*node| found += @intFromBool(node.state == state);
        return found;
    }

    /// The list in the form of the data: `id_last`, and all servers after a space.
    pub fn record(self: *const Nodes, buffer: *[record_len_max]u8) []const u8 {
        var writer: std.Io.Writer = .fixed(buffer);
        self.writeRecord(&writer) catch unreachable; // proof: `record_len_max`
        return writer.buffered();
    }

    fn writeRecord(self: *const Nodes, writer: *std.Io.Writer) std.Io.Writer.Error!void {
        assert(self.len > 0);
        try writer.print("{d} ", .{self.id_last});
        for (self.all(), 0..) |*node, index| {
            if (index > 0) try writer.writeByte(',');
            try node.format(writer);
        }
    }

    /// A list of its own that is the same.
    pub fn clone(self: *const Nodes, gpa: Allocator) error{OutOfMemory}!Nodes {
        var buffer: [record_len_max]u8 = undefined;
        return parseRecord(gpa, self.record(&buffer)) catch |err| switch (err) {
            error.OutOfMemory => error.OutOfMemory,
            // A list is read before it is anywhere
            error.InvalidNodes, error.TooManyNodes => unreachable,
        };
    }

    pub fn parseRecord(gpa: Allocator, text: []const u8) ParseError!Nodes {
        const space = std.mem.findScalar(u8, text, ' ') orelse return error.InvalidNodes;
        const id_last = try Node.number(u32, text[0..space]);
        var self = try parse(gpa, text[space + 1 ..]);
        if (id_last < self.id_last) {
            self.deinit(gpa);
            return error.InvalidNodes;
        }
        self.id_last = id_last;
        return self;
    }

    /// A host name has at most 255 bytes, and the numbers at most 30 with what is between them.
    pub const record_len_max = 16 + nodes_max * (255 + 32);
};

const testing = std.testing;

test "the servers of a group are read from one text" {
    const gpa = testing.allocator;
    var nodes = try Nodes.parse(gpa, "2=db-2:6379, 1=10.0.0.1:6379@7000,+3=[::1]:6380");
    defer nodes.deinit(gpa);
    try testing.expectEqualDeep(@as([]const Node, &.{
        .{ .id = 1, .host = "10.0.0.1", .port = 6379, .group_port = 7000 },
        .{ .id = 2, .host = "db-2", .port = 6379, .group_port = 16379 },
        .{ .id = 3, .host = "::1", .port = 6380, .group_port = 16380, .state = .joining },
    }), nodes.all());
    try testing.expectEqual(3, nodes.id_last);
    for ([_][]const u8{
        "",            "1",       "1=a",     "1=a:b",
        "0=a:1",       "1=:1",    "1=a:1,",  "1=a:1,1=b:1",
        "1=a:60000",   "1=a:1@1", "1=a:1@0", "x=a:1",
        "1=a:1 2=b:1", "1=a:0",   "=a:1",    "+=a:1",
        "+-1=a:1",     "++1=a:1", "1_0=a:1", "1=a:1,2=a:1",
    }) |wrong| {
        try testing.expectError(error.InvalidNodes, Nodes.parse(gpa, wrong));
    }
    const many = "1=a:1,2=a:2,3=a:3,4=a:4,5=a:5,6=a:6,7=a:7,8=a:8";
    try testing.expectError(error.TooManyNodes, Nodes.parse(gpa, many));
}

test "the list of servers in the data" {
    const gpa = testing.allocator;
    const record = "9 1=10.0.0.1:6379@7000,-2=db-2:6379@16379,8=[::1]:6380@16380";
    var nodes = try Nodes.parseRecord(gpa, record);
    defer nodes.deinit(gpa);
    try testing.expectEqual(9, nodes.id_last);
    try testing.expectEqual(1, nodes.count(.leaving));
    var copy = try nodes.clone(gpa);
    defer copy.deinit(gpa);
    var buffer: [Nodes.record_len_max]u8 = undefined;
    try testing.expectEqualStrings(record, copy.record(&buffer));
    for ([_][]const u8{ "", "9", "x 1=a:1", "1 2=a:1", "3 " }) |wrong| {
        try testing.expectError(error.InvalidNodes, Nodes.parseRecord(gpa, wrong));
    }
}
