//! Command memory lives in an arena that the connection loop resets after every command, so
//! whatever a command stores has to be copied into the allocator of the database first.
//!
//! The test runs commands the way the connection loop does and then searches everything that the
//! server keeps for an address inside the arena or the read buffer. A stale address there is a
//! use after free waiting for the next command, whether or not a later command trips over it.

const std = @import("std");
const testing = std.testing;
const write_script = @import("write_script.zig");
const zoltraak = @import("zoltraak");

const Allocator = std.mem.Allocator;
const Storage = zoltraak.storage.Storage;

test "no command keeps an address inside the memory of its connection" {
    const gpa = testing.allocator;
    const read_buffer = try gpa.alloc(u8, 4096);
    defer gpa.free(read_buffer);

    // Not the testing allocator: some commands leak, which this test is not about
    var session: Session = undefined;
    try session.init(std.heap.smp_allocator);
    defer session.deinit();

    var failure_count: u32 = 0;
    var lines = std.mem.tokenizeScalar(u8, write_script.script, '\n');
    while (lines.next()) |text| {
        if (text[0] == '#') continue;
        const error_expected = text[0] == '!';
        const line = if (error_expected) text[1..] else text;
        // An arena of its own per command, so that a stale address is found where it was stored
        var temporary: TrackingAllocator = .{ .child = gpa };
        defer temporary.deinit();
        var arena = std.heap.ArenaAllocator.init(temporary.allocator());
        defer arena.deinit();

        // Cluster mode would reject the keys of other commands that hash to different slots
        session.storage.cluster.enabled = std.mem.startsWith(u8, line, "CLUSTER ");
        const request = try write_script.encode(read_buffer, line, session.other_node_id());
        const reply = try session.execute(arena.allocator(), request);
        if (std.mem.startsWith(u8, reply, "-") != error_expected) {
            std.debug.print("unexpected reply to `{s}`: {s}", .{ line, reply });
            failure_count += 1;
        }

        var search: Search = .{
            .gpa = gpa,
            .arena = &arena,
            .arena_blocks = &temporary,
            .read_buffer = read_buffer,
        };
        defer search.deinit();
        try search.walk(&session);
        if (search.found_count > 0) {
            std.debug.print("`{s}` kept {d} addresses of its connection, first in {s}\n", .{
                line, search.found_count, search.found_path[0..search.found_path_len],
            });
            failure_count += 1;
            // Freeing what the arena owns would crash, so stop at the first one
            break;
        }
    }
    try testing.expectEqual(@as(u32, 0), failure_count);
}

test "a rejected JSON.MSET frees only the documents it has parsed" {
    var session: Session = undefined;
    try session.init(testing.allocator);
    defer session.deinit();
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();

    const request = "*7\r\n$9\r\nJSON.MSET\r\n$1\r\na\r\n$1\r\n$\r\n$1\r\n1\r\n" ++
        "$1\r\nb\r\n$3\r\n$.x\r\n$1\r\n2\r\n";
    const reply = try session.execute(arena.allocator(), request);
    try testing.expectEqualStrings("-ERR new objects must be created at the root\r\n", reply);
    try testing.expectEqual(@as(usize, 0), session.storage.data.count());
}

/// The server state that outlives a command.
const Session = struct {
    storage: *Storage,
    pubsub: zoltraak.pubsub.PubSub,
    tx: zoltraak.transactions_commands.TxState,
    registry: zoltraak.ClientRegistry,
    scripts: zoltraak.scripting_storage.ScriptStore,
    client_id: u64,

    fn init(self: *Session, allocator: Allocator) !void {
        self.* = .{
            .storage = try Storage.init(allocator, testing.io, 6379, "127.0.0.1"),
            .pubsub = .init(allocator),
            .tx = .init(allocator),
            .registry = .init(allocator, testing.io),
            .scripts = .init(allocator),
            .client_id = 0,
        };
        try self.storage.config.setAtStart("enable-debug-command", "yes");
        self.client_id = try self.registry.registerClient("127.0.0.1:9999", 10, "127.0.0.1:6379");
        self.storage.pubsub_state = &self.pubsub;
        self.storage.sentinel.enabled = true;
    }

    fn deinit(self: *Session) void {
        self.scripts.deinit();
        self.registry.deinit();
        self.tx.deinit();
        self.pubsub.deinit();
        self.storage.deinit();
    }

    fn other_node_id(self: *Session) []const u8 {
        var nodes = self.storage.cluster.nodes.valueIterator();
        while (nodes.next()) |node| {
            if (node.* != self.storage.cluster.myself) return &node.*.id;
        }
        return "";
    }

    fn execute(self: *Session, arena: Allocator, request: []const u8) ![]const u8 {
        var parser = zoltraak.protocol.Parser.init(arena);
        const databases: []Storage = @as([*]Storage, @ptrCast(self.storage))[0..1];
        return zoltraak.commands.executeCommand(
            arena,
            self.storage,
            try parser.parse(request),
            null,
            &self.pubsub,
            1,
            &self.tx,
            null,
            6379,
            null,
            null,
            &self.registry,
            self.client_id,
            &self.scripts,
            null,
            databases,
            1,
        );
    }
};

/// Follows every pointer from a value, by type, and counts those that lead into the memory of
/// the connection. Untyped pointers are compared but not followed.
const Search = struct {
    gpa: Allocator,
    arena: *std.heap.ArenaAllocator,
    arena_blocks: *TrackingAllocator,
    read_buffer: []const u8,
    /// Structs already followed: address and type, since a struct and its first field share one.
    visited: std.AutoHashMapUnmanaged(struct { usize, [*:0]const u8 }, void) = .empty,
    found_count: u32 = 0,
    path: [512]u8 = undefined,
    path_len: usize = 0,
    found_path: [512]u8 = undefined,
    found_path_len: usize = 0,

    fn deinit(self: *Search) void {
        self.visited.deinit(self.gpa);
    }

    fn check(self: *Search, address: usize) void {
        const in_buffer = address -% @intFromPtr(self.read_buffer.ptr) < self.read_buffer.len;
        const is_arena = address == @intFromPtr(self.arena);
        if (!in_buffer and !is_arena and !self.arena_blocks.contains(address)) return;
        if (self.found_count == 0) {
            @memcpy(self.found_path[0..self.path_len], self.path[0..self.path_len]);
            self.found_path_len = self.path_len;
        }
        self.found_count += 1;
    }

    fn walk_field(self: *Search, name: []const u8, field: anytype) anyerror!void {
        const path_len = self.path_len;
        defer self.path_len = path_len;
        const added = std.fmt.bufPrint(self.path[path_len..], ".{s}", .{name}) catch "";
        self.path_len += added.len;
        try self.walk(field);
    }

    /// `ptr` is a pointer to the value to follow.
    fn walk(self: *Search, ptr: anytype) anyerror!void {
        const T = @typeInfo(@TypeOf(ptr)).pointer.child;
        if (comptime !holds_pointer(T)) return;
        if (T == Allocator) return self.check(@intFromPtr(ptr.ptr));
        switch (@typeInfo(T)) {
            .optional => if (ptr.*) |*payload| try self.walk(payload),
            .array => for (ptr) |*element| try self.walk(element),
            .pointer => |info| switch (info.size) {
                .slice => {
                    if (ptr.len == 0) return;
                    self.check(@intFromPtr(ptr.ptr));
                    if (comptime holds_pointer(info.child)) {
                        for (ptr.*) |*element| try self.walk(element);
                    }
                },
                .one => {
                    if (@typeInfo(info.child) == .@"fn") return;
                    self.check(@intFromPtr(ptr.*));
                    if (@typeInfo(info.child) == .@"opaque" or info.child == anyopaque) return;
                    const key = .{ @intFromPtr(ptr.*), @typeName(info.child).ptr };
                    if ((try self.visited.getOrPut(self.gpa, key)).found_existing) return;
                    try self.walk(ptr.*);
                },
                .many, .c => self.check(@intFromPtr(ptr.*)),
            },
            .@"union" => |info| {
                if (info.tag_type == null) @compileError("untagged union in " ++ @typeName(T));
                switch (ptr.*) {
                    inline else => |*payload, tag| try self.walk_field(@tagName(tag), payload),
                }
            },
            .@"struct" => try self.walk_struct(T, ptr),
            else => {},
        }
    }

    fn walk_struct(self: *Search, comptime T: type, ptr: anytype) anyerror!void {
        if (@hasDecl(T, "KV") and @hasDecl(T, "Iterator")) {
            if (@hasField(T, "allocator")) self.check(@intFromPtr(ptr.allocator.ptr));
            var entries = ptr.iterator();
            while (entries.next()) |entry| {
                try self.walk_field("key", entry.key_ptr);
                try self.walk_field("value", entry.value_ptr);
            }
            return;
        }
        if (@hasField(T, "buffer") and @hasDecl(T, "popFront")) {
            if (ptr.buffer.len > 0) self.check(@intFromPtr(ptr.buffer.ptr));
            for (0..ptr.len) |index| try self.walk(ptr.atPtr(index));
            return;
        }
        if (@hasDecl(T, "partsFrom")) {
            // A tree, whose nodes only it can tell apart
            self.check(@intFromPtr(ptr.root.node.leaf));
            var parts = ptr.partsFrom(0);
            while (parts.next()) |part| {
                self.check(@intFromPtr(part.ptr));
                for (part) |*entry| try self.walk(entry);
            }
            return;
        }
        if (@hasField(T, "items") and @hasField(T, "capacity")) {
            if (ptr.capacity == 0) return;
            self.check(@intFromPtr(ptr.items.ptr));
            for (ptr.items) |*item| try self.walk(item);
            return;
        }
        inline for (@typeInfo(T).@"struct".field_names) |name| {
            try self.walk_field(name, &@field(ptr, name));
        }
    }

    /// Whether a value of type `T` itself contains a pointer. Does not look behind pointers.
    fn holds_pointer(comptime T: type) bool {
        return switch (@typeInfo(T)) {
            .pointer => true,
            .optional => |info| holds_pointer(info.child),
            .array => |info| info.len > 0 and holds_pointer(info.child),
            .@"struct" => |info| for (info.field_types) |Field| {
                if (holds_pointer(Field)) break true;
            } else false,
            .@"union" => |info| for (info.field_types) |Field| {
                if (holds_pointer(Field)) break true;
            } else false,
            else => false,
        };
    }
};

/// Knows the address and size of every live allocation.
const TrackingAllocator = struct {
    child: Allocator,
    blocks: std.AutoArrayHashMapUnmanaged([*]u8, usize) = .empty,

    fn deinit(self: *TrackingAllocator) void {
        std.debug.assert(self.blocks.count() == 0);
        self.blocks.deinit(self.child);
    }

    fn allocator(self: *TrackingAllocator) Allocator {
        return .{ .ptr = self, .vtable = &.{
            .alloc = alloc,
            .resize = Allocator.noResize,
            .remap = Allocator.noRemap,
            .free = free,
        } };
    }

    fn contains(self: *const TrackingAllocator, address: usize) bool {
        for (self.blocks.keys(), self.blocks.values()) |block, len| {
            if (address -% @intFromPtr(block) < len) return true;
        }
        return false;
    }

    fn alloc(ptr: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
        const self: *TrackingAllocator = @ptrCast(@alignCast(ptr));
        self.blocks.ensureUnusedCapacity(self.child, 1) catch return null;
        const block = self.child.rawAlloc(len, alignment, ra) orelse return null;
        self.blocks.putAssumeCapacityNoClobber(block, len);
        return block;
    }

    fn free(ptr: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ra: usize) void {
        const self: *TrackingAllocator = @ptrCast(@alignCast(ptr));
        std.debug.assert(self.blocks.swapRemove(memory.ptr));
        self.child.rawFree(memory, alignment, ra);
    }
};
