//! Runs commands as a server does for its clients, but without the network.

const std = @import("std");
const testing = std.testing;
const zoltraak = @import("zoltraak");

const Allocator = std.mem.Allocator;
const Storage = zoltraak.storage.Storage;

/// The server state that outlives a command.
pub const Session = struct {
    storage: *Storage,
    pubsub: zoltraak.pubsub.PubSub,
    tx: zoltraak.transactions_commands.TxState,
    registry: zoltraak.ClientRegistry,
    client_id: u64,
    aof: ?*zoltraak.aof.Aof = null,

    pub fn init(self: *Session, allocator: Allocator) !void {
        const storage = try Storage.init(allocator, testing.io, 6379, "127.0.0.1");
        errdefer storage.deinit();
        try self.begin(storage, allocator);
        try storage.config.setAtStart("enable-debug-command", "yes");
    }

    fn begin(self: *Session, storage: *Storage, allocator: Allocator) !void {
        self.* = .{
            .storage = storage,
            .pubsub = .init(allocator),
            .tx = .init(allocator),
            .registry = .init(allocator, testing.io),
            .client_id = 0,
        };
        self.client_id = try self.registry.registerClient("127.0.0.1:9999", 10, "127.0.0.1:6379");
        self.storage.pubsub_state = &self.pubsub;
    }

    pub fn deinit(self: *Session) void {
        self.end();
        self.storage.deinit();
    }

    fn end(self: *Session) void {
        self.storage.pubsub_state = null;
        self.registry.deinit();
        self.tx.deinit();
        self.pubsub.deinit();
    }

    pub fn execute(self: *Session, arena: Allocator, words: []const []const u8) ![]const u8 {
        const session: zoltraak.dispatch.Session = .{
            .databases = @as([*]Storage, @ptrCast(self.storage))[0..1],
            .client_registry = &self.registry,
            .pubsub = &self.pubsub,
            .client_id = self.client_id,
            .tx = &self.tx,
            .aof = self.aof,
        };
        return session.run(arena, self.storage, words);
    }
};

/// The words of a command, which have single spaces between them.
pub fn wordsOf(arena: Allocator, line: []const u8) Allocator.Error![]const []const u8 {
    var words: std.ArrayList([]const u8) = .empty;
    var it = std.mem.splitScalar(u8, line, ' ');
    while (it.next()) |word| try words.append(arena, word);
    return words.items;
}

/// Run commands such as `RPUSH list a b` on a database that has no server.
pub fn fill(storage: *Storage, lines: []const []const u8) !void {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var session: Session = undefined;
    try session.begin(storage, testing.allocator);
    defer session.end();
    for (lines) |line| {
        const reply = try session.execute(arena, try wordsOf(arena, line));
        try testing.expect(reply[0] != '-');
    }
}

pub fn textOf(storage: *Storage, key: []const u8) !?[]const u8 {
    const string = try storage.find(key, .string) orelse return null;
    return string.bytes();
}
