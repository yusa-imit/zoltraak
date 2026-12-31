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
        self.* = .{
            .storage = try Storage.init(allocator, testing.io, 6379, "127.0.0.1"),
            .pubsub = .init(allocator),
            .tx = .init(allocator),
            .registry = .init(allocator, testing.io),
            .client_id = 0,
        };
        try self.storage.config.setAtStart("enable-debug-command", "yes");
        self.client_id = try self.registry.registerClient("127.0.0.1:9999", 10, "127.0.0.1:6379");
        self.storage.pubsub_state = &self.pubsub;
    }

    pub fn deinit(self: *Session) void {
        self.registry.deinit();
        self.tx.deinit();
        self.pubsub.deinit();
        self.storage.deinit();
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
