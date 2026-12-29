//! Databases without a server, for tests of what comes out of a file.

const std = @import("std");
const testing = std.testing;
const zoltraak = @import("zoltraak");

const Persistence = zoltraak.persistence.Persistence;
const ServerState = zoltraak.server_state.ServerState;
const Storage = zoltraak.storage.Storage;

/// The databases of a server that takes no clients.
pub const Databases = struct {
    server: *ServerState,
    all: [10]Storage,

    /// `self` must stay where it is.
    pub fn init(self: *Databases) !void {
        self.server = try ServerState.create(testing.allocator, testing.io, 6379, "127.0.0.1");
        for (&self.all, 0..) |*storage, index| try storage.initInPlace(self.server, @intCast(index));
    }

    pub fn deinit(self: *Databases) void {
        for (&self.all) |*storage| storage.deinitInPlace();
        self.server.destroy();
    }

    pub fn clear(self: *Databases) !void {
        for (&self.all) |*storage| storage.destroyAll(.now);
        try Persistence.clearLibraries(&self.all);
    }
};
