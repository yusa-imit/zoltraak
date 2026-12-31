//! How much has gone over the connections of a server, for INFO.
//!
//! Whoever reads from a socket or writes to it counts that here, with the turn or without.

const std = @import("std");

const Atomic = std.atomic.Value;

pub const Traffic = struct {
    from_clients: Flow = .{},
    to_clients: Flow = .{},
    from_primary: Flow = .{},
    to_replicas: Flow = .{},

    /// CONFIG RESETSTAT.
    pub fn reset(self: *Traffic) void {
        inline for (comptime std.meta.fieldNames(Traffic)) |name| @field(self, name).reset();
    }
};

/// In a cache line of its own, as each is counted by other tasks.
pub const Flow = struct {
    bytes_count: Atomic(u64) align(std.atomic.cache_line) = .init(0),
    calls_count: Atomic(u64) = .init(0),

    pub fn add(self: *Flow, len: usize) void {
        _ = self.bytes_count.fetchAdd(len, .monotonic);
        _ = self.calls_count.fetchAdd(1, .monotonic);
    }

    pub fn bytes(self: *const Flow) u64 {
        return self.bytes_count.load(.monotonic);
    }

    /// How often something was read or written.
    pub fn calls(self: *const Flow) u64 {
        return self.calls_count.load(.monotonic);
    }

    fn reset(self: *Flow) void {
        self.bytes_count.store(0, .monotonic);
        self.calls_count.store(0, .monotonic);
    }
};
