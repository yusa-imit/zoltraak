//! What a server has done since its start, or since CONFIG RESETSTAT, for INFO and LATENCY.
//!
//! Whoever uses this has the turn.
//!
//! Allocation: what there is to say of each command, and the name of each error, when it comes up
//! first, with `gpa`.
//! What there is no memory for is not counted.

const std = @import("std");
const command_table = @import("../commands/command_table.zig");
const latency = @import("latency.zig");
const Rates = @import("rates.zig").Rates;

const Allocator = std.mem.Allocator;
const Command = command_table.Command;

pub const Statistics = struct {
    gpa: Allocator,
    connections_count: u64 = 0,
    /// Clients for which there was no room, or that need a password.
    refused_count: u64 = 0,
    commands_count: u64 = 0,
    /// How often a command has looked for a key that was there, or was not.
    hits_count: u64 = 0,
    misses_count: u64 = 0,
    evicted_count: u64 = 0,
    /// Since the start: others look whether there are more than when they have looked last.
    expired_count: u64 = 0,
    /// Those until the last `reset`.
    expired_before_count: u64 = 0,
    /// How many commands have answered with an error since the start, also in transactions and
    /// scripts.
    failed_count: u64 = 0,
    /// How many errors there were of each kind: the first word of an error is its name.
    errors: std.StringHashMapUnmanaged(u64) = .empty,
    /// By the numbers of the commands. Those that nobody has used have none.
    commands: [command_table.numbers_count]?*CommandUse = @splat(null),
    rates: Rates = .{},

    /// How often a command was used, and how long that took.
    pub const CommandUse = struct {
        calls: u64 = 0,
        usec: u64 = 0,
        /// Those that were refused before they ran.
        rejected_calls: u64 = 0,
        /// Those that ran and ended with an error.
        failed_calls: u64 = 0,
        times: latency.Histogram = .{},
    };

    pub fn deinit(self: *Statistics) void {
        self.reset();
        self.errors.deinit(self.gpa);
    }

    /// CONFIG RESETSTAT.
    pub fn reset(self: *Statistics) void {
        self.connections_count = 0;
        self.refused_count = 0;
        self.commands_count = 0;
        self.hits_count = 0;
        self.misses_count = 0;
        self.evicted_count = 0;
        self.expired_before_count = self.expired_count;
        var names = self.errors.keyIterator();
        while (names.next()) |name| self.gpa.free(name.*);
        self.errors.clearRetainingCapacity();
        for (&self.commands) |*use| {
            if (use.*) |known| self.gpa.destroy(known);
            use.* = null;
        }
        self.rates.reset();
    }

    pub fn countRead(self: *Statistics, has_key: bool) void {
        const count = if (has_key) &self.hits_count else &self.misses_count;
        count.* += 1;
    }

    /// A command has answered with that text as an error.
    pub fn countError(self: *Statistics, text: []const u8) void {
        const name = text[0 .. std.mem.findAny(u8, text, " \r\n") orelse text.len];
        self.addError(name) catch return;
    }

    fn addError(self: *Statistics, name: []const u8) Allocator.Error!void {
        if (self.errors.getPtr(name)) |count| {
            count.* += 1;
            return;
        }
        const kept = try self.gpa.dupe(u8, name);
        errdefer self.gpa.free(kept);
        try self.errors.putNoClobber(self.gpa, kept, 1);
    }

    pub fn countErrors(self: *const Statistics) u64 {
        var sum: u64 = 0;
        var counts = self.errors.valueIterator();
        while (counts.next()) |count| sum += count.*;
        return sum;
    }

    /// A command has run.
    pub fn countCommand(
        self: *Statistics,
        command: *const Command,
        usec: u64,
        has_failed: bool,
    ) void {
        self.commands_count += 1;
        self.failed_count += @intFromBool(has_failed);
        const use = self.useOf(command) catch return;
        use.calls += 1;
        use.usec += usec;
        use.times.add(usec);
        use.failed_calls += @intFromBool(has_failed);
    }

    /// A command was refused before it ran.
    pub fn countRefused(self: *Statistics, command: *const Command) void {
        const use = self.useOf(command) catch return;
        use.rejected_calls += 1;
    }

    fn useOf(self: *Statistics, command: *const Command) Allocator.Error!*CommandUse {
        const place = &self.commands[command.number];
        if (place.* == null) {
            const use = try self.gpa.create(CommandUse);
            use.* = .{};
            place.* = use;
        }
        return place.*.?;
    }
};

test "what comes up is counted until a reset" {
    var statistics: Statistics = .{ .gpa = std.testing.allocator };
    defer statistics.deinit();
    for ([_][]const u8{ "ERR a b\r\n", "ERR\r\n", "WRONGTYPE c\r\n" }) |text| {
        statistics.countError(text);
    }
    try std.testing.expectEqual(3, statistics.countErrors());
    try std.testing.expectEqual(2, statistics.errors.get("ERR").?);
    const get = command_table.find("get").?;
    statistics.countCommand(get, 10, false);
    statistics.countCommand(get, 20, true);
    statistics.countRefused(get);
    try std.testing.expectEqual(2, statistics.commands_count);
    const use = statistics.commands[get.number].?;
    try std.testing.expectEqual(2, use.calls);
    try std.testing.expectEqual(30, use.usec);
    try std.testing.expectEqual(1, use.failed_calls);
    try std.testing.expectEqual(1, use.rejected_calls);
    statistics.reset();
    try std.testing.expectEqual(0, statistics.commands_count);
    try std.testing.expectEqual(0, statistics.countErrors());
    try std.testing.expectEqual(null, statistics.commands[get.number]);
    // A follower of the primary compares this one with what it was before
    try std.testing.expectEqual(1, statistics.failed_count);
}
