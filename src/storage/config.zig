//! What the settings of the server are now. settings.zig says which there are.
//!
//! What a command needs each time that one runs is kept in fields as well. Whoever reads those has
//! the command turn, as CONFIG SET has.

const std = @import("std");
const eviction = @import("eviction.zig");
const notifications = @import("notifications.zig");
const settings = @import("settings.zig");
const OutputLimits = @import("../network/output_limits.zig").OutputLimits;
const ReplicasNeeded = @import("replication.zig").ReplicasNeeded;
const RewriteLimits = @import("aof.zig").RewriteLimits;
const SyncMode = @import("aof.zig").SyncMode;

const Allocator = std.mem.Allocator;
const assert = std.debug.assert;
const testing = std.testing;

/// The settings of SLOWLOG and LATENCY.
pub const TimeLimits = struct {
    /// From how many microseconds on a command is in the slow log. Null if none is.
    slow_us: ?u64 = 10_000,
    /// How many commands the slow log keeps.
    slow_len_max: u32 = 128,
    /// From how many milliseconds on LATENCY takes note. 0 if it never does.
    latency_ms: u32 = 0,
};

/// Whether another thread frees the memory of what has gone.
pub const FreesLater = struct {
    expired: bool = false,
    evicted: bool = false,
    replaced: bool = false,
};

pub const Config = struct {
    allocator: Allocator,
    io: std.Io,
    mutex: std.Io.Mutex = .init,
    /// One for each of `settings.all`. The texts belong to the config.
    values: [settings.all.len]settings.Value,

    /// What `notify-keyspace-events` says.
    notification_flags: u16 = 0,
    /// The settings about `maxmemory`.
    limits: eviction.Limits = .{},
    /// What `client-output-buffer-limit` says.
    output_limits: OutputLimits = .{},
    /// How many replicas there have to be for a command that writes.
    replicas_needed: ReplicasNeeded = .{},
    /// From when on a command takes long.
    time_limits: TimeLimits = .{},
    /// What `appendfsync` says.
    sync_mode: SyncMode = .everysec,
    /// When the log gets a new snapshot.
    rewrite_limits: RewriteLimits = .{},
    /// After how many seconds a client goes that does nothing. 0 stands for never.
    idle_max_s: u32 = 0,
    /// What `proto-max-bulk-len` says. Connections read it while others run commands.
    word_len_max: std.atomic.Value(u64) = .init(512 << 20),
    frees_later: FreesLater = .{},
    /// What `enable-debug-command` and `enable-module-command` say.
    debug_permission: settings.Permission = .no,
    module_permission: settings.Permission = .no,

    pub fn init(gpa: Allocator, io: std.Io, port: u16, bind: []const u8) !*Config {
        const config = try gpa.create(Config);
        errdefer gpa.destroy(config);
        config.* = .{ .allocator = gpa, .io = io, .values = undefined };
        var made_count: usize = 0;
        errdefer for (config.values[0..made_count]) |value| value.deinit(gpa);
        for (&settings.all, &config.values) |*setting, *value| {
            value.* = config.parse(setting, setting.default) catch |err| {
                std.debug.assert(err == error.OutOfMemory); // each default is a value
                return error.OutOfMemory;
            };
            made_count += 1;
        }
        for (&settings.all, config.values) |*setting, value| config.keep(setting.name, value);

        var port_buffer: [8]u8 = undefined;
        const port_text = std.fmt.bufPrint(&port_buffer, "{d}", .{port}) catch
            unreachable; // 5 digits at most
        try config.setAtStart("port", port_text);
        try config.setAtStart("bind", bind);
        var path_buffer: [std.Io.Dir.max_path_bytes]u8 = undefined;
        const path_len = std.process.currentPath(io, &path_buffer) catch 0;
        try config.setAtStart("dir", path_buffer[0..path_len]);
        return config;
    }

    pub fn deinit(self: *Config) void {
        for (self.values) |value| value.deinit(self.allocator);
        self.allocator.destroy(self);
    }

    fn placeOf(comptime name: []const u8) usize {
        return comptime settings.find(name) orelse @compileError("no setting " ++ name);
    }

    pub fn integer(self: *Config, comptime name: []const u8) i64 {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        return self.values[comptime placeOf(name)].number;
    }

    /// An integer that is not negative.
    pub fn count(self: *Config, comptime name: []const u8) u64 {
        return @intCast(self.integer(name));
    }

    pub fn isOn(self: *Config, comptime name: []const u8) bool {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        return self.values[comptime placeOf(name)].flag;
    }

    /// The value as CONFIG GET shows it, or null if there is no such setting. It belongs to the
    /// caller.
    pub fn text(self: *Config, gpa: Allocator, name: []const u8) !?[]const u8 {
        const place = settings.find(name) orelse return null;
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        var writer: std.Io.Writer.Allocating = .init(gpa);
        errdefer writer.deinit();
        self.values[place].write(&writer.writer) catch return error.OutOfMemory;
        return try writer.toOwnedSlice();
    }

    pub const Error = settings.Problem || error{ OutOfMemory, UnknownName };

    /// Change a setting as CONFIG SET does.
    pub fn set(self: *Config, name: []const u8, new_text: []const u8) Error!void {
        const place = settings.find(name) orelse return error.UnknownName;
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const value = try self.newValue(place, new_text);
        self.replace(place, value);
    }

    /// Whether `set` would take this value.
    pub fn check(self: *Config, name: []const u8, new_text: []const u8) Error!void {
        const place = settings.find(name) orelse return error.UnknownName;
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const value = try self.newValue(place, new_text);
        value.deinit(self.allocator);
    }

    /// Give a setting its value from the command line, also one that CONFIG SET cannot change.
    pub fn setAtStart(self: *Config, comptime name: []const u8, new_text: []const u8) !void {
        const place = comptime placeOf(name);
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        self.replace(place, try self.parse(&settings.all[place], new_text));
    }

    fn newValue(self: *Config, place: usize, new_text: []const u8) !settings.Value {
        const setting = &settings.all[place];
        if (setting.use == .at_start or setting.use == .immutable) return error.AtStart;
        const value = try self.parse(setting, new_text);
        errdefer value.deinit(self.allocator);
        if (setting.use == .fixed and !value.eql(self.values[place])) return error.Fixed;
        return value;
    }

    fn parse(self: *Config, setting: *const settings.Setting, new_text: []const u8) !settings.Value {
        if (setting.kind != .output_limits) {
            return settings.parse(self.allocator, setting.kind, new_text);
        }
        // It may leave out classes, which stay as they are now
        var limits = self.output_limits;
        try limits.change(new_text);
        return .{ .text = try std.fmt.allocPrint(self.allocator, "{f}", .{limits}) };
    }

    /// The value belongs to the config from now on.
    fn replace(self: *Config, place: usize, value: settings.Value) void {
        self.values[place].deinit(self.allocator);
        self.values[place] = value;
        self.keep(settings.all[place].name, value);
    }

    /// Settings that have a field too.
    const Kept = enum {
        appendfsync,
        @"auto-aof-rewrite-min-size",
        @"auto-aof-rewrite-percentage",
        @"client-output-buffer-limit",
        @"enable-debug-command",
        @"enable-module-command",
        @"latency-monitor-threshold",
        @"lazyfree-lazy-eviction",
        @"lazyfree-lazy-expire",
        @"lazyfree-lazy-server-del",
        @"lfu-decay-time",
        @"lfu-log-factor",
        maxmemory,
        @"maxmemory-eviction-tenacity",
        @"maxmemory-policy",
        @"maxmemory-samples",
        @"min-replicas-max-lag",
        @"min-replicas-to-write",
        @"notify-keyspace-events",
        @"proto-max-bulk-len",
        @"replica-ignore-maxmemory",
        @"slowlog-log-slower-than",
        @"slowlog-max-len",
        timeout,
    };

    fn keep(self: *Config, name: []const u8, value: settings.Value) void {
        const limits = &self.limits;
        const times = &self.time_limits;
        // `parse` has let only values through that fit
        switch (std.meta.stringToEnum(Kept, name) orelse return) {
            .appendfsync => self.sync_mode = std.meta.stringToEnum(SyncMode, value.text).?,
            .@"auto-aof-rewrite-min-size" => self.rewrite_limits.len_min = @intCast(value.number),
            .@"auto-aof-rewrite-percentage" => self.rewrite_limits.percentage = small(value),
            .@"client-output-buffer-limit" => self.output_limits.change(value.text) catch
                unreachable, // it comes from such limits
            .@"enable-debug-command" => self.debug_permission = permission(value),
            .@"enable-module-command" => self.module_permission = permission(value),
            .@"latency-monitor-threshold" => times.latency_ms = small(value),
            .@"lazyfree-lazy-eviction" => self.frees_later.evicted = value.flag,
            .@"lazyfree-lazy-expire" => self.frees_later.expired = value.flag,
            .@"lazyfree-lazy-server-del" => self.frees_later.replaced = value.flag,
            .@"lfu-decay-time" => limits.decay_minutes = small(value),
            .@"lfu-log-factor" => limits.log_factor = small(value),
            .maxmemory => limits.bytes_max = @intCast(value.number),
            .@"maxmemory-eviction-tenacity" => limits.tenacity = @intCast(value.number),
            .@"maxmemory-policy" => limits.policy = eviction.Policy.parse(value.text).?,
            .@"maxmemory-samples" => limits.samples_count = small(value),
            .@"min-replicas-max-lag" => self.replicas_needed.lag_max_s = small(value),
            .@"min-replicas-to-write" => self.replicas_needed.count = small(value),
            .@"notify-keyspace-events" => {
                self.notification_flags = notifications.parse(value.text).?.flags;
            },
            .@"proto-max-bulk-len" => self.word_len_max.store(@intCast(value.number), .monotonic),
            .@"replica-ignore-maxmemory" => limits.is_for_primary_only = value.flag,
            .@"slowlog-log-slower-than" => times.slow_us = std.math.cast(u64, value.number),
            .@"slowlog-max-len" => times.slow_len_max = small(value),
            .timeout => self.idle_max_s = small(value),
        }
    }

    fn permission(value: settings.Value) settings.Permission {
        return std.meta.stringToEnum(settings.Permission, value.text).?;
    }

    /// Nobody waits or counts so long that the greatest u32 is not enough.
    fn small(value: settings.Value) u32 {
        return std.math.lossyCast(u32, value.number);
    }
};

test "a server starts with the values that its fields say" {
    const config = try Config.init(testing.allocator, testing.io, 7000, "0.0.0.0");
    defer config.deinit();
    try testing.expectEqual(eviction.Limits{}, config.limits);
    try testing.expectEqual(OutputLimits{}, config.output_limits);
    try testing.expectEqual(ReplicasNeeded{}, config.replicas_needed);
    try testing.expectEqual(TimeLimits{}, config.time_limits);
    try testing.expectEqual(SyncMode.everysec, config.sync_mode);
    try testing.expectEqual(RewriteLimits{}, config.rewrite_limits);
    try testing.expectEqual(FreesLater{}, config.frees_later);
    try testing.expectEqual(7000, config.integer("port"));
    try expectText(config, "bind", "0.0.0.0");
    const limits = "normal 0 0 0 slave 268435456 67108864 60 pubsub 33554432 8388608 60";
    try expectText(config, "client-output-buffer-limit", limits);
}

test "a setting changes under both of its names" {
    const config = try Config.init(testing.allocator, testing.io, 6379, "127.0.0.1");
    defer config.deinit();
    try config.set("Min-Slaves-To-Write", "2");
    try expectText(config, "min-replicas-to-write", "2");
    try expectText(config, "min-slaves-to-write", "2");
    try testing.expectEqual(2, config.replicas_needed.count);
    try testing.expectEqual(2, config.count("min-replicas-to-write"));
    try config.set("notify-keyspace-events", "Kx");
    try expectText(config, "notify-keyspace-events", "xK");
    try testing.expectEqual(notifications.parse("Kx").?.flags, config.notification_flags);
    try config.set("client-output-buffer-limit", "pubsub 1 2 3");
    try config.set("client-output-buffer-limit", "normal 1mb 0 0");
    const limits = "normal 1048576 0 0 slave 268435456 67108864 60 pubsub 1 2 3";
    try expectText(config, "client-output-buffer-limit", limits);
    try config.set("lazyfree-lazy-expire", "yes");
    try testing.expect(config.frees_later.expired and config.isOn("lazyfree-lazy-expire"));
}

test "what cannot change stays" {
    const config = try Config.init(testing.allocator, testing.io, 6379, "127.0.0.1");
    defer config.deinit();
    try testing.expectError(error.UnknownName, config.set("nosuch", "1"));
    try testing.expectError(error.AtStart, config.set("port", "6379"));
    try testing.expectError(error.Fixed, config.set("appendonly", "no"));
    try testing.expectError(error.Fixed, config.set("save", "60 1"));
    try testing.expectError(error.Fixed, config.check("maxmemory-clients", "1gb"));
    try testing.expectError(error.WrongCount, config.set("client-output-buffer-limit", "normal 1"));
    // A client that asks for what is so already gets it
    try config.set("appendonly", "yes");
    try config.set("save", "");
    try config.set("client-query-buffer-limit", "1073741824");
    try expectText(config, "appendonly", "yes");
    try expectText(config, "maxmemory-clients", "0");
    try testing.expectEqual(null, try config.text(testing.allocator, "nosuch"));
    try config.setAtStart("aclfile", "a.acl");
    try expectText(config, "aclfile", "a.acl");
}

fn expectText(config: *Config, name: []const u8, expected: []const u8) !void {
    const actual = (try config.text(testing.allocator, name)).?;
    defer testing.allocator.free(actual);
    try testing.expectEqualStrings(expected, actual);
}
