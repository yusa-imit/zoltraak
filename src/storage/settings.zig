//! The settings of Redis 7.0: what values each can have, and whether this server has a choice. Two
//! are from 7.2, as OBJECT ENCODING knows small sets as that version does. Those that begin with
//! `raft-` are of this server alone: see `group.zig`.
//!
//! CONFIG GET shows all of them, so that a client finds what it looks for. CONFIG SET changes only
//! those in `live`, and the server can be started with those and the ones in `at_start`. The others
//! say what the server does, and to set another value is an error instead of a promise that nobody
//! keeps.

const std = @import("std");
const eviction = @import("eviction.zig");
const OutputLimits = @import("../network/output_limits.zig").OutputLimits;
const notifications = @import("notifications.zig");
const numbers = @import("../utils/numbers.zig");
const SyncMode = @import("aof.zig").SyncMode;

const Allocator = std.mem.Allocator;
const assert = std.debug.assert;
const testing = std.testing;

pub const Kind = union(enum) {
    flag,
    /// The least and the greatest.
    number: [2]i64,
    /// The least and the greatest number of bytes. The text may have a unit, as in 64mb.
    size: [2]i64,
    choice: []const []const u8,
    /// Classes of events, a letter for each.
    events,
    /// See output_limits.zig. The text may leave out classes that stay as they are.
    output_limits,
    /// A host and a port, or an empty text.
    address,
    /// Of a file, as for `chmod`. 0 stands for those that the system chooses.
    permissions,
    text,
};

pub const Use = enum {
    /// CONFIG SET changes it.
    live,
    /// It is as it was when the server started, in Redis too.
    at_start,
    /// The same, but this server cannot be started with another value.
    immutable,
    /// Redis has a choice here, and this server has none.
    fixed,

    pub fn isChosen(self: Use) bool {
        return self == .live or self == .at_start;
    }
};

pub const Setting = struct {
    name: []const u8,
    /// Another name for the same, or an empty text.
    old_name: []const u8,
    kind: Kind,
    default: []const u8,
    use: Use,
};

pub const Value = union(enum) {
    flag: bool,
    number: i64,
    text: []const u8,

    pub fn write(self: Value, writer: *std.Io.Writer) !void {
        switch (self) {
            .flag => |is_on| try writer.writeAll(if (is_on) "yes" else "no"),
            .number => |number| try writer.print("{d}", .{number}),
            .text => |text| try writer.writeAll(text),
        }
    }

    /// Both are values of the same setting.
    pub fn eql(self: Value, other: Value) bool {
        return switch (self) {
            .flag => |is_on| is_on == other.flag,
            .number => |number| number == other.number,
            .text => |text| std.mem.eql(u8, text, other.text),
        };
    }

    pub fn deinit(self: Value, gpa: Allocator) void {
        if (self == .text) gpa.free(self.text);
    }
};

pub const Problem = error{
    NoFlag,
    NoNumber,
    OutOfRange,
    NoSize,
    NoChoice,
    NoEvent,
    WrongCount,
    UnknownClass,
    InvalidLimit,
    NoAddress,
    NoPermissions,
    AtStart,
    Fixed,
};

const Entry = struct { []const u8, Kind, []const u8 };

const count: Kind = .{ .number = .{ 0, std.math.maxInt(i64) } };
const count_32: Kind = .{ .number = .{ 0, std.math.maxInt(i32) } };
const any_32: Kind = .{ .number = .{ std.math.minInt(i32), std.math.maxInt(i32) } };
const from_one: Kind = .{ .number = .{ 1, std.math.maxInt(i32) } };
const percent: Kind = .{ .number = .{ 0, 100 } };
const port: Kind = .{ .number = .{ 0, std.math.maxInt(u16) } };
const size: Kind = .{ .size = .{ 0, std.math.maxInt(i64) } };

fn choiceOf(comptime Choice: type) Kind {
    return .{ .choice = std.meta.fieldNames(Choice) };
}

/// Who may run a command that can do harm: nobody, all, or those on the same machine.
pub const Permission = enum { no, yes, local };

const live = [_]Entry{
    .{ "acl-pubsub-default", .{ .choice = &.{ "allchannels", "resetchannels" } }, "resetchannels" },
    .{ "acllog-max-len", count, "128" },
    .{ "appendfsync", choiceOf(SyncMode), "everysec" },
    .{ "auto-aof-rewrite-min-size", size, "64mb" },
    .{ "auto-aof-rewrite-percentage", count_32, "100" },
    .{ "busy-reply-threshold", count, "5000" },
    .{ "client-output-buffer-limit", .output_limits, "" },
    .{ "hash-max-listpack-entries", count, "512" },
    .{ "hash-max-listpack-value", size, "64" },
    .{ "latency-monitor-threshold", count, "0" },
    .{ "lazyfree-lazy-eviction", .flag, "no" },
    .{ "lazyfree-lazy-expire", .flag, "no" },
    .{ "lazyfree-lazy-server-del", .flag, "no" },
    .{ "lazyfree-lazy-user-del", .flag, "no" },
    .{ "lazyfree-lazy-user-flush", .flag, "no" },
    .{ "lfu-decay-time", count_32, "1" },
    .{ "lfu-log-factor", count_32, "10" },
    .{ "list-max-listpack-size", any_32, "-2" },
    .{ "masterauth", .text, "" },
    .{ "masteruser", .text, "" },
    .{ "maxclients", .{ .number = .{ 1, std.math.maxInt(u32) } }, "10000" },
    .{ "maxmemory", size, "0" },
    .{ "maxmemory-eviction-tenacity", percent, "10" },
    .{ "maxmemory-policy", choiceOf(eviction.Policy), "noeviction" },
    .{ "maxmemory-samples", from_one, "5" },
    .{ "min-replicas-max-lag", count_32, "10" },
    .{ "min-replicas-to-write", count_32, "0" },
    .{ "notify-keyspace-events", .events, "" },
    .{ "protected-mode", .flag, "yes" },
    .{ "proto-max-bulk-len", .{ .size = .{ 1 << 20, 512 << 20 } }, "512mb" },
    .{ "repl-backlog-size", .{ .size = .{ 1, std.math.maxInt(i64) } }, "1mb" },
    .{ "repl-backlog-ttl", count, "3600" },
    .{ "repl-ping-replica-period", from_one, "10" },
    .{ "repl-timeout", from_one, "60" },
    .{ "replica-announce-ip", .text, "" },
    .{ "replica-announce-port", port, "0" },
    .{ "replica-announced", .flag, "yes" },
    .{ "replica-priority", count_32, "100" },
    .{ "replica-ignore-maxmemory", .flag, "yes" },
    .{ "requirepass", .text, "" },
    .{ "set-max-intset-entries", count, "512" },
    .{ "set-max-listpack-entries", count, "128" },
    .{ "set-max-listpack-value", size, "64" },
    .{ "slowlog-log-slower-than", .{ .number = .{ -1, std.math.maxInt(i64) } }, "10000" },
    .{ "slowlog-max-len", count, "128" },
    .{ "tcp-keepalive", count_32, "300" },
    .{ "timeout", count_32, "0" },
    .{ "tracking-table-max-keys", count, "1000000" },
    .{ "zset-max-listpack-entries", count, "128" },
    .{ "zset-max-listpack-value", size, "64" },
};

const at_start = [_]Entry{
    .{ "aclfile", .text, "" },
    .{ "bind", .text, "127.0.0.1" },
    .{ "cluster-enabled", .flag, "no" },
    .{ "dir", .text, "" },
    .{ "enable-debug-command", choiceOf(Permission), "no" },
    .{ "port", port, "6379" },
    .{ "raft-id", count_32, "0" },
    .{ "raft-log-size", .{ .size = .{ 16 << 20, std.math.maxInt(i64) } }, "128mb" },
    .{ "raft-name", .text, "zoltraak" },
    .{ "raft-nodes", .text, "" },
    .{ "raft-timeout", .{ .number = .{ 100, 60_000 } }, "1000" },
    .{ "replicaof", .address, "" },
    .{ "tcp-backlog", count_32, "511" },
    .{ "unixsocket", .text, "" },
    .{ "unixsocketperm", .permissions, "0" },
};

const immutable = [_]Entry{
    .{ "always-show-logo", .flag, "no" },
    .{ "aof_rewrite_cpulist", .text, "" },
    .{ "appenddirname", .text, "appendonlydir" },
    .{ "appendfilename", .text, "appendonly.aof" },
    .{ "bgsave_cpulist", .text, "" },
    .{ "bio_cpulist", .text, "" },
    .{ "cluster-config-file", .text, "nodes.conf" },
    .{ "cluster-port", port, "0" },
    .{ "daemonize", .flag, "no" },
    .{ "databases", from_one, "16" },
    .{ "dbfilename", .text, "dump.rdb" },
    .{ "disable-thp", .flag, "no" },
    .{ "enable-module-command", choiceOf(Permission), "no" },
    .{ "enable-protected-configs", choiceOf(Permission), "no" },
    .{ "io-threads", from_one, "1" },
    .{ "io-threads-do-reads", .flag, "no" },
    .{ "logfile", .text, "" },
    .{ "pidfile", .text, "" },
    .{ "rdbchecksum", .flag, "yes" },
    .{ "server_cpulist", .text, "" },
    .{ "set-proc-title", .flag, "no" },
    .{ "socket-mark-id", count, "0" },
    .{ "supervised", .text, "no" },
    .{ "syslog-enabled", .flag, "no" },
    .{ "syslog-facility", .text, "local0" },
    .{ "syslog-ident", .text, "redis" },
};

const fixed = [_]Entry{
    .{ "active-defrag-cycle-max", percent, "25" },
    .{ "active-defrag-cycle-min", percent, "1" },
    .{ "active-defrag-ignore-bytes", size, "100mb" },
    .{ "active-defrag-max-scan-fields", count, "1000" },
    .{ "active-defrag-threshold-lower", count, "10" },
    .{ "active-defrag-threshold-upper", count, "100" },
    .{ "active-expire-effort", count, "1" },
    .{ "activedefrag", .flag, "no" },
    .{ "activerehashing", .flag, "no" },
    .{ "aof-disable-auto-gc", .flag, "no" },
    .{ "aof-load-truncated", .flag, "yes" },
    .{ "aof-rewrite-incremental-fsync", .flag, "no" },
    .{ "aof-timestamp-enabled", .flag, "yes" },
    .{ "aof-use-rdb-preamble", .flag, "yes" },
    .{ "appendonly", .flag, "yes" },
    .{ "bind-source-addr", .text, "" },
    .{ "client-query-buffer-limit", size, "1gb" },
    .{ "cluster-allow-pubsubshard-when-down", .flag, "yes" },
    .{ "cluster-allow-reads-when-down", .flag, "no" },
    .{ "cluster-allow-replica-migration", .flag, "yes" },
    .{ "cluster-announce-bus-port", port, "0" },
    .{ "cluster-announce-hostname", .text, "" },
    .{ "cluster-announce-ip", .text, "" },
    .{ "cluster-announce-port", port, "0" },
    .{ "cluster-announce-tls-port", port, "0" },
    .{ "cluster-link-sendbuf-limit", size, "0" },
    .{ "cluster-migration-barrier", count_32, "1" },
    .{ "cluster-node-timeout", count, "15000" },
    .{ "cluster-preferred-endpoint-type", .text, "ip" },
    .{ "cluster-replica-no-failover", .flag, "no" },
    .{ "cluster-replica-validity-factor", count_32, "10" },
    .{ "cluster-require-full-coverage", .flag, "yes" },
    .{ "crash-log-enabled", .flag, "no" },
    .{ "crash-memcheck-enabled", .flag, "no" },
    .{ "dynamic-hz", .flag, "no" },
    .{ "hll-sparse-max-bytes", size, "3000" },
    .{ "hz", count_32, "10" },
    .{ "ignore-warnings", .text, "" },
    .{ "jemalloc-bg-thread", .flag, "no" },
    .{ "latency-tracking", .flag, "yes" },
    .{ "latency-tracking-info-percentiles", .text, "50 99 99.9" },
    .{ "list-compress-depth", count_32, "0" },
    .{ "loglevel", .text, "notice" },
    .{ "maxmemory-clients", size, "0" },
    .{ "no-appendfsync-on-rewrite", .flag, "no" },
    .{ "oom-score-adj", .text, "no" },
    .{ "oom-score-adj-values", .text, "0 200 800" },
    .{ "proc-title-template", .text, "{title} {listen-addr} {server-mode}" },
    .{ "propagation-error-behavior", .text, "ignore" },
    .{ "rdb-del-sync-files", .flag, "no" },
    .{ "rdb-save-incremental-fsync", .flag, "no" },
    .{ "rdbcompression", .flag, "no" },
    .{ "repl-disable-tcp-nodelay", .flag, "no" },
    .{ "repl-diskless-load", .text, "swapdb" },
    .{ "repl-diskless-sync", .flag, "yes" },
    .{ "repl-diskless-sync-delay", count_32, "0" },
    .{ "repl-diskless-sync-max-replicas", count_32, "0" },
    .{ "replica-ignore-disk-write-errors", .flag, "no" },
    .{ "replica-lazy-flush", .flag, "no" },
    .{ "replica-read-only", .flag, "yes" },
    .{ "replica-serve-stale-data", .flag, "yes" },
    .{ "sanitize-dump-payload", .text, "yes" },
    .{ "save", .text, "" },
    .{ "shutdown-on-sigint", .text, "default" },
    .{ "shutdown-on-sigterm", .text, "default" },
    .{ "shutdown-timeout", count_32, "0" },
    .{ "stop-writes-on-bgsave-error", .flag, "no" },
    .{ "stream-node-max-bytes", size, "4096" },
    .{ "stream-node-max-entries", count, "1" },
    .{ "tls-auth-clients", .text, "yes" },
    .{ "tls-ca-cert-dir", .text, "" },
    .{ "tls-ca-cert-file", .text, "" },
    .{ "tls-cert-file", .text, "" },
    .{ "tls-ciphers", .text, "" },
    .{ "tls-ciphersuites", .text, "" },
    .{ "tls-client-cert-file", .text, "" },
    .{ "tls-client-key-file", .text, "" },
    .{ "tls-client-key-file-pass", .text, "" },
    .{ "tls-cluster", .flag, "no" },
    .{ "tls-dh-params-file", .text, "" },
    .{ "tls-key-file", .text, "" },
    .{ "tls-key-file-pass", .text, "" },
    .{ "tls-port", port, "0" },
    .{ "tls-prefer-server-ciphers", .flag, "no" },
    .{ "tls-protocols", .text, "" },
    .{ "tls-replication", .flag, "no" },
    .{ "tls-session-cache-size", count_32, "20480" },
    .{ "tls-session-cache-timeout", count_32, "300" },
    .{ "tls-session-caching", .flag, "yes" },
};

const old_names = [_][2][]const u8{
    .{ "busy-reply-threshold", "lua-time-limit" },
    .{ "cluster-replica-no-failover", "cluster-slave-no-failover" },
    .{ "cluster-replica-validity-factor", "cluster-slave-validity-factor" },
    .{ "hash-max-listpack-entries", "hash-max-ziplist-entries" },
    .{ "hash-max-listpack-value", "hash-max-ziplist-value" },
    .{ "list-max-listpack-size", "list-max-ziplist-size" },
    .{ "min-replicas-max-lag", "min-slaves-max-lag" },
    .{ "min-replicas-to-write", "min-slaves-to-write" },
    .{ "repl-ping-replica-period", "repl-ping-slave-period" },
    .{ "replica-announce-ip", "slave-announce-ip" },
    .{ "replica-announce-port", "slave-announce-port" },
    .{ "replica-ignore-maxmemory", "slave-ignore-maxmemory" },
    .{ "replica-lazy-flush", "slave-lazy-flush" },
    .{ "replica-priority", "slave-priority" },
    .{ "replica-read-only", "slave-read-only" },
    .{ "replica-serve-stale-data", "slave-serve-stale-data" },
    .{ "replicaof", "slaveof" },
    .{ "zset-max-listpack-entries", "zset-max-ziplist-entries" },
    .{ "zset-max-listpack-value", "zset-max-ziplist-value" },
};

pub const all = blk: {
    @setEvalBranchQuota(20_000);
    var settings: [live.len + at_start.len + immutable.len + fixed.len]Setting = undefined;
    var len = 0;
    for (
        .{ live, at_start, immutable, fixed },
        .{ Use.live, Use.at_start, Use.immutable, Use.fixed },
    ) |entries, use| {
        for (entries) |entry| {
            const name, const kind, const default = entry;
            settings[len] = .{
                .name = name,
                .old_name = oldNameOf(name),
                .kind = kind,
                .default = default,
                .use = use,
            };
            len += 1;
        }
    }
    assert(len == settings.len);
    break :blk settings;
};

fn oldNameOf(name: []const u8) []const u8 {
    for (old_names) |names| if (std.mem.eql(u8, names[0], name)) return names[1];
    return "";
}

const places = blk: {
    @setEvalBranchQuota(20_000);
    var pairs: [all.len + old_names.len]struct { []const u8, usize } = undefined;
    var len = 0;
    for (all, 0..) |setting, index| for ([_][]const u8{ setting.name, setting.old_name }) |name| {
        if (name.len == 0) continue;
        pairs[len] = .{ name, index };
        len += 1;
    };
    assert(len == pairs.len);
    break :blk std.StaticStringMapWithEql(
        usize,
        std.static_string_map.eqlAsciiIgnoreCase,
    ).initComptime(pairs);
};

/// The place of a setting in `all`. The name may be the older one, in any case.
pub fn find(name: []const u8) ?usize {
    return places.get(name);
}

/// The value that a text stands for. It belongs to whoever has `gpa`.
pub fn parse(gpa: Allocator, kind: Kind, text: []const u8) (Problem || error{OutOfMemory})!Value {
    switch (kind) {
        .flag => {
            if (std.ascii.eqlIgnoreCase(text, "yes")) return .{ .flag = true };
            if (std.ascii.eqlIgnoreCase(text, "no")) return .{ .flag = false };
            return error.NoFlag;
        },
        .number => |range| {
            const number = numbers.parseInt(i64, text) catch return error.NoNumber;
            if (number < range[0] or number > range[1]) return error.OutOfRange;
            return .{ .number = number };
        },
        .size => |range| {
            const bytes_count = if (text.len == 0) 0 else numbers.parseSize(text) catch
                return error.NoSize;
            if (bytes_count < range[0] or bytes_count > range[1]) return error.OutOfRange;
            return .{ .number = bytes_count };
        },
        .choice => |choices| for (choices) |choice| {
            if (std.ascii.eqlIgnoreCase(text, choice)) {
                return .{ .text = try gpa.dupe(u8, choice) };
            }
        } else return error.NoChoice,
        .events => {
            const flags = notifications.parse(text) orelse return error.NoEvent;
            return .{ .text = try std.fmt.allocPrint(gpa, "{f}", .{flags}) };
        },
        .output_limits => {
            var limits: OutputLimits = .{};
            try limits.change(text);
            return .{ .text = try std.fmt.allocPrint(gpa, "{f}", .{limits}) };
        },
        .address => {
            if (text.len == 0) return .{ .text = "" };
            const address = Address.parse(text) orelse return error.NoAddress;
            return .{ .text = try std.fmt.allocPrint(gpa, "{f}", .{address}) };
        },
        .permissions => {
            const bits = std.fmt.parseInt(u9, text, 8) catch return error.NoPermissions;
            return .{ .text = try std.fmt.allocPrint(gpa, "{o}", .{bits}) };
        },
        .text => return .{ .text = try gpa.dupe(u8, text) },
    }
}

pub const Address = struct {
    host: []const u8,
    port: u16,

    /// `host port` as in Redis, or `host:port`.
    pub fn parse(text: []const u8) ?Address {
        const place = std.mem.findScalarLast(u8, text, ' ') orelse
            std.mem.findScalarLast(u8, text, ':') orelse return null;
        const host = std.mem.trim(u8, text[0..place], " ");
        const port_number = numbers.parseInt(u16, text[place + 1 ..]) catch return null;
        if (host.len == 0 or port_number == 0) return null;
        return .{ .host = host, .port = port_number };
    }

    pub fn format(self: Address, writer: *std.Io.Writer) !void {
        try writer.print("{s} {d}", .{ self.host, self.port });
    }
};

/// Whether the server can be started with this value.
pub fn checkAtStart(gpa: Allocator, setting: *const Setting, text: []const u8) !void {
    const value = try parse(gpa, setting.kind, text);
    defer value.deinit(gpa);
    if (setting.use.isChosen()) return;
    if (!try areSame(gpa, setting, text, setting.default)) return error.Fixed;
}

/// Whether two texts are the same value of a setting, such as 1kb and 1024.
pub fn areSame(gpa: Allocator, setting: *const Setting, a: []const u8, b: []const u8) !bool {
    const a_value = try parse(gpa, setting.kind, a);
    defer a_value.deinit(gpa);
    const b_value = try parse(gpa, setting.kind, b);
    defer b_value.deinit(gpa);
    return a_value.eql(b_value);
}

/// Say what is wrong, in the words of Redis where it has some.
pub fn explain(setting: *const Setting, problem: Problem, writer: *std.Io.Writer) !void {
    switch (problem) {
        error.NoFlag => try writer.writeAll("argument must be 'yes' or 'no'"),
        error.NoNumber => try writer.writeAll("argument couldn't be parsed into an integer"),
        error.OutOfRange => {
            const range = switch (setting.kind) {
                .number, .size => |range| range,
                .flag, .choice, .events, .output_limits => unreachable, // no range
                .address, .permissions, .text => unreachable, // no range
            };
            try writer.print("argument must be between {d} and {d} inclusive", .{
                range[0], range[1],
            });
        },
        error.NoSize => try writer.writeAll("argument must be a memory value"),
        error.NoChoice => {
            try writer.writeAll("argument(s) must be one of the following: ");
            for (setting.kind.choice, 0..) |choice, i| {
                if (i > 0) try writer.writeAll(", ");
                try writer.writeAll(choice);
            }
        },
        error.NoEvent => try writer.writeAll(
            "Invalid event class character. Use 'Ag$lshzxeKEtmdn'.",
        ),
        error.WrongCount => try writer.writeAll(
            "Wrong number of arguments in buffer limit configuration.",
        ),
        error.UnknownClass => try writer.writeAll(
            "Invalid client class specified in buffer limit configuration.",
        ),
        error.InvalidLimit => try writer.writeAll(
            "Error in hard, soft or soft_seconds setting in buffer limit configuration.",
        ),
        error.NoAddress => try writer.writeAll("argument must be a host and a port"),
        error.NoPermissions => try writer.writeAll("argument must be permissions such as 770"),
        error.AtStart => try writer.writeAll("can't set immutable config"),
        error.Fixed => try writer.print(
            "it is always '{s}' in this server, which has nothing to choose there",
            .{setting.default},
        ),
    }
}

test "each setting has a default that it takes, and every name leads to it" {
    var seen: std.StringHashMapUnmanaged(void) = .empty;
    defer seen.deinit(testing.allocator);
    for (&all, 0..) |*setting, index| {
        const value = try parse(testing.allocator, setting.kind, setting.default);
        value.deinit(testing.allocator);
        for ([_][]const u8{ setting.name, setting.old_name }) |name| {
            if (name.len == 0) continue;
            try testing.expectEqual(index, find(name));
            const entry = try seen.getOrPut(testing.allocator, name);
            try testing.expect(!entry.found_existing);
        }
    }
    try testing.expectEqual(find("maxmemory"), find("MaxMemory"));
    try testing.expectEqual(null, find("maxmemory-"));
    try testing.expectEqual(null, find(""));
}

test "a text is a value of its kind or a problem" {
    const cases = [_]struct { []const u8, []const u8, []const u8 }{
        .{ "timeout", "0", "0" },
        .{ "timeout", "2147483647", "2147483647" },
        .{ "timeout", "2147483648", "argument must be between 0 and 2147483647 inclusive" },
        .{ "timeout", "", "argument couldn't be parsed into an integer" },
        .{ "timeout", " 1", "argument couldn't be parsed into an integer" },
        .{ "slowlog-log-slower-than", "-1", "-1" },
        .{ "unixsocketperm", "0770", "770" },
        .{ "unixsocketperm", "780", "argument must be permissions such as 770" },
        .{ "maxmemory", "1kb", "1024" },
        .{ "maxmemory", "", "0" },
        .{ "maxmemory", "-1", "argument must be a memory value" },
        .{ "proto-max-bulk-len", "1mb", "1048576" },
        .{
            "proto-max-bulk-len",
            "1",
            "argument must be between 1048576 and 536870912 inclusive",
        },
        .{ "lazyfree-lazy-expire", "YES", "yes" },
        .{ "lazyfree-lazy-expire", "1", "argument must be 'yes' or 'no'" },
        .{ "appendfsync", "Always", "always" },
        .{ "appendfsync", "x", "argument(s) must be one of the following: everysec, always, no" },
        .{ "notify-keyspace-events", "KgE", "gKE" },
        .{
            "notify-keyspace-events",
            "KQ",
            "Invalid event class character. Use 'Ag$lshzxeKEtmdn'.",
        },
        .{ "requirepass", "a b", "a b" },
    };
    for (cases) |case| {
        const name, const text, const expected = case;
        var writer: std.Io.Writer.Allocating = .init(testing.allocator);
        defer writer.deinit();
        const setting = &all[find(name).?];
        if (parse(testing.allocator, setting.kind, text)) |value| {
            defer value.deinit(testing.allocator);
            try value.write(&writer.writer);
        } else |problem| switch (problem) {
            error.OutOfMemory => return error.OutOfMemory,
            else => |known| try explain(setting, known, &writer.writer),
        }
        try testing.expectEqualStrings(expected, writer.written());
    }
}
