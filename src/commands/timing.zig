//! What the server keeps of each command that has run: how often and how long (INFO commandstats),
//! and which took long (SLOWLOG, LATENCY).
//!
//! Whoever runs a command, for a client, EXEC or a script, calls `note` after it.

const std = @import("std");
const clock = @import("../utils/clock.zig");
const command_table = @import("command_table.zig");
const latency = @import("../storage/latency.zig");
const numbers = @import("../utils/numbers.zig");
const scripting = @import("scripting.zig");
const Call = @import("call.zig").Call;
const ClientRegistry = @import("../storage/clients.zig").ClientRegistry;
const Command = @import("call.zig").Command;
const Storage = @import("../storage/memory.zig").Storage;
const TxState = @import("transactions.zig").TxState;

const Allocator = std.mem.Allocator;
const testing = std.testing;

pub const commands = [_]struct { []const u8, Command }{
    .{ "SLOWLOG", slowlog },
    .{ "LATENCY", latencyCommand },
};

/// Who has sent a command. Null if a script has.
pub const Source = ?struct { registry: *ClientRegistry, client_id: u64 };

pub const Outcome = struct {
    /// Whether the command ran at all, and was not refused before.
    has_run: bool,
    /// Null if it has not answered with one.
    error_text: ?[]const u8,
    /// Whether that was noted before, for another command.
    is_counted: bool = false,
    elapsed_us: u64,

    /// That of the last command of `tx`.
    pub fn init(tx: *const TxState, reply: []const u8, elapsed_us: i64) Outcome {
        return .{
            .has_run = tx.has_run,
            .error_text = std.mem.cutPrefix(u8, reply, "-"),
            .is_counted = tx.has_counted_error,
            .elapsed_us = @intCast(@max(0, elapsed_us)),
        };
    }
};

/// Keep what there is to keep of a command, of which the table has `command`. One that waits in a
/// MULTI block has not run yet.
pub fn note(
    storage: *Storage,
    source: Source,
    command: ?*const command_table.Command,
    words: []const []const u8,
    outcome: Outcome,
) void {
    const statistics = &storage.server.statistics;
    const has_failed = outcome.error_text != null;
    if (outcome.error_text) |text| if (!outcome.is_counted) statistics.countError(text);
    const info = command orelse return;
    if (!outcome.has_run) {
        if (has_failed) statistics.countRefused(info.name);
        return;
    }
    statistics.countCommand(info.name, outcome.elapsed_us, has_failed);

    const limits = &storage.config.time_limits;
    if (limits.latency_ms > 0) {
        const event: latency.Event = if (info.hasFlag("fast")) .@"fast-command" else .command;
        const now_s = clock.unix_s(storage.io);
        const monitor = &storage.server.latency_monitor;
        monitor.note(event, now_s, outcome.elapsed_us, limits.latency_ms);
    }
    const slow_us = limits.slow_us orelse return;
    if (outcome.elapsed_us < slow_us or info.hasFlag("skip_slowlog")) return;
    addSlow(storage, source, info, words, outcome.elapsed_us) catch
        std.log.warn("No memory to keep a slow command", .{});
}

fn addSlow(
    storage: *Storage,
    source: Source,
    info: *const command_table.Command,
    words: []const []const u8,
    elapsed_us: u64,
) !void {
    var arena_state: std.heap.ArenaAllocator = .init(storage.server.gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const log = &storage.server.slowlog;
    const len_max = storage.config.time_limits.slow_len_max;
    const now_s = clock.unix_s(storage.io);
    const kept = try hideSecrets(arena, info, words);
    if (source) |client| {
        return log.add(len_max, now_s, elapsed_us, kept, .{
            .addr = try client.registry.addressOf(arena, client.client_id),
            .name = try client.registry.nameOf(arena, client.client_id),
        });
    }
    return log.add(len_max, now_s, elapsed_us, kept, .{ .addr = "?:0", .name = "" });
}

const hidden = "(redacted)";

/// The words of a command without passwords.
pub fn hideSecrets(
    arena: Allocator,
    info: *const command_table.Command,
    words: []const []const u8,
) ![]const []const u8 {
    const name = info.name;
    const is_auth = std.mem.eql(u8, name, "auth");
    const is_migrate = std.mem.eql(u8, name, "migrate");
    const is_setuser = std.mem.eql(u8, name, "acl|setuser");
    const is_config = std.mem.eql(u8, name, "config|set");
    if (!is_auth and !is_migrate and !is_setuser and !is_config and
        !std.mem.eql(u8, name, "hello")) return words;

    const copy = try arena.dupe([]const u8, words);
    if (is_config) {
        var index: usize = 2;
        while (index + 1 < copy.len) : (index += 2) {
            if (isSecretSetting(copy[index])) copy[index + 1] = hidden;
        }
        return copy;
    }
    // MIGRATE has five words of its own first, and then options until the keys
    var index: usize = if (is_migrate) 6 else if (is_setuser) 2 else 1;
    var secrets_left: usize = if (is_auth or is_setuser) copy.len else 0;
    while (index < copy.len) : (index += 1) {
        if (secrets_left > 0) {
            copy[index] = hidden;
            secrets_left -= 1;
        } else if (std.ascii.eqlIgnoreCase(copy[index], "AUTH")) {
            secrets_left = if (is_migrate) 1 else 2;
        } else if (is_migrate and std.ascii.eqlIgnoreCase(copy[index], "AUTH2")) {
            secrets_left = 2;
        } else if (is_migrate and std.ascii.eqlIgnoreCase(copy[index], "KEYS")) break;
    }
    return copy;
}

fn isSecretSetting(name: []const u8) bool {
    const secrets = [_][]const u8{
        "requirepass",       "masterauth",               "masteruser",
        "tls-key-file-pass", "tls-client-key-file-pass",
    };
    for (secrets) |secret| if (std.ascii.eqlIgnoreCase(name, secret)) return true;
    return false;
}

/// SLOWLOG GET | HELP | LEN | RESET
fn slowlog(call: *Call) !void {
    return scripting.runSubcommand(call, "slowlog", "SLOWLOG", &.{
        .{ "GET", 2, 3, slowlogGet },
        .{ "HELP", 2, 2, slowlogHelp },
        .{ "LEN", 2, 2, slowlogLen },
        .{ "RESET", 2, 2, slowlogReset },
    });
}

/// SLOWLOG GET [count]
fn slowlogGet(call: *Call) !void {
    const log = &call.storage.server.slowlog;
    log.trim(call.storage.config.time_limits.slow_len_max);
    const message = "ERR count should be greater than or equal to -1";
    const count = if (call.words.len == 2) 10 else numbers.parseInt(i64, call.words[2]) catch
        return call.fail(message, .{});
    if (count < -1) return call.fail(message, .{});
    const count_max = if (count == -1) std.math.maxInt(usize) else @as(usize, @intCast(count));
    const shown = @min(log.entries.len, count_max);
    try call.reply.array(shown);
    for (0..shown) |index| {
        const entry = log.newest(index);
        try call.reply.array(6);
        try call.reply.integer(entry.id);
        try call.reply.integer(entry.time_s);
        try call.reply.integer(entry.elapsed_us);
        try call.reply.array(entry.words.len);
        try call.reply.texts(entry.words);
        try call.reply.text(entry.addr);
        try call.reply.text(entry.name);
    }
}

fn slowlogLen(call: *Call) !void {
    const log = &call.storage.server.slowlog;
    log.trim(call.storage.config.time_limits.slow_len_max);
    try call.reply.integer(log.entries.len);
}

fn slowlogReset(call: *Call) !void {
    call.storage.server.slowlog.reset();
    try call.reply.ok();
}

fn slowlogHelp(call: *Call) !void {
    try showLines(call, &.{
        "SLOWLOG <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
        "GET [<count>]",
        "    Return top <count> entries from the slowlog (default: 10, -1 mean all).",
        "    Entries are made of:",
        "    id, timestamp, time in microseconds, arguments array, client IP and port,",
        "    client name",
        "LEN",
        "    Return the length of the slowlog.",
        "RESET",
        "    Reset the slowlog.",
        "HELP",
        "    Prints this help.",
    });
}

fn showLines(call: *Call, lines: []const []const u8) !void {
    try call.reply.array(lines.len);
    for (lines) |line| try call.reply.word(line);
}

/// LATENCY DOCTOR | GRAPH | HELP | HISTOGRAM | HISTORY | LATEST | RESET
fn latencyCommand(call: *Call) !void {
    const any = std.math.maxInt(usize);
    return scripting.runSubcommand(call, "latency", "LATENCY", &.{
        .{ "DOCTOR", 2, 2, latencyDoctor },
        .{ "GRAPH", 3, 3, latencyGraph },
        .{ "HELP", 2, 2, latencyHelp },
        .{ "HISTOGRAM", 2, any, latencyHistogram },
        .{ "HISTORY", 3, 3, latencyHistory },
        .{ "LATEST", 2, 2, latencyLatest },
        .{ "RESET", 2, any, latencyReset },
    });
}

/// The samples of the event that a word names. Null if there is no such event, or if it has none.
fn findSeries(call: *Call, index: usize) ?*latency.Series {
    const event = std.meta.stringToEnum(latency.Event, call.words[index]) orelse return null;
    const series = call.storage.server.latency_monitor.series.getPtr(event);
    return if (series.count == 0) null else series;
}

fn latencyLatest(call: *Call) !void {
    const all = &call.storage.server.latency_monitor.series;
    var count: usize = 0;
    for (std.enums.values(latency.Event)) |event| {
        if (all.getPtr(event).count > 0) count += 1;
    }
    try call.reply.array(count);
    for (std.enums.values(latency.Event)) |event| {
        const series = all.getPtr(event);
        if (series.count == 0) continue;
        const last = series.at(series.len() - 1);
        try call.reply.array(4);
        try call.reply.text(@tagName(event));
        try call.reply.integer(last.time_s);
        try call.reply.integer(last.elapsed_ms);
        try call.reply.integer(series.longest_ms);
    }
}

/// LATENCY HISTORY event
fn latencyHistory(call: *Call) !void {
    const series = findSeries(call, 2) orelse return call.reply.array(0);
    try call.reply.array(series.len());
    for (0..series.len()) |index| {
        const sample = series.at(index);
        try call.reply.array(2);
        try call.reply.integer(sample.time_s);
        try call.reply.integer(sample.elapsed_ms);
    }
}

/// LATENCY RESET [event ...]
fn latencyReset(call: *Call) !void {
    var count: usize = 0;
    if (call.words.len == 2) {
        for (std.enums.values(latency.Event)) |event| {
            const series = call.storage.server.latency_monitor.series.getPtr(event);
            if (series.count > 0) count += 1;
            series.* = .{};
        }
    } else for (2..call.words.len) |index| {
        const series = findSeries(call, index) orelse continue;
        series.* = .{};
        count += 1;
    }
    try call.reply.integer(count);
}

/// LATENCY GRAPH event: a bar for each sample.
fn latencyGraph(call: *Call) !void {
    const series = findSeries(call, 2) orelse
        return call.fail("ERR No samples available for event '{s}'", .{call.words[2]});
    const now_s = clock.unix_s(call.storage.io);
    var highest_ms: u32 = 1;
    for (0..series.len()) |index| highest_ms = @max(highest_ms, series.at(index).elapsed_ms);
    var text: std.Io.Writer.Allocating = .init(call.arena);
    const writer = &text.writer;
    try writer.print("{s} - high {d} ms (all time high {d} ms)\n", .{
        call.words[2], highest_ms, series.longest_ms,
    });
    const bar: [40]u8 = @splat('#');
    for (0..series.len()) |index| {
        const sample = series.at(index);
        const len = @as(u64, sample.elapsed_ms) * bar.len / highest_ms;
        try writer.print("{d:>8} s ago {d:>8} ms {s}\n", .{
            @max(0, now_s - sample.time_s), sample.elapsed_ms, bar[0..@intCast(len)],
        });
    }
    try call.reply.verbatim(text.written());
}

/// LATENCY HISTOGRAM [command ...]
fn latencyHistogram(call: *Call) !void {
    const stats = &call.storage.server.statistics.commands;
    var shown: std.ArrayList([]const u8) = .empty;
    if (call.words.len == 2) {
        var names = stats.iterator();
        while (names.next()) |entry| {
            if (entry.value_ptr.calls > 0) try shown.append(call.arena, entry.key_ptr.*);
        }
    } else for (call.words[2..]) |word| {
        const name = try std.ascii.allocLowerString(call.arena, word);
        const info = command_table.find(name) orelse {
            if (stats.contains(name)) try shown.append(call.arena, name);
            continue;
        };
        // Those of a command like CONFIG are counted one by one
        for (info.subcommands) |subcommand| {
            const entry = stats.get(subcommand.name) orelse continue;
            if (entry.calls > 0) try shown.append(call.arena, subcommand.name);
        }
        const entry = stats.get(name) orelse continue;
        if (entry.calls > 0) try shown.append(call.arena, name);
    }
    try call.reply.map(shown.items.len);
    for (shown.items) |name| {
        const entry = stats.getPtr(name).?;
        try call.reply.text(name);
        try call.reply.map(2);
        try call.reply.text("calls");
        try call.reply.integer(entry.calls);
        try call.reply.text("histogram_usec");
        try showHistogram(call, &entry.times);
    }
}

/// For each time that some calls took: how many took no longer.
fn showHistogram(call: *Call, histogram: *const latency.Histogram) !void {
    var len: usize = 0;
    for (histogram.counts) |count| {
        if (count > 0) len += 1;
    }
    try call.reply.map(len);
    var sum: u64 = 0;
    for (latency.Histogram.bounds_us, histogram.counts) |bound_us, count| {
        if (count == 0) continue;
        sum += count;
        try call.reply.integer(bound_us);
        try call.reply.integer(sum);
    }
}

/// LATENCY DOCTOR: the same as LATEST, for people.
fn latencyDoctor(call: *Call) !void {
    const limit_ms = call.storage.config.time_limits.latency_ms;
    var text: std.Io.Writer.Allocating = .init(call.arena);
    const writer = &text.writer;
    if (limit_ms == 0) {
        try writer.writeAll("Nothing is measured. CONFIG SET latency-monitor-threshold " ++
            "<milliseconds> says from when on something takes long.\n");
        return call.reply.verbatim(text.written());
    }
    var has_any = false;
    for (std.enums.values(latency.Event)) |event| {
        const series = call.storage.server.latency_monitor.series.getPtr(event);
        if (series.count == 0) continue;
        has_any = true;
        var sum_ms: u64 = 0;
        for (0..series.len()) |index| sum_ms += series.at(index).elapsed_ms;
        try writer.print("{t}: {d} seconds in which something took {d} ms or more, {d} ms on " ++
            "average and {d} ms at most.\n", .{
            event, series.len(), limit_ms, sum_ms / series.len(), series.longest_ms,
        });
    }
    if (!has_any) try writer.print("Nothing took {d} ms or more.\n", .{limit_ms});
    if (has_any) try writer.writeAll("SLOWLOG GET shows which commands took long.\n");
    try call.reply.verbatim(text.written());
}

fn latencyHelp(call: *Call) !void {
    try showLines(call, &.{
        "LATENCY <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
        "DOCTOR",
        "    Return a human readable latency analysis report.",
        "GRAPH <event>",
        "    Return an ASCII latency graph for the <event> class.",
        "HISTORY <event>",
        "    Return time-latency samples for the <event> class.",
        "LATEST",
        "    Return the latest latency samples for all events.",
        "RESET [<event> ...]",
        "    Reset latency data of one or more <event> classes.",
        "    (default: reset all data for all event classes)",
        "HISTOGRAM [COMMAND ...]",
        "    Return a cumulative distribution of latencies in the format of a histogram for " ++
            "the specified command names.",
        "    If no commands are specified then all histograms are replied.",
        "HELP",
        "    Prints this help.",
    });
}

test "passwords are hidden, and nothing else" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const cases = [_][2][]const u8{
        .{ "auth me x", "auth (redacted) (redacted)" },
        .{ "HELLO 3 auth me x SETNAME y", "HELLO 3 auth (redacted) (redacted) SETNAME y" },
        .{ "MIGRATE h 1 AUTH 0 9 AUTH x", "MIGRATE h 1 AUTH 0 9 AUTH (redacted)" },
        .{
            "MIGRATE h 1 k 0 9 COPY AUTH2 me x KEYS AUTH b",
            "MIGRATE h 1 k 0 9 COPY AUTH2 (redacted) (redacted) KEYS AUTH b",
        },
        .{ "acl SETUSER me on >x", "acl SETUSER (redacted) (redacted) (redacted)" },
        .{ "CONFIG SET hz 9 RequirePass x", "CONFIG SET hz 9 RequirePass (redacted)" },
        .{ "SET auth x", "SET auth x" },
    };
    for (cases) |case| {
        var words: std.ArrayList([]const u8) = .empty;
        var it = std.mem.tokenizeScalar(u8, case[0], ' ');
        while (it.next()) |word| try words.append(arena, word);
        const info = command_table.findCalled(words.items).?;
        const kept = try hideSecrets(arena, info, words.items);
        try testing.expectEqualStrings(case[1], try std.mem.join(arena, " ", kept));
    }
}
