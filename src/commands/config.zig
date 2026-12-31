//! CONFIG, which shows the settings of the server and changes them.

const std = @import("std");
const glob = @import("../utils/glob.zig");
const memory = @import("../storage/memory.zig");
const scripting = @import("scripting.zig");
const settings = @import("../storage/settings.zig");
const settings_file = @import("../storage/settings_file.zig");
const Call = @import("call.zig").Call;
const Command = @import("call.zig").Command;

pub const commands = [_]struct { []const u8, Command }{.{ "CONFIG", config }};

/// CONFIG GET|SET|RESETSTAT|REWRITE|HELP
fn config(call: *Call) !void {
    return scripting.runSubcommand(call, "config", "CONFIG", &.{
        .{ "GET", 3, std.math.maxInt(usize), get },
        .{ "HELP", 2, 2, help },
        .{ "RESETSTAT", 2, 2, resetStat },
        .{ "REWRITE", 2, 2, rewrite },
        .{ "SET", 4, std.math.maxInt(usize), set },
    });
}

/// CONFIG GET pattern [pattern ...]
/// Each setting once, under each of its names that fits a pattern.
fn get(call: *Call) !void {
    var found: std.ArrayList([]const u8) = .empty;
    for (&settings.all) |*setting| for ([_][]const u8{ setting.name, setting.old_name }) |name| {
        if (name.len == 0) continue;
        const shown = nameFor(call.words[2..], name) orelse continue;
        const value = try valueOf(call, setting.name);
        try found.appendSlice(call.arena, &.{ shown, value });
    };
    try call.reply.map(found.items.len / 2);
    try call.reply.texts(found.items);
}

/// The name as the client gets it: as it has written it, if it is no pattern. Null if it has not
/// asked for it.
fn nameFor(patterns: []const []const u8, name: []const u8) ?[]const u8 {
    for (patterns) |pattern| if (std.ascii.eqlIgnoreCase(pattern, name)) return pattern;
    for (patterns) |pattern| {
        var buffer: [64]u8 = undefined;
        if (pattern.len > buffer.len) continue;
        if (glob.matchGlob(std.ascii.lowerString(&buffer, pattern), name)) return name;
    }
    return null;
}

fn valueOf(call: *Call, name: []const u8) ![]const u8 {
    if (std.mem.eql(u8, name, "replicaof")) if (call.client.session.repl) |repl| {
        const host = repl.primary_host orelse return "";
        if (repl.role != .replica) return "";
        return std.fmt.allocPrint(call.arena, "{s} {d}", .{ host, repl.primary_port });
    };
    const value = try call.storage.config.text(call.arena, name);
    return value.?; // settings.zig has the name
}

/// CONFIG SET name value [name value ...]
/// Changes all of them or, if one is wrong, none.
fn set(call: *Call) !void {
    const words = call.words[2..];
    if (words.len % 2 != 0) return call.failSyntax();
    var i: usize = 0;
    while (i < words.len) : (i += 2) if (settings.find(words[i]) == null) {
        return call.fail(
            "ERR Unknown option or number of arguments for CONFIG SET - '{s}'",
            .{words[i]},
        );
    };
    i = 0;
    while (i < words.len) : (i += 2) {
        if (isAmong(words[0..i], settings.find(words[i]).?)) {
            return failSetting(call, words[i], "duplicate parameter");
        }
        call.storage.config.check(words[i], words[i + 1]) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            error.UnknownName => unreachable, // it has been looked for above
            else => |problem| return failSetting(
                call,
                words[i],
                try problemText(call, words[i], problem),
            ),
        };
    }
    i = 0;
    while (i < words.len) : (i += 2) try change(call.storage, words[i], words[i + 1]);
    try call.reply.ok();
}

/// Whether the pairs before this one have the setting, under one of its names.
fn isAmong(earlier: []const []const u8, place: usize) bool {
    var i: usize = 0;
    while (i < earlier.len) : (i += 2) if (settings.find(earlier[i]) == place) return true;
    return false;
}

fn failSetting(call: *Call, name: []const u8, problem: []const u8) Call.Error {
    return call.fail("ERR CONFIG SET failed (possibly related to argument '{s}') - {s}", .{
        name, problem,
    });
}

fn problemText(call: *Call, name: []const u8, problem: settings.Problem) ![]const u8 {
    var writer: std.Io.Writer.Allocating = .init(call.arena);
    const setting = &settings.all[settings.find(name).?];
    settings.explain(setting, problem, &writer.writer) catch return error.OutOfMemory;
    return writer.written();
}

/// Give a setting its new value, and have it take effect. Whoever calls it has the command turn, or
/// a server that does not serve yet.
pub fn change(storage: *memory.Storage, name: []const u8, value: []const u8) !void {
    try storage.config.set(name, value);
    if (std.ascii.eqlIgnoreCase(name, "requirepass")) {
        // It is the password of the default user
        try storage.server.users.setDefaultPassword(value);
    } else if (std.ascii.eqlIgnoreCase(name, "acl-pubsub-default")) {
        const are_all = std.ascii.eqlIgnoreCase(value, "allchannels");
        storage.server.users.new_channels_are_all = are_all;
    }
}

/// CONFIG REWRITE
/// Brings the file up to date that the server was started with.
fn rewrite(call: *Call) !void {
    const path = call.storage.server.settings_path orelse
        return call.fail("ERR The server is running without a config file", .{});
    var current: [settings.all.len][]const u8 = undefined;
    for (&settings.all, &current) |*setting, *text| text.* = try valueOf(call, setting.name);
    var problem: std.Io.Writer.Allocating = .init(call.arena);
    const io = call.storage.io;
    const is_done = settings_file.rewrite(call.arena, io, path, &current, &problem.writer) catch |err|
        return call.fail("ERR Rewriting config file: {t}", .{err});
    if (!is_done) return call.fail("ERR Rewriting config file: {s}", .{problem.written()});
    try call.reply.ok();
}

/// CONFIG RESETSTAT
fn resetStat(call: *Call) !void {
    const state = call.storage.server;
    state.statistics.reset();
    state.traffic.reset();
    state.forks_count = 0;
    state.last_fork_us = 0;
    state.lazyfree_task.freed_count.store(0, .monotonic);
    if (call.client.session.repl) |repl| {
        repl.syncs = .{};
        repl.failed_count = 0;
    }
    try call.reply.ok();
}

fn help(call: *Call) !void {
    const lines = [_][]const u8{
        "CONFIG <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
        "GET <pattern>",
        "    Return parameters matching the glob-like <pattern> and their values.",
        "SET <directive> <value>",
        "    Set the configuration <directive> to <value>.",
        "RESETSTAT",
        "    Reset statistics reported by the INFO command.",
        "REWRITE",
        "    Rewrite the configuration file.",
        "HELP",
        "    Prints this help.",
    };
    try call.reply.array(lines.len);
    for (lines) |line| try call.reply.word(line);
}
