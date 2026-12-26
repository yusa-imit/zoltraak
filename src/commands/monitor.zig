//! MONITOR: a client sees all commands of all clients.

const std = @import("std");
const clock = @import("../utils/clock.zig");
const command_table = @import("command_table.zig");
const memory = @import("../storage/memory.zig");
const timing = @import("timing.zig");
const Call = @import("call.zig").Call;
const ClientRegistry = @import("../storage/clients.zig").ClientRegistry;
const Command = @import("call.zig").Command;

const Io = std.Io;
const testing = std.testing;

pub const commands = [_]struct { []const u8, Command }{
    .{ "MONITOR", monitor },
};

const us_per_s = 1_000_000;

/// MONITOR
fn monitor(call: *Call) !void {
    if (call.client.is_in_exec) {
        return call.fail("ERR MONITOR isn't allowed for DENY BLOCKING client", .{});
    }
    call.client.session.client_registry.setMonitorMode(call.client.id, true);
    try call.reply.ok();
}

/// What is shown of a command: nothing of those for administrators, and no password.
fn shown(arena: std.mem.Allocator, words: []const []const u8) !?[]const []const u8 {
    const info = command_table.findCalled(words) orelse return null;
    if (info.hasFlag("admin")) return null;
    return try timing.hideSecrets(arena, info, words);
}

/// Who runs a command, and whether a script does so for them.
pub const Source = struct { client_id: u64, is_script: bool };

/// Show a command to all who monitor.
pub fn show(
    gpa: std.mem.Allocator,
    storage: *const memory.Storage,
    registry: *ClientRegistry,
    source: Source,
    words: []const []const u8,
) void {
    if (!registry.hasMonitors()) return;
    push(gpa, storage, registry, source, words) catch |err| {
        std.log.warn("MONITOR: could not show a command: {t}", .{err});
    };
}

fn push(
    gpa: std.mem.Allocator,
    storage: *const memory.Storage,
    registry: *ClientRegistry,
    source: Source,
    words: []const []const u8,
) !void {
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const words_shown = try shown(arena, words) orelse return;
    var line: Io.Writer.Allocating = .init(arena);
    const now_us: u64 = @intCast(clock.unix_us(storage.io));
    try line.writer.print("+{d}.{d:0>6} [{d} {s}]", .{
        now_us / us_per_s,
        now_us % us_per_s,
        registry.getSelectedDb(source.client_id),
        if (source.is_script) "lua" else try registry.addressOf(arena, source.client_id),
    });
    for (words_shown) |word| {
        try line.writer.writeByte(' ');
        try writeQuoted(&line.writer, word);
    }
    try line.writer.writeAll("\r\n");
    try registry.pushToMonitors(line.written());
}

fn writeQuoted(writer: *Io.Writer, text: []const u8) !void {
    try writer.writeByte('"');
    for (text) |byte| switch (byte) {
        '\\', '"' => try writer.print("\\{c}", .{byte}),
        '\n' => try writer.writeAll("\\n"),
        '\r' => try writer.writeAll("\\r"),
        '\t' => try writer.writeAll("\\t"),
        0x07 => try writer.writeAll("\\a"),
        0x08 => try writer.writeAll("\\b"),
        else => if (std.ascii.isPrint(byte))
            try writer.writeByte(byte)
        else
            try writer.print("\\x{x:0>2}", .{byte}),
    };
    try writer.writeByte('"');
}

test "MONITOR shows no passwords, and nothing of the commands for administrators" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const words = (try shown(arena, &.{ "auth", "x" })).?;
    try testing.expectEqualStrings("(redacted)", words[1]);
    try testing.expectEqual(null, try shown(arena, &.{ "CONFIG", "GET", "requirepass" }));
}
