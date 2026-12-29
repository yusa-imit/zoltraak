//! `--check-log` and `--repair-log` with logs that are damaged in every way that a file can be.

const std = @import("std");
const testing = std.testing;
const Process = @import("server_process.zig").Process;

const dir_path = "appendonlydir";
const log_path = dir_path ++ "/wal-00000001.log";
const snapshot_path = dir_path ++ "/snapshot-0000000000000001.rdb";
const item_count = 9;

/// A server that has been killed after it has pushed `item-1` and so on to a list.
fn initStopped(self: *Process) !void {
    try self.init();
    errdefer self.deinit();
    for (1..item_count + 1) |number| {
        var line: [32]u8 = undefined;
        try self.run(try std.fmt.bufPrint(&line, "RPUSH l item-{d}", .{number}));
    }
    // What has come to the disk must be there. Without this the damage could be a write that was
    // not done
    try self.run("WAITAOF 1 0 0");
    try self.run("SET last v");
    try self.stop(.kill);
}

/// What is there after that many commands.
fn stateAfter(buffer: []u8, count: usize) ![]const u8 {
    if (count == 0) return "";
    var writer: std.Io.Writer = .fixed(buffer);
    try writer.writeAll("0 l -1 list (item-1");
    for (1..@min(count, item_count)) |number| try writer.print(" item-{d}", .{number + 1});
    try writer.writeAll(")\n");
    if (count > item_count) try writer.writeAll("0 last -1 string v\n");
    return writer.buffered();
}

fn expectSays(server: *Process, option: []const u8, code: u8, messages: []const []const u8) !void {
    const text = try server.runTool(option, code);
    defer testing.allocator.free(text);
    errdefer std.debug.print("{s} says:\n{s}", .{ option, text });
    for (messages) |message| try testing.expect(std.mem.find(u8, text, message) != null);
}

const Damage = enum { a_byte, first_byte, zeros, no_header, no_log, no_start, two_places };

/// Damage the log and return how many commands before the damage are left.
fn damage(server: *Process, how: Damage, data: []u8) !usize {
    const fourth = std.mem.find(u8, data, "item-4").?;
    const kept: usize = switch (how) {
        .a_byte => kept: {
            data[fourth] ^= 1;
            break :kept 3;
        },
        .first_byte => kept: {
            data[std.mem.find(u8, data, "item-1").?] ^= 1;
            break :kept 0;
        },
        .zeros => kept: {
            @memset(data[fourth..][0..100], 0);
            break :kept 3;
        },
        // Every frame says itself where it belongs
        .no_header => kept: {
            @memset(data[0..24], 0xff);
            break :kept item_count + 1;
        },
        .no_log => {
            try server.dir.dir.deleteFile(testing.io, log_path);
            return 0;
        },
        // It would say that the snapshot belongs there
        .no_start => kept: {
            data[24 + 17] ^= 1;
            break :kept 0;
        },
        .two_places => kept: {
            data[std.mem.find(u8, data, "item-7").?] ^= 1;
            data[fourth] ^= 1;
            break :kept 3;
        },
    };
    try server.write(log_path, &.{data});
    return kept;
}

test "all before the damage is there after a repair, and the damaged files too" {
    for (std.enums.values(Damage)) |how| {
        errdefer std.debug.print("damage: {t}\n", .{how});
        var server: Process = undefined;
        try initStopped(&server);
        defer server.deinit();
        const data = try server.read(log_path);
        defer testing.allocator.free(data);
        const count = try damage(&server, how, data);
        try server.expectNoStart("`zoltraak --check-log` says what can be kept");

        var buffer: [80]u8 = undefined;
        const kept = try std.fmt.bufPrint(&buffer, " and {d} commands after it", .{count});
        const lost = switch (how) {
            .a_byte => "missing there, and 6 commands after it",
            .first_byte => "missing there, and 9 commands after it",
            // It takes the frames of two or three commands
            .zeros => "missing there, and ",
            .no_header => "Nothing is lost.",
            .no_log => "missing there, and 0 commands after it",
            .no_start => "missing there, and 10 commands after it",
            .two_places => "missing there, and 5 commands after it",
        };
        try expectSays(&server, "--check-log", 1, &.{ kept, lost, "--repair-log` does that" });
        // To look at it changes nothing
        if (how == .no_log) {
            try server.expectNoFile(log_path);
        } else try server.expectFile(log_path, data);

        try expectSays(&server, "--repair-log", 0, &.{ kept, lost, "in appendonlydir.damaged." });
        if (how != .no_log) try server.expectFile("appendonlydir.damaged/wal-00000001.log", data);
        try expectSays(&server, "--check-log", 0, &.{"appendonlydir is whole."});
        try server.start();
        var state_buffer: [256]u8 = undefined;
        try server.expectState(try stateAfter(&state_buffer, count));
        try server.run("RPUSH l more");
        try server.expectSameAfter(.kill);
    }
}

test "a log without damage stays as it is, and so does one that cannot be repaired" {
    var server: Process = undefined;
    try initStopped(&server);
    defer server.deinit();
    const log = try server.read(log_path);
    defer testing.allocator.free(log);
    try expectSays(&server, "--check-log", 0, &.{"appendonlydir is whole."});
    try expectSays(&server, "--repair-log", 0, &.{"appendonlydir is whole."});
    // A power failure in the middle of a write is no damage
    try server.write(log_path, &.{log[0 .. log.len - 3]});
    try expectSays(&server, "--check-log", 0, &.{"Its last write has not come to the disk"});
    try server.write(log_path, &.{log});

    const snapshot = try server.read(snapshot_path);
    defer testing.allocator.free(snapshot);
    snapshot[snapshot.len / 2] ^= 1;
    try server.write(snapshot_path, &.{snapshot});
    for ([_][]const u8{ "--check-log", "--repair-log" }) |option| {
        try expectSays(&server, option, 1, &.{
            snapshot_path ++ " is damaged.", "No snapshot in it is whole",
        });
    }
    try server.expectFile(log_path, log);
    try server.expectFile(snapshot_path, snapshot);
    try server.expectNoFile("appendonlydir.damaged");
    try server.expectNoFile("appendonlydir.new");
}

test "a repair that ended before it was done can be finished, and nothing starts without it" {
    var server: Process = undefined;
    try initStopped(&server);
    defer server.deinit();
    const dir = server.dir.dir;
    try dir.rename(dir_path, dir, "appendonlydir.new", testing.io);
    try server.expectNoStart("a repair has ended before it was done");
    try expectSays(&server, "--check-log", 1, &.{"`zoltraak --repair-log` finishes it"});
    try expectSays(&server, "--repair-log", 0, &.{"Now appendonlydir is there again."});
    try server.start();
    var buffer: [256]u8 = undefined;
    try server.expectState(try stateAfter(&buffer, item_count + 1));

    // Nobody repairs what a server is using
    try expectSays(&server, "--repair-log", 1, &.{"is in use by a server"});
    try server.stop(.kill);
    // An older repair may have left its files
    try dir.createDir(testing.io, "appendonlydir.damaged", .default_dir);
    try dir.createDir(testing.io, "appendonlydir.new", .default_dir);
    try dir.deleteFile(testing.io, log_path);
    try expectSays(&server, "--repair-log", 0, &.{"in appendonlydir.damaged2."});
    try dir.deleteTree(testing.io, dir_path);
    try expectSays(&server, "--check-log", 1, &.{"There is no appendonlydir here."});
    try server.expectNoFile(dir_path);
    try server.start();
}
