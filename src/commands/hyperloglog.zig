//! The commands that say about how many different elements there were.

const std = @import("std");
const HyperLogLog = @import("../storage/hyper_log_log.zig").HyperLogLog;
const Call = @import("call.zig").Call;
const Command = @import("call.zig").Command;

pub const commands = [_]struct { []const u8, Command }{
    .{ "PFADD", pfadd },
    .{ "PFCOUNT", pfcount },
    .{ "PFMERGE", pfmerge },
};

/// PFADD key [element ...]
fn pfadd(call: *Call) !void {
    const found = try find(call);
    const set = found orelse try make(call);
    var has_changed = found == null;
    for (call.words[2..]) |element| has_changed = set.add(element) or has_changed;
    if (has_changed) call.noteChange(.string, "pfadd", call.key());
    try call.reply.integer(@intFromBool(has_changed));
}

/// PFCOUNT key [key ...]
fn pfcount(call: *Call) !void {
    const keys = call.words[1..];
    const only = if (keys.len == 1) try readOne(call, keys[0]) else null;
    const all = if (only) |set| set.* else try readAll(call);
    try call.reply.integer(all.count());
}

/// PFMERGE destkey [sourcekey ...]
///
/// What the destination has counted before stays in it, and so does its expiry.
fn pfmerge(call: *Call) !void {
    const all = try readAll(call);
    const destination = try find(call) orelse try make(call);
    destination.merge(all);
    call.noteChange(.string, "pfadd", call.key());
    try call.reply.ok();
}

/// The elements of all keys that the command names.
fn readAll(call: *Call) !HyperLogLog {
    var all = try HyperLogLog.init(call.arena);
    for (call.words[1..]) |key| if (try readOne(call, key)) |found| all.merge(found.*);
    return all;
}

fn readOne(call: *Call, key: []const u8) !?*const HyperLogLog {
    return call.storage.read(key, .hyperloglog) catch |err|
        return if (err == error.WrongType) failType(call, key) else err;
}

fn find(call: *Call) !?*HyperLogLog {
    const key = call.key();
    const value = call.storage.find(key, .hyperloglog) catch |err|
        return if (err == error.WrongType) failType(call, key) else err;
    return value;
}

fn make(call: *Call) !*HyperLogLog {
    const gpa = call.storage.allocator;
    const set = try HyperLogLog.init(gpa);
    try call.storage.put(call.key(), .{ .data = .{ .hyperloglog = set } });
    return (try find(call)).?;
}

fn failType(call: *Call, key: []const u8) anyerror {
    _ = try call.storage.find(key, .string);
    return call.fail("WRONGTYPE Key is not a valid HyperLogLog string value.", .{});
}
