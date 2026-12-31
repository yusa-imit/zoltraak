//! SAVE and BGSAVE, which write all data into `dump.rdb`, LASTSAVE, and BGREWRITEAOF, which writes
//! the log anew.

const persistence = @import("../storage/persistence.zig");
const Call = @import("call.zig").Call;
const Command = @import("call.zig").Command;
const Wait = @import("../storage/command_turn.zig").Wait;

pub const commands = [_]struct { []const u8, Command }{
    .{ "BGREWRITEAOF", bgrewriteaof },
    .{ "BGSAVE", bgsave },
    .{ "LASTSAVE", lastsave },
    .{ "SAVE", save },
};

/// How often SAVE looks whether the file is there.
const poll_interval_ms = 2;

/// SAVE
///
/// The reply comes when the file is on the disk. In Redis everyone waits for that, and here only
/// the client that has asked, unless the command is part of a transaction.
fn save(call: *Call) !void {
    const storage = call.storage;
    const saving = &storage.server.saving;
    if (saving.under_way != null) return failBusy(call);
    const may_wait = if (storage.turn) |turn| turn.may_wait else false;
    if (!may_wait or !saving.has_task) {
        try saveNow(call);
        return call.reply.ok();
    }

    const number = saving.begin(call.databases) catch |err|
        return call.fail("ERR SAVE failed: {t}", .{err});
    var wait: Wait = .initPolling(storage.turn, storage.io, 0, poll_interval_ms);
    defer wait.deinit();
    while (saving.isBusyWith(number)) switch (try wait.next()) {
        .changed, .timed_out => {},
        .unblocked, .became_replica => |wake| return call.fail("{s}", .{wake.message()}),
    };
    if (saving.hasFailed(number)) return call.fail("ERR SAVE failed, see the log", .{});
    try call.reply.ok();
}

/// BGSAVE [SCHEDULE]
///
/// SCHEDULE is for a Redis that writes its log anew. Here both can be done at the same time.
fn bgsave(call: *Call) !void {
    if (call.words.len > 2 or call.words.len == 2 and !call.is(1, "SCHEDULE")) {
        return call.failSyntax();
    }
    const saving = &call.storage.server.saving;
    if (saving.under_way != null) return failBusy(call);
    if (!saving.has_task) try saveNow(call) else {
        _ = saving.begin(call.databases) catch |err|
            return call.fail("ERR BGSAVE failed: {t}", .{err});
    }
    try call.reply.word("Background saving started");
}

/// LASTSAVE: when the last file was written, or when the server was started.
fn lastsave(call: *Call) !void {
    try call.reply.integer(call.storage.getLastSaveTime());
}

/// BGREWRITEAOF: a snapshot of all databases takes the place of the log. The server does that once
/// this command has ended.
fn bgrewriteaof(call: *Call) !void {
    const log = call.client.session.aof orelse
        return call.fail("ERR There is no append only file", .{});
    if (log.progress.since_us != null) {
        return call.fail("ERR Background append only file rewriting already in progress", .{});
    }
    log.progress.is_wanted = true;
    log.wanted.set(log.io);
    try call.reply.word("Background append only file rewriting started");
}

fn saveNow(call: *Call) !void {
    const gpa = call.storage.allocator;
    persistence.Persistence.save(call.databases, persistence.default_path, gpa) catch |err|
        return call.fail("ERR SAVE failed: {t}", .{err});
}

fn failBusy(call: *Call) Call.Error {
    return call.fail("ERR Background save already in progress", .{});
}
