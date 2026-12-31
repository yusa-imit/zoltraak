//! MIGRATE: gives keys to another server. A key is removed here when that server has said that it
//! has it, also if something goes wrong with a later one. Nobody else gets the turn until then, as
//! in Redis.

const std = @import("std");
const call_mod = @import("call.zig");
const value_dump = @import("../storage/value_dump.zig");
const Peer = @import("../network/peer.zig").Peer;

const Call = call_mod.Call;

pub const commands = [_]struct { []const u8, call_mod.Command }{
    .{ "MIGRATE", migrate },
};

/// What Redis takes for a timeout of zero or less.
const default_timeout_ms = 1000;

const Options = struct {
    is_copy: bool = false,
    may_replace: bool = false,
    /// A password, or a name and a password.
    login: []const []const u8 = &.{},
    keys: []const []const u8,

    fn parse(call: *Call) !Options {
        var options: Options = .{ .keys = call.words[3..4] };
        var index: usize = 6;
        while (index < call.words.len) : (index += 1) {
            if (call.is(index, "COPY")) {
                options.is_copy = true;
            } else if (call.is(index, "REPLACE")) {
                options.may_replace = true;
            } else if (call.is(index, "AUTH") or call.is(index, "AUTH2")) {
                const count: usize = if (call.is(index, "AUTH")) 1 else 2;
                if (index + count >= call.words.len) return call.failSyntax();
                options.login = call.words[index + 1 ..][0..count];
                index += count;
            } else if (call.is(index, "KEYS")) {
                if (call.words[3].len > 0) return call.fail("ERR When using MIGRATE KEYS " ++
                    "option, the key argument must be set to the empty string", .{});
                options.keys = call.words[index + 1 ..];
                break;
            } else return call.failSyntax();
        }
        return options;
    }
};

/// MIGRATE host port key|"" database timeout [COPY] [REPLACE] [AUTH password]
/// [AUTH2 username password] [KEYS key [key ...]]
fn migrate(call: *Call) !void {
    const options: Options = try .parse(call);
    const timeout_ms = try call.integer(5);
    _ = try call.integer(4);
    var keys: std.ArrayList([]const u8) = .empty;
    for (options.keys) |key| {
        if (call.storage.data.contains(key)) try keys.append(call.arena, key);
    }
    if (keys.items.len == 0) return call.reply.word("NOKEY");

    const port = std.fmt.parseInt(u16, call.words[2], 10) catch 0;
    const wait: std.Io.Duration = .fromMilliseconds(
        if (timeout_ms > 0) timeout_ms else default_timeout_ms,
    );
    const peer = Peer.connect(call.storage.io, call.words[1], port, .{
        .duration = .{ .raw = wait, .clock = .awake },
    }) catch |err| return failToReach(call, err, "connecting");
    defer peer.close();
    if (options.login.len == 1) try expectOk(call, &peer, &.{ "AUTH", options.login[0] });
    if (options.login.len == 2) {
        try expectOk(call, &peer, &.{ "AUTH", options.login[0], options.login[1] });
    }
    try expectOk(call, &peer, &.{ "SELECT", call.words[4] });
    try handOver(call, &peer, &options, keys.items);
    try call.reply.ok();
}

/// If the other server refuses a key, the others go there nevertheless.
fn handOver(
    call: *Call,
    peer: *const Peer,
    options: *const Options,
    keys: []const []const u8,
) !void {
    var refusal: ?[]const u8 = null;
    // What another server has got has nothing to do with this one any more
    var removal: std.ArrayList([]const u8) = try .initCapacity(call.arena, 1 + keys.len);
    removal.appendAssumeCapacity("DEL");
    for (keys) |key| {
        // The same key can be there twice
        const value = call.storage.data.getPtr(key) orelse continue;
        const now_ms = call.storage.nowMs();
        const left_ms = if (value.getExpiration()) |time_ms| @max(time_ms - now_ms, 1) else 0;
        const words = [_][]const u8{
            "RESTORE",
            key,
            try std.fmt.allocPrint(call.arena, "{d}", .{left_ms}),
            try value_dump.write(call.arena, value, now_ms),
            "REPLACE",
        };
        const count = if (options.may_replace) words.len else words.len - 1;
        const reply = try ask(call, peer, words[0..count]);
        if (std.mem.startsWith(u8, reply, "-")) {
            refusal = refusal orelse reply;
        } else if (!options.is_copy) {
            removal.appendAssumeCapacity(key);
            call.passOn(removal.items);
            call.removeKey(key);
        }
    }
    if (refusal) |reply| return failAsPeer(call, reply);
}

fn expectOk(call: *Call, peer: *const Peer, words: []const []const u8) !void {
    const reply = try ask(call, peer, words);
    if (std.mem.startsWith(u8, reply, "-")) return failAsPeer(call, reply);
}

fn ask(call: *Call, peer: *const Peer, words: []const []const u8) ![]const u8 {
    return peer.ask(call.arena, words) catch |err| failToReach(call, err, "talking");
}

fn failAsPeer(call: *Call, reply: []const u8) Call.Error {
    return call.fail("ERR Target instance replied with error: {s}", .{reply[1..]});
}

fn failToReach(call: *Call, err: anyerror, comptime doing: []const u8) anyerror {
    switch (err) {
        error.OutOfMemory, error.Canceled => return err,
        else => return call.fail("IOERR error or timeout " ++ doing ++ " to target instance", .{}),
    }
}
