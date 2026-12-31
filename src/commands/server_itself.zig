//! LOLWUT, SHUTDOWN and TIME, which are about the server and not about what it stores.

const std = @import("std");
const call_mod = @import("call.zig");
const clock = @import("../utils/clock.zig");
const version = @import("../version.zig");

const Call = call_mod.Call;

pub const commands = [_]struct { []const u8, call_mod.Command }{
    .{ "LOLWUT", lolwut },
    .{ "SHUTDOWN", shutdown },
    .{ "TIME", time },
};

const picture =
    \\
    \\    ___________    ________    __
    \\   |_  ___  __ \  |_   __ \  |  |
    \\     | |_  | ||  |   | |__) | |  |
    \\     |  _| | ||_ |   |  __ /  |  |
    \\    _| |_ |  ___|  _| |  \ \_ |  |___
    \\   |_____||_|     |____||____||______|
    \\
    \\
++ "         ⚡ Zoltraak v" ++ version.own ++ " ⚡\n" ++
    \\      Redis-compatible data store
    \\           Written in Zig
    \\
;

/// LOLWUT [VERSION version]. Redis has a picture for some of its versions, and here is one for all.
fn lolwut(call: *Call) !void {
    if (call.words.len > 2 and call.is(1, "VERSION")) _ = try call.integer(2);
    try call.reply.verbatim(picture);
}

/// SHUTDOWN [NOSAVE | SAVE] [NOW] [FORCE] [ABORT]
///
/// The server ends once this command has ended, so NOW changes nothing, and there is never a
/// shutdown under way that ABORT could stop.
fn shutdown(call: *Call) !void {
    const Option = enum { nosave, save, now, force, abort };
    var options: std.enums.EnumSet(Option) = .empty;
    for (call.words[1..]) |word| {
        for (std.enums.values(Option)) |option| {
            if (!std.ascii.eqlIgnoreCase(word, @tagName(option))) continue;
            options.insert(option);
            break;
        } else return call.failSyntax();
    }
    if (options.contains(.save) and options.contains(.nosave)) return call.failSyntax();
    if (options.contains(.abort)) {
        if (options.count() > 1) return call.failSyntax();
        return call.fail("ERR No shutdown in progress.", .{});
    }
    const state = call.client.session.shutdown_state orelse
        return call.fail("ERR Errors trying to SHUTDOWN. Check logs.", .{});
    state.requestShutdown(.{
        .save = !options.contains(.nosave),
        .force = options.contains(.force),
    });
    try call.reply.ok();
}

/// TIME: the seconds since 1970, and the microseconds after that.
fn time(call: *Call) !void {
    const now_us = clock.unix_us(call.storage.io);
    const second_us = 1_000_000;
    try call.reply.array(2);
    for ([_]i64{ @divFloor(now_us, second_us), @mod(now_us, second_us) }) |number| {
        try call.reply.text(try std.fmt.allocPrint(call.arena, "{d}", .{number}));
    }
}
