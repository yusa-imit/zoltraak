//! MODULE on a server that has no modules and loads none. Some clients ask which there are.

const call_mod = @import("call.zig");

const Call = call_mod.Call;

pub const commands = [_]struct { []const u8, call_mod.Command }{
    .{ "MODULE", module },
};

/// MODULE subcommand [argument ...]
fn module(call: *Call) !void {
    // The number of words has been checked, and there is no other subcommand
    if (call.is(1, "LIST")) return call.reply.array(0);
    if (!call.is(1, "HELP")) return call.fail("ERR This server loads no modules", .{});
    const lines = [_][]const u8{
        "MODULE <subcommand>. Subcommands are:",
        "LIST",
        "    Return a list of loaded modules, which is empty.",
        "HELP",
        "    Prints this help.",
    };
    try call.reply.array(lines.len);
    for (lines) |line| try call.reply.word(line);
}
