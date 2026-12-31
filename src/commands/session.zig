//! ECHO, QUIT, RESET and SELECT, which are about the connection of a client.

const call_mod = @import("call.zig");

const Call = call_mod.Call;

pub const commands = [_]struct { []const u8, call_mod.Command }{
    .{ "ECHO", echo },
    .{ "QUIT", quit },
    .{ "RESET", reset },
    .{ "SELECT", select },
};

/// ECHO message
fn echo(call: *Call) !void {
    try call.reply.text(call.words[1]);
}

/// QUIT: the server closes the connection after this reply.
fn quit(call: *Call) !void {
    try call.reply.ok();
}

/// RESET: from now on the connection is like a new one.
fn reset(call: *Call) !void {
    const session = call.client.session;
    const registry = session.client_registry;
    const id = session.client_id;
    session.tx.reset();
    registry.updateTxCounts(id, -1, 0);
    session.pubsub.remove(id);
    try registry.setClientName(id, "");
    registry.setProtocol(id, .RESP2);
    registry.setSelectedDb(id, 0);
    // It goes on as the default user, who may need a password
    registry.logOut(id, !call.storage.server.users.default.isOpen());
    registry.setSilence(id, .on);
    registry.setMonitorMode(id, false);
    call.storage.server.tracking.disable(id);
    try call.reply.word("RESET");
}

/// SELECT index
fn select(call: *Call) !void {
    const database = try call.database(1);
    const session = call.client.session;
    session.client_registry.setSelectedDb(session.client_id, database.index);
    try call.reply.ok();
}
