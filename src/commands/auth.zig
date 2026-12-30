//! How a connection begins: AUTH and HELLO.

const std = @import("std");
const access = @import("access.zig");
const numbers = @import("../utils/numbers.zig");
const client = @import("client.zig");
const Call = @import("call.zig").Call;
const Command = @import("call.zig").Command;
const version_mod = @import("../version.zig");

pub const commands = [_]struct { []const u8, Command }{
    .{ "AUTH", auth },
    .{ "HELLO", hello },
};

const default_name = @import("../storage/acl.zig").default_name;

/// AUTH [username] password
fn auth(call: *Call) !void {
    if (call.words.len > 3) return call.failSyntax();
    if (call.words.len == 2 and call.storage.server.users.default.needs_no_password) {
        const message = "ERR AUTH <password> called without any password configured for the " ++
            "default user. Are you sure your configuration is correct?";
        return call.fail(message, .{});
    }
    const name = if (call.words.len == 3) call.words[1] else default_name;
    try access.logIn(call, name, call.words[call.words.len - 1]);
    try call.reply.ok();
}

/// HELLO [protover [AUTH username password] [SETNAME clientname]]
fn hello(call: *Call) !void {
    var version: ?i64 = null;
    if (call.words.len > 1) {
        version = numbers.parseInt(i64, call.words[1]) catch
            return call.fail("ERR Protocol version is not an integer or out of range", .{});
        if (version != 2 and version != 3) {
            return call.fail("NOPROTO unsupported protocol version", .{});
        }
    }
    var login: ?[2][]const u8 = null;
    var client_name: ?[]const u8 = null;
    var index: usize = 2;
    while (index < call.words.len) : (index += 1) {
        const words_left = call.words.len - 1 - index;
        if (call.is(index, "AUTH") and words_left >= 2) {
            login = call.words[index + 1 ..][0..2].*;
            index += 2;
        } else if (call.is(index, "SETNAME") and words_left >= 1) {
            index += 1;
            client_name = call.words[index];
            if (!client.isPlain(call.words[index])) {
                const message = "ERR Client names cannot contain spaces, newlines or special " ++
                    "characters.";
                return call.fail(message, .{});
            }
        } else return call.fail("ERR Syntax error in HELLO option '{s}'", .{call.words[index]});
    }
    if (login) |words| try access.logIn(call, words[0], words[1]);

    const session = call.client.session;
    const registry = session.client_registry;
    const is_open = call.storage.server.users.default.isOpen();
    if (!is_open and !registry.accountOf(session.client_id).is_logged_in) {
        const message = "NOAUTH HELLO must be called with the client already authenticated, " ++
            "otherwise the HELLO AUTH <user> <pass> option can be used to authenticate the " ++
            "client and select the RESP protocol version at the same time";
        return call.fail(message, .{});
    }
    if (client_name) |name| try registry.setClientName(session.client_id, name);
    if (version) |number| {
        call.reply.is_resp3 = number == 3;
        registry.setProtocol(session.client_id, if (number == 3) .RESP3 else .RESP2);
    }
    try writeServer(call);
}

fn writeServer(call: *Call) !void {
    const session = call.client.session;
    const is_replica = if (session.repl) |repl| repl.role == .replica else false;
    const group = if (session.repl) |repl| repl.group else null;
    const is_in_cluster = group != null and group.?.cluster != null;
    const reply = &call.reply;
    try reply.map(7);
    try reply.texts(&.{ "server", "zoltraak", "version", version_mod.own, "proto" });
    try reply.integer(@as(i64, if (reply.is_resp3) 3 else 2));
    try reply.text("id");
    try reply.integer(session.client_id);
    try reply.texts(&.{ "mode", if (is_in_cluster) "cluster" else "standalone" });
    try reply.texts(&.{ "role", if (is_replica) "replica" else "master", "modules" });
    try reply.array(0);
}
