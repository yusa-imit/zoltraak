//! CLIENT: what the server knows of the connections of clients, and how it treats them.
//! `storage/clients.zig` holds them, and `storage/tracking.zig` holds which keys they have copies
//! of.

const std = @import("std");
const clients = @import("../storage/clients.zig");
const clock = @import("../utils/clock.zig");
const memory = @import("../storage/memory.zig");
const numbers = @import("../utils/numbers.zig");
const tracking_mod = @import("../storage/tracking.zig");
const Call = @import("call.zig").Call;
const Command = @import("call.zig").Command;
const Reply = @import("../protocol/reply.zig").Reply;
const ServerState = @import("../storage/server_state.zig").ServerState;
const UnblockMode = @import("../storage/blocking.zig").UnblockMode;

const Allocator = std.mem.Allocator;
const Io = std.Io;

pub const ClientRegistry = clients.ClientRegistry;
pub const RespProtocol = clients.RespProtocol;

pub const commands = [_]struct { []const u8, Command }{
    .{ "CLIENT", client },
};

/// The table of commands says how many words each of them takes, but for PAUSE and UNBLOCK.
const subcommands = std.StaticStringMapWithEql(
    Command,
    std.static_string_map.eqlAsciiIgnoreCase,
).initComptime(.{
    .{ "CACHING", caching },
    .{ "GETNAME", getName },
    .{ "GETREDIR", getRedirect },
    .{ "HELP", help },
    .{ "ID", id },
    .{ "INFO", info },
    .{ "KILL", kill },
    .{ "LIST", list },
    .{ "NO-EVICT", noEvict },
    .{ "NO-TOUCH", noTouch },
    .{ "PAUSE", pause },
    .{ "REPLY", reply },
    .{ "SETINFO", setInfo },
    .{ "SETNAME", setName },
    .{ "TRACKING", tracking },
    .{ "TRACKINGINFO", trackingInfo },
    .{ "UNBLOCK", unblock },
    .{ "UNPAUSE", unpause },
});

fn client(call: *Call) !void {
    const subcommand = subcommands.get(call.words[1]) orelse return failForm(call);
    try subcommand(call);
}

fn failForm(call: *Call) Call.Error {
    return call.fail("ERR unknown subcommand or wrong number of arguments for '{s}'. " ++
        "Try CLIENT HELP.", .{call.words[1][0..@min(call.words[1].len, 128)]});
}

fn registryOf(call: *const Call) *ClientRegistry {
    return call.client.session.client_registry;
}

fn trackingOf(call: *const Call) *tracking_mod.Tracking {
    return &call.storage.server.tracking;
}

/// CLIENT ID
fn id(call: *Call) !void {
    try call.reply.integer(call.client.id);
}

/// CLIENT GETNAME
fn getName(call: *Call) !void {
    const name = try registryOf(call).nameOf(call.arena, call.client.id);
    if (name.len > 0) try call.reply.text(name) else try call.reply.nothing();
}

/// CLIENT SETNAME name
fn setName(call: *Call) !void {
    const name = call.words[2];
    if (!isPlain(name)) {
        return call.fail("ERR Client names cannot contain spaces, newlines or special " ++
            "characters.", .{});
    }
    try registryOf(call).setText(call.client.id, .name, name);
    try call.reply.ok();
}

/// Whether a text spoils no line of CLIENT LIST.
pub fn isPlain(text: []const u8) bool {
    for (text) |byte| if (byte < '!' or byte > '~') return false;
    return true;
}

/// CLIENT SETINFO LIB-NAME|LIB-VER value
fn setInfo(call: *Call) !void {
    const which: clients.Text = if (call.is(2, "LIB-NAME"))
        .lib_name
    else if (call.is(2, "LIB-VER"))
        .lib_ver
    else
        return call.fail("ERR Unrecognized option '{s}'", .{call.words[2]});
    if (!isPlain(call.words[3])) {
        const message = "ERR {s} cannot contain spaces, newlines or special characters.";
        return call.fail(message, .{call.words[2]});
    }
    try registryOf(call).setText(call.client.id, which, call.words[3]);
    try call.reply.ok();
}

/// CLIENT INFO
fn info(call: *Call) !void {
    const line = try describe(call.arena, call.storage, registryOf(call), call.client.id);
    try call.reply.verbatim(try std.mem.concat(call.arena, u8, &.{ line, "\n" }));
}

/// The line of a client in CLIENT LIST. Empty if it is gone.
pub fn describe(
    arena: Allocator,
    storage: *memory.Storage,
    registry: *ClientRegistry,
    client_id: u64,
) ![]const u8 {
    const known = try registry.find(arena, client_id) orelse return "";
    var line: Io.Writer.Allocating = .init(arena);
    try writeLine(&line.writer, storage, &known);
    return line.written();
}

fn writeLine(writer: *Io.Writer, storage: *memory.Storage, known: *const clients.Client) !void {
    var details: clients.Details = .{
        .is_blocked = if (storage.turn) |turn| turn.isWaiting(known.id) else false,
    };
    if (storage.server.tracking.find(known.id)) |tracked| {
        details.is_tracking = true;
        details.is_broadcast = tracked.options.is_broadcast;
        details.has_broken_redirect = tracked.has_broken_redirect;
        details.redirect = @intCast(tracked.options.redirect);
    }
    try clients.writeLine(writer, known, details, clock.unix_ms(storage.io));
}

/// CLIENT LIST [TYPE normal|master|replica|pubsub | ID client-id [client-id ...]]
fn list(call: *Call) !void {
    const count = call.words.len;
    var lines: Io.Writer.Allocating = .init(call.arena);
    const all = try registryOf(call).snapshot(call.arena);
    if (count > 3 and call.is(2, "ID")) {
        for (call.words[3..]) |word| {
            const wanted = numbers.parseInt(i64, word) catch
                return call.fail("ERR Invalid client ID", .{});
            for (all) |*known| if (known.id == wanted) {
                try writeLine(&lines.writer, call.storage, known);
                try lines.writer.writeByte('\n');
            };
        }
    } else {
        const wanted: ?clients.Kind = if (count == 4 and call.is(2, "TYPE"))
            try parseKind(call, call.words[3])
        else if (count == 2) null else return call.failSyntax();
        for (all) |*known| {
            if (wanted) |kind| if (known.kind() != kind) continue;
            try writeLine(&lines.writer, call.storage, known);
            try lines.writer.writeByte('\n');
        }
    }
    try call.reply.verbatim(lines.written());
}

fn parseKind(call: *Call, word: []const u8) !clients.Kind {
    return clients.Kind.parse(word) orelse
        call.fail("ERR Unknown client type '{s}'", .{word});
}

/// Which clients CLIENT KILL ends.
const Filter = struct {
    id: ?i64 = null,
    addr: ?[]const u8 = null,
    laddr: ?[]const u8 = null,
    /// The name of a user that there is.
    username: ?[]const u8 = null,
    kind: ?clients.Kind = null,
    /// In seconds.
    age_min: ?i64 = null,
    spares_caller: bool = true,

    fn accepts(self: *const Filter, known: *const clients.Client, now_ms: i64) bool {
        if (self.id) |wanted| if (known.id != wanted) return false;
        if (self.addr) |addr| if (!std.mem.eql(u8, known.addr, addr)) return false;
        if (self.laddr) |laddr| if (!std.mem.eql(u8, known.laddr, laddr)) return false;
        if (self.username) |name| if (!std.mem.eql(u8, known.username(), name)) return false;
        if (self.kind) |kind| if (known.kind() != kind) return false;
        const age = @divFloor(now_ms - known.connected_ms, 1000);
        return if (self.age_min) |age_min| age >= age_min else true;
    }
};

/// CLIENT KILL address
/// CLIENT KILL [ID client-id] [ADDR address] [LADDR address] [USER name] [TYPE type]
/// [MAXAGE seconds] [SKIPME yes|no]
fn kill(call: *Call) !void {
    const is_old_form = call.words.len == 3;
    const filter: Filter = if (is_old_form)
        .{ .addr = call.words[2], .spares_caller = false }
    else
        try parseFilter(call);
    const registry = registryOf(call);
    const now_ms = clock.unix_ms(call.storage.io);
    var killed_count: usize = 0;
    for (try registry.snapshot(call.arena)) |*known| {
        if (filter.spares_caller and known.id == call.client.id) continue;
        if (!filter.accepts(known, now_ms)) continue;
        try registry.markClientForKill(known.id, call.client.id);
        killed_count += 1;
    }
    if (!is_old_form) return call.reply.integer(killed_count);
    if (killed_count == 0) return call.fail("ERR No such client", .{});
    try call.reply.ok();
}

fn parseFilter(call: *Call) !Filter {
    var filter: Filter = .{};
    var index: usize = 2;
    while (index < call.words.len) : (index += 2) {
        if (index + 1 == call.words.len) return call.failSyntax();
        const word = call.words[index + 1];
        if (call.is(index, "ID")) {
            const message = "client-id should be greater than 0";
            filter.id = @intCast(try call.integerFrom(index + 1, 1, message));
        } else if (call.is(index, "TYPE")) {
            filter.kind = try parseKind(call, word);
        } else if (call.is(index, "ADDR")) {
            filter.addr = word;
        } else if (call.is(index, "LADDR")) {
            filter.laddr = word;
        } else if (call.is(index, "USER")) {
            filter.username = word;
            const users = &call.storage.server.users;
            if (users.get(word) == null) return call.fail("ERR No such user '{s}'", .{word});
        } else if (call.is(index, "MAXAGE")) {
            const message = "maxage should be greater than 0";
            filter.age_min = @intCast(try call.integerFrom(index + 1, 1, message));
        } else if (call.is(index, "SKIPME")) {
            filter.spares_caller = try parseSwitch(call, index + 1, "YES", "NO");
        } else return call.failSyntax();
    }
    return filter;
}

fn parseSwitch(call: *Call, index: usize, yes: []const u8, no: []const u8) !bool {
    if (call.is(index, yes)) return true;
    if (call.is(index, no)) return false;
    return call.failSyntax();
}

/// CLIENT NO-EVICT ON|OFF
fn noEvict(call: *Call) !void {
    registryOf(call).setNoEvict(call.client.id, try parseSwitch(call, 2, "ON", "OFF"));
    try call.reply.ok();
}

/// CLIENT NO-TOUCH ON|OFF
fn noTouch(call: *Call) !void {
    registryOf(call).setNoTouch(call.client.id, try parseSwitch(call, 2, "ON", "OFF"));
    try call.reply.ok();
}

/// CLIENT PAUSE timeout [WRITE|ALL]
fn pause(call: *Call) !void {
    if (call.words.len > 4) return failForm(call);
    const wanted: clients.Pause = if (call.words.len == 3 or call.is(3, "ALL"))
        .all
    else if (call.is(3, "WRITE"))
        .writes
    else
        return call.fail("ERR CLIENT PAUSE mode must be WRITE or ALL", .{});
    const duration_ms = numbers.parseInt(i64, call.words[2]) catch
        return call.fail("ERR timeout is not an integer or out of range", .{});
    if (duration_ms < 0) return call.fail("ERR timeout is negative", .{});
    // Only a restart would end it, as UNPAUSE has to wait as well
    if (duration_ms > std.math.maxInt(i64) - clock.unix_ms(call.storage.io))
        return call.fail("ERR timeout is out of range", .{});
    registryOf(call).pauseClients(duration_ms, wanted);
    try call.reply.ok();
}

/// CLIENT UNPAUSE
fn unpause(call: *Call) !void {
    registryOf(call).unpauseClients();
    try call.reply.ok();
}

/// CLIENT UNBLOCK client-id [TIMEOUT|ERROR]
fn unblock(call: *Call) !void {
    if (call.words.len > 4) return failForm(call);
    const mode: UnblockMode = if (call.words.len == 3 or call.is(3, "TIMEOUT"))
        .timeout
    else if (call.is(3, "ERROR"))
        .error_mode
    else
        return call.fail("ERR CLIENT UNBLOCK reason should be TIMEOUT or ERROR", .{});
    const wanted = std.math.cast(u64, try call.integer(2)) orelse 0;
    const turn = call.storage.turn orelse return call.reply.yes(false);
    try call.reply.yes(turn.unblock(wanted, mode));
}

/// CLIENT REPLY ON|OFF|SKIP. The server leaves the reply out that this has forbidden.
fn reply(call: *Call) !void {
    const registry = registryOf(call);
    if (call.is(2, "ON")) {
        registry.setSilence(call.client.id, .on);
    } else if (call.is(2, "OFF")) {
        registry.setSilence(call.client.id, .off);
    } else if (call.is(2, "SKIP")) {
        registry.setSilence(call.client.id, .skip);
    } else return call.failSyntax();
    try call.reply.ok();
}

/// CLIENT TRACKING ON|OFF [REDIRECT client-id] [PREFIX prefix [PREFIX prefix ...]] [BCAST]
/// [OPTIN] [OPTOUT] [NOLOOP]
fn tracking(call: *Call) !void {
    const wanted = try parseTracking(call);
    const tracked = trackingOf(call);
    if (try parseSwitch(call, 2, "ON", "OFF")) {
        try checkTracking(call, &wanted);
        try tracked.enable(call.client.id, wanted.options, wanted.prefixes);
    } else tracked.disable(call.client.id);
    try call.reply.ok();
}

const WantedTracking = struct {
    options: tracking_mod.Options = .{},
    /// OPTIN and OPTOUT are both given.
    has_both_choices: bool = false,
    prefixes: []const []const u8 = &.{},
};

fn parseTracking(call: *Call) !WantedTracking {
    var wanted: WantedTracking = .{};
    var prefixes: std.ArrayList([]const u8) = .empty;
    var index: usize = 3;
    while (index < call.words.len) : (index += 1) {
        const has_value = index + 1 < call.words.len;
        if (call.is(index, "REDIRECT") and has_value) {
            index += 1;
            if (wanted.options.redirect != 0) {
                const message = "ERR A client can only redirect to a single other client";
                return call.fail(message, .{});
            }
            wanted.options.redirect = std.math.cast(u64, try call.integer(index)) orelse 0;
            if (!registryOf(call).contains(wanted.options.redirect)) {
                const message = "ERR The client ID you want redirect to does not exist";
                return call.fail(message, .{});
            }
        } else if (call.is(index, "PREFIX") and has_value) {
            index += 1;
            try prefixes.append(call.arena, call.words[index]);
        } else if (call.is(index, "BCAST")) {
            wanted.options.is_broadcast = true;
        } else if (call.is(index, "OPTIN")) {
            wanted.has_both_choices = wanted.options.choice == .opt_out;
            wanted.options.choice = .opt_in;
        } else if (call.is(index, "OPTOUT")) {
            wanted.has_both_choices = wanted.options.choice == .opt_in;
            wanted.options.choice = .opt_out;
        } else if (call.is(index, "NOLOOP")) {
            wanted.options.is_noloop = true;
        } else return call.failSyntax();
    }
    wanted.prefixes = prefixes.items;
    return wanted;
}

/// Whether the options fit together, and to what the client has now.
fn checkTracking(call: *Call, wanted: *const WantedTracking) !void {
    const options = &wanted.options;
    if (!options.is_broadcast and wanted.prefixes.len > 0) {
        return call.fail("ERR PREFIX option requires BCAST mode to be enabled", .{});
    }
    const before = if (trackingOf(call).find(call.client.id)) |known| known.options else null;
    const advice = " before disabling tracking for this client, and then re-enabling it with a " ++
        "different mode.";
    if (before) |known| if (known.is_broadcast != options.is_broadcast) {
        return call.fail("ERR You can't switch BCAST mode on/off" ++ advice, .{});
    };
    if (options.is_broadcast and options.choice != .all) {
        return call.fail("ERR OPTIN and OPTOUT are not compatible with BCAST", .{});
    }
    if (wanted.has_both_choices) {
        return call.fail("ERR You can't specify both OPTIN mode and OPTOUT mode", .{});
    }
    if (before) |known| {
        const has_both = known.choice != .all and options.choice != .all;
        if (has_both and known.choice != options.choice) {
            return call.fail("ERR You can't switch OPTIN/OPTOUT mode" ++ advice, .{});
        }
    }
    try checkPrefixes(call, wanted.prefixes);
}

fn checkPrefixes(call: *Call, wanted: []const []const u8) !void {
    const known = try trackingOf(call).prefixesOf(call.arena, call.client.id);
    const overlap = tracking_mod.findOverlap(known, wanted) orelse return;
    return call.fail("ERR Prefix '{s}' overlaps with {s} prefix '{s}'. Prefixes for a single " ++
        "client must not overlap.", .{
        overlap.prefix,
        if (overlap.is_known) "an existing" else "another provided",
        overlap.other,
    });
}

/// CLIENT CACHING YES|NO
fn caching(call: *Call) !void {
    const known = trackingOf(call).find(call.client.id) orelse {
        return call.fail("ERR CLIENT CACHING can be called only when the client is in tracking " ++
            "mode with OPTIN or OPTOUT mode enabled", .{});
    };
    const is_yes = try parseSwitch(call, 2, "YES", "NO");
    if (is_yes and known.options.choice != .opt_in) {
        return call.fail("ERR CLIENT CACHING YES is only valid when tracking is enabled in " ++
            "OPTIN mode.", .{});
    }
    if (!is_yes and known.options.choice != .opt_out) {
        return call.fail("ERR CLIENT CACHING NO is only valid when tracking is enabled in " ++
            "OPTOUT mode.", .{});
    }
    known.is_caching_given = true;
    try call.reply.ok();
}

/// CLIENT GETREDIR
fn getRedirect(call: *Call) !void {
    try writeRedirect(call, trackingOf(call).find(call.client.id));
}

fn writeRedirect(call: *Call, tracked: ?*const tracking_mod.Client) !void {
    const redirect: i64 = if (tracked) |known| @intCast(known.options.redirect) else -1;
    try call.reply.integer(redirect);
}

/// CLIENT TRACKINGINFO
fn trackingInfo(call: *Call) !void {
    const tracked = trackingOf(call).find(call.client.id);
    var flags: std.ArrayList([]const u8) = .empty;
    try flags.append(call.arena, if (tracked == null) "off" else "on");
    if (tracked) |known| {
        const options = &known.options;
        const is_in = options.choice == .opt_in;
        const is_out = options.choice == .opt_out;
        for ([_]struct { bool, []const u8 }{
            .{ options.is_broadcast, "bcast" },
            .{ is_in, "optin" },
            .{ is_in and known.is_caching_given, "caching-yes" },
            .{ is_out, "optout" },
            .{ is_out and known.is_caching_given, "caching-no" },
            .{ options.is_noloop, "noloop" },
            .{ known.has_broken_redirect, "broken_redirect" },
        }) |flag| if (flag[0]) try flags.append(call.arena, flag[1]);
    }
    try call.reply.map(3);
    try call.reply.text("flags");
    try call.reply.set(flags.items.len);
    try call.reply.texts(flags.items);
    try call.reply.text("redirect");
    try writeRedirect(call, tracked);
    try call.reply.text("prefixes");
    const prefixes = try trackingOf(call).prefixesOf(call.arena, call.client.id);
    try call.reply.array(prefixes.len);
    try call.reply.texts(prefixes);
}

/// Bytes that a client gets without having asked for them.
pub const Push = struct { to: u64, bytes: []const u8 };

/// What tells clients which keys they have to forget now.
pub fn takeNews(
    arena: Allocator,
    state: *ServerState,
    registry: *ClientRegistry,
) ![]const Push {
    var pushes: std.ArrayList(Push) = .empty;
    for (try state.tracking.news(arena)) |message| {
        const tracked = state.tracking.find(message.client) orelse continue;
        const redirect = tracked.options.redirect;
        const is_redirected = redirect != tracking_mod.nobody;
        const is_broken = is_redirected and !registry.contains(redirect);
        if (is_broken) tracked.has_broken_redirect = true;
        const to = if (is_redirected and !is_broken) redirect else message.client;
        const is_resp3 = registry.getProtocol(to) == .RESP3;
        // In RESP2 only a client that listens can tell a message from a reply
        if (!is_resp3 and (!is_redirected or is_broken or !registry.listens(to))) continue;
        var push: Reply = .{ .gpa = arena, .is_resp3 = is_resp3 };
        if (is_broken) {
            try push.push(2);
            try push.text("tracking-redir-broken");
            try push.integer(redirect);
        } else {
            try push.push(if (is_resp3) 2 else 3);
            const start = [_][]const u8{ "message", tracking_mod.channel_name };
            try push.texts(if (is_resp3) &.{"invalidate"} else &start);
            if (message.keys) |keys| {
                try push.array(keys.len);
                try push.texts(keys);
            } else try push.nothing();
        }
        try pushes.append(arena, .{ .to = to, .bytes = push.bytes.items });
    }
    state.tracking.forgetNews();
    return pushes.items;
}

fn help(call: *Call) !void {
    const lines = [_][]const u8{
        "CLIENT <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
        "CACHING (YES|NO)",
        "    Whether the server remembers the keys of the next command, with OPTIN or OPTOUT.",
        "GETNAME",
        "    The name of the connection.",
        "GETREDIR",
        "    The client that is told about changed keys instead, or 0. -1 without tracking.",
        "ID",
        "    The ID of the connection.",
        "INFO",
        "    Information about the connection.",
        "KILL <ip:port>",
        "    End the connection from an address.",
        "KILL <option> <value> [<option> <value> [...]]",
        "    End connections. Options are:",
        "    * ADDR (<ip:port>|<unixsocket>:0)",
        "    * LADDR (<ip:port>|<unixsocket>:0)",
        "    * TYPE (NORMAL|MASTER|REPLICA|PUBSUB)",
        "    * USER <username>",
        "    * ID <client-id>",
        "    * MAXAGE <seconds>",
        "      Only those that have been there for so long.",
        "    * SKIPME (YES|NO)",
        "      Whether to leave this connection out (default: yes).",
        "LIST [options ...]",
        "    Information about the connections. Options are:",
        "    * TYPE (NORMAL|MASTER|REPLICA|PUBSUB)",
        "    * ID <client-id> [<client-id> [...]]",
        "NO-EVICT (ON|OFF)",
        "    Never end the connection to save memory.",
        "NO-TOUCH (ON|OFF)",
        "    Commands of the connection do not count as a use of their keys.",
        "PAUSE <timeout> [WRITE|ALL]",
        "    Let all commands wait (default), or only those that write, for a number of",
        "    milliseconds.",
        "REPLY (ON|OFF|SKIP)",
        "    Whether the connection gets replies. SKIP leaves out only the next one.",
        "SETINFO (LIB-NAME|LIB-VER) <value>",
        "    Say which library the connection is made with.",
        "SETNAME <name>",
        "    Give the connection a name.",
        "TRACKING (ON|OFF) [REDIRECT <id>] [BCAST] [PREFIX <prefix> [...]]",
        "         [OPTIN] [OPTOUT] [NOLOOP]",
        "    Tell the client when keys change of which it may have a copy.",
        "TRACKINGINFO",
        "    How the server tracks the keys of the connection.",
        "UNBLOCK <clientid> [TIMEOUT|ERROR]",
        "    End the wait of a blocking command of another client.",
        "UNPAUSE",
        "    End what PAUSE has started.",
        "HELP",
        "    Print this help.",
    };
    try call.reply.array(lines.len);
    for (lines) |line| try call.reply.word(line);
}
