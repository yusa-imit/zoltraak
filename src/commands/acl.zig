//! ACL: who may do what. `storage/acl.zig` holds the users and says what the rules mean.

const std = @import("std");
const access = @import("access.zig");
const acl = @import("../storage/acl.zig");
const clock = @import("../utils/clock.zig");
const command_keys = @import("command_keys.zig");
const command_table = @import("command_table.zig");
const memory = @import("../storage/memory.zig");
const persistence = @import("../storage/persistence.zig");
const scripting = @import("scripting.zig");
const Call = @import("call.zig").Call;
const ClientRegistry = @import("../storage/clients.zig").ClientRegistry;
const Command = @import("call.zig").Command;
const Kind = @import("../storage/pubsub.zig").Kind;

const Io = std.Io;

pub const commands = [_]struct { []const u8, Command }{
    .{ "ACL", aclCommand },
};

/// Upper bound on the size of a file with users.
const file_size_max = 64 * 1024 * 1024;

const no_file_message = "ERR This Redis instance is not configured to use an ACL file. You may " ++
    "want to specify users via the ACL SETUSER command and then issue a CONFIG REWRITE " ++
    "(assuming you have a Redis configuration file set) in order to store users in the Redis " ++
    "configuration.";

/// ACL CAT | DELUSER | DRYRUN | GENPASS | GETUSER | HELP | LIST | LOAD | LOG | SAVE | SETUSER |
/// USERS | WHOAMI
fn aclCommand(call: *Call) !void {
    const any = std.math.maxInt(usize);
    return scripting.runSubcommand(call, "acl", "ACL", &.{
        .{ "CAT", 2, any, cat },
        .{ "DELUSER", 3, any, deleteUser },
        .{ "DRYRUN", 4, any, dryRun },
        .{ "GENPASS", 2, any, generatePassword },
        .{ "GETUSER", 3, 3, getUser },
        .{ "HELP", 2, 2, help },
        .{ "LIST", 2, 2, list },
        .{ "LOAD", 2, 2, load },
        .{ "LOG", 2, any, log },
        .{ "SAVE", 2, 2, save },
        .{ "SETUSER", 3, any, setUser },
        .{ "USERS", 2, 2, listNames },
        .{ "WHOAMI", 2, 2, whoAmI },
    });
}

fn help(call: *Call) !void {
    const lines = [_][]const u8{
        "ACL <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
        "CAT [<category>]",
        "    The categories, or the commands in one of them.",
        "DELUSER <username> [<username> ...]",
        "    Delete users and end their connections.",
        "DRYRUN <username> <command> [<arg> ...]",
        "    Say whether a user may run a command, without running it.",
        "GETUSER <username>",
        "    Everything about a user.",
        "GENPASS [<bits>]",
        "    A random password, with 256 bits if none are given.",
        "LIST",
        "    All users with their rules.",
        "LOAD",
        "    Take the users from the ACL file.",
        "LOG [<count>|RESET]",
        "    What users were not allowed to do.",
        "SAVE",
        "    Write the users to the ACL file.",
        "SETUSER <username> <rule> [<rule> ...]",
        "    Create or change a user.",
        "USERS",
        "    The names of all users.",
        "WHOAMI",
        "    The user of this connection.",
        "HELP",
        "    Print this help.",
    };
    try call.reply.array(lines.len);
    for (lines) |line| try call.reply.word(line);
}

fn failForm(call: *Call, comptime name: []const u8) Call.Error {
    return call.fail("ERR unknown subcommand or wrong number of arguments for '" ++ name ++
        "'. Try ACL HELP.", .{});
}

fn whoAmI(call: *Call) !void {
    try call.reply.text(access.userOf(call).name);
}

fn listNames(call: *Call) !void {
    const users = try call.storage.server.users.sorted(call.arena);
    try call.reply.array(users.len);
    for (users) |user| try call.reply.text(user.name);
}

fn list(call: *Call) !void {
    const users = try call.storage.server.users.sorted(call.arena);
    try call.reply.array(users.len);
    for (users) |user| try writeText(call, user, acl.User.write);
}

/// Reply with a text that a function writes.
fn writeText(
    call: *Call,
    of: anytype,
    write: *const fn (@TypeOf(of), *Io.Writer) anyerror!void,
) !void {
    var text: Io.Writer.Allocating = .init(call.arena);
    try write(of, &text.writer);
    try call.reply.text(text.written());
}

/// ACL SETUSER username [rule ...]
fn setUser(call: *Call) !void {
    const name = call.words[2];
    for (name) |byte| if (byte == 0 or std.ascii.isWhitespace(byte)) {
        return call.fail("ERR Usernames can't contain spaces or null characters", .{});
    };
    const rules = try acl.mergeSelectors(call.arena, call.words[3..]);
    if (rules.unmatched) |index| {
        return call.fail("ERR Unmatched parenthesis in acl selector starting at '{s}'.", .{
            call.words[3 + index],
        });
    }
    const users = &call.storage.server.users;
    if (try users.change(name, rules.words)) |problem| {
        return call.fail("ERR Error in ACL SETUSER modifier '{s}': {s}", .{
            rules.words[problem.index], acl.describe(problem.reason),
        });
    }
    try endForbiddenListening(call, users.get(name).?);
    try call.reply.ok();
}

/// Whoever listens to a channel that the user may not listen to any more has to go.
fn endForbiddenListening(call: *Call, user: *acl.User) !void {
    const registry = call.client.session.client_registry;
    const is_default = user == call.storage.server.users.default;
    const ids = try registry.clientsOf(call.arena, if (is_default) null else user);
    next: for (ids) |id| {
        for ([_]Kind{ .channel, .shard, .pattern }) |kind| {
            for (call.client.pubsub.namesOf(id, kind)) |channel| {
                if (user.mayListen(channel, kind == .pattern)) continue;
                try registry.markClientForKill(id, call.client.id);
                continue :next;
            }
        }
    }
}

/// ACL DELUSER username [username ...]
fn deleteUser(call: *Call) !void {
    const users = &call.storage.server.users;
    for (call.words[2..]) |name| if (std.mem.eql(u8, name, acl.default_name)) {
        return call.fail("ERR The 'default' user cannot be removed", .{});
    };
    var count: usize = 0;
    for (call.words[2..]) |name| {
        const user = users.get(name) orelse continue;
        try call.client.session.client_registry.endUser(user, call.client.id);
        users.remove(user);
        count += 1;
    }
    try call.reply.integer(count);
}

/// ACL GETUSER username
fn getUser(call: *Call) !void {
    const reply = &call.reply;
    const user = call.storage.server.users.get(call.words[2]) orelse return reply.nothing();
    try reply.map(6);
    try reply.text("flags");
    var flags: std.ArrayList([]const u8) = .empty;
    try flags.append(call.arena, if (user.is_enabled) "on" else "off");
    if (user.needs_no_password) try flags.append(call.arena, "nopass");
    switch (user.sanitizing) {
        .unsaid => {},
        .skip => try flags.append(call.arena, "skip-sanitize-payload"),
        .sanitize => try flags.append(call.arena, "sanitize-payload"),
    }
    try reply.set(flags.items.len);
    try reply.texts(flags.items);
    try reply.text("passwords");
    try reply.array(user.passwords.items.len);
    for (user.passwords.items) |*password| try reply.text(password);
    try writePermissions(call, &user.main);
    try reply.text("selectors");
    try reply.array(user.selectors.items.len);
    for (user.selectors.items) |*selector| {
        try reply.map(3);
        try writePermissions(call, selector);
    }
}

fn writePermissions(call: *Call, permissions: *const acl.Permissions) !void {
    try call.reply.text("commands");
    try writeText(call, permissions, acl.Permissions.writeCommands);
    try call.reply.text("keys");
    try writeText(call, permissions, acl.Permissions.writeKeys);
    try call.reply.text("channels");
    try writeText(call, permissions, acl.Permissions.writeChannels);
}

/// ACL CAT [category]
fn cat(call: *Call) !void {
    if (call.words.len > 3) return failForm(call, "CAT");
    var names: std.StringArrayHashMapUnmanaged(void) = .empty;
    if (call.words.len == 2) {
        for (command_table.all) |*command| for (command.categories) |category| {
            try names.put(call.arena, category[1..], {});
        };
    } else {
        const category = try std.mem.concat(call.arena, u8, &.{ "@", call.words[2] });
        for (command_table.all) |*command| {
            if (command.isIn(category)) try names.put(call.arena, command.name, {});
            for (command.subcommands) |*subcommand| {
                if (subcommand.isIn(category)) try names.put(call.arena, subcommand.name, {});
            }
        }
        if (!acl.isCategory(category)) {
            return call.fail("ERR Unknown category '{s}'", .{call.words[2]});
        }
    }
    try call.reply.array(names.count());
    try call.reply.texts(names.keys());
}

/// ACL LOG [count | RESET]
fn log(call: *Call) !void {
    if (call.words.len > 3) return failForm(call, "LOG");
    const acl_log = &call.storage.server.acl_log;
    if (call.is(2, "RESET")) {
        acl_log.clear();
        return call.reply.ok();
    }
    const wanted = if (call.words.len == 3) try call.integer(2) else 10;
    const count = @min(acl_log.entries.items.len, std.math.lossyCast(usize, wanted));
    const now_ms = clock.awake_ms(call.storage.io);
    const reply = &call.reply;
    try reply.array(count);
    for (0..count) |index| {
        const entry = &acl_log.entries.items[acl_log.entries.items.len - 1 - index];
        const event = &entry.event;
        try reply.map(7);
        try reply.text("count");
        try reply.integer(entry.count);
        try reply.texts(&.{ "reason", @tagName(event.reason), "context", @tagName(event.context) });
        try reply.texts(&.{ "object", event.object, "username", event.username, "age-seconds" });
        const age_ms: f64 = @floatFromInt(@max(0, now_ms - event.time_ms));
        try reply.double(age_ms / 1000);
        try reply.texts(&.{ "client-info", event.client });
    }
}

/// ACL GENPASS [bits]
fn generatePassword(call: *Call) !void {
    if (call.words.len > 3) return failForm(call, "GENPASS");
    const bits_max = 4096;
    const bits = if (call.words.len == 3) try call.integer(2) else 256;
    if (bits <= 0 or bits > bits_max) {
        const message = "ERR ACL GENPASS argument must be the number of bits for the output " ++
            "password, a positive number up to 4096";
        return call.fail(message, .{});
    }
    var bytes: [bits_max / 8]u8 = undefined;
    try call.storage.io.randomSecure(&bytes);
    const digits = std.fmt.bytesToHex(bytes, .lower);
    const digits_count: usize = @intCast(@divFloor(bits + 3, 4));
    try call.reply.text(digits[0..digits_count]);
}

/// ACL DRYRUN username command [arg ...]
fn dryRun(call: *Call) !void {
    const user = call.storage.server.users.get(call.words[2]) orelse
        return call.fail("ERR User '{s}' not found", .{call.words[2]});
    const words = call.words[3..];
    const command = command_table.findCalled(words) orelse
        return call.fail("ERR Command '{s}' not found", .{words[0]});
    if (!command.takes(words.len)) {
        return call.fail("ERR wrong number of arguments for '{s}' command", .{command.name});
    }
    const denial = user.check(&.{
        .command = command,
        .words = words,
        .keys = try command_keys.find(call.arena, words),
    }) orelse return call.reply.ok();
    const start = "This user has no permissions to ";
    try call.reply.text(try switch (denial) {
        .command => std.fmt.allocPrint(call.arena, start ++ "run the '{s}' command", .{
            command.name,
        }),
        inline else => |index| std.fmt.allocPrint(call.arena, start ++ "access the '{s}' {t}", .{
            words[index], denial,
        }),
    });
}

/// The path of the file with the users, or null if there is none.
fn filePath(arena: std.mem.Allocator, storage: *memory.Storage) !?[]const u8 {
    const path = try storage.server.config.text(arena, "aclfile") orelse return null;
    return if (path.len > 0) path else null;
}

fn save(call: *Call) !void {
    const path = try filePath(call.arena, call.storage) orelse
        return call.fail(no_file_message, .{});
    var text: Io.Writer.Allocating = .init(call.arena);
    try call.storage.server.users.write(call.arena, &text.writer);
    persistence.replaceFile(call.storage.io, path, text.written()) catch |err| {
        std.log.err("could not write the users to '{s}': {t}", .{ path, err });
        return call.fail("ERR There was an error trying to save the ACLs. Please check the " ++
            "server logs for more information", .{});
    };
    try call.reply.ok();
}

fn load(call: *Call) !void {
    const path = try filePath(call.arena, call.storage) orelse
        return call.fail(no_file_message, .{});
    var problems: Io.Writer.Allocating = .init(call.arena);
    const registry = call.client.session.client_registry;
    if (!try loadFile(call.arena, call.storage, registry, call.client.id, path, &problems.writer)) {
        return call.fail("ERR {s}", .{problems.written()});
    }
    try call.reply.ok();
}

/// Take the users from a file, instead of those that are there. If anything is wrong with it, that
/// goes to `problems`, and nothing changes. Nobody goes on as one of the users before, but for the
/// default one.
pub fn loadFile(
    arena: std.mem.Allocator,
    storage: *memory.Storage,
    registry: *ClientRegistry,
    caller_id: ?u64,
    path: []const u8,
    problems: *Io.Writer,
) !bool {
    const limit: Io.Limit = .limited(file_size_max);
    const text = Io.Dir.cwd().readFileAlloc(storage.io, path, arena, limit) catch |err| {
        try problems.print("Error loading ACLs, opening file '{s}': {t}", .{ path, err });
        return false;
    };
    const users = &storage.server.users;
    var read = try users.parse(arena, text, path, problems) orelse {
        try problems.writeAll("WARNING: ACL errors detected, no change to the previously " ++
            "active ACL rules was performed");
        return false;
    };
    errdefer read.deinit();
    for (try users.sorted(arena)) |user| {
        if (user != users.default) try registry.endUser(user, caller_id);
    }
    users.replace(&read);
    return true;
}
