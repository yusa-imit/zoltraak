//! Whether a client may run a command: whether it has to log in first, and what its user may do.

const std = @import("std");
const acl = @import("../storage/acl.zig");
const acl_log = @import("../storage/acl_log.zig");
const clock = @import("../utils/clock.zig");
const command_keys = @import("command_keys.zig");
const command_table = @import("command_table.zig");
const memory = @import("../storage/memory.zig");
const Call = @import("call.zig").Call;
const client = @import("client.zig");
const ClientRegistry = @import("../storage/clients.zig").ClientRegistry;
const TxState = @import("transactions.zig").TxState;

const Allocator = std.mem.Allocator;

pub const no_login_message = "NOAUTH Authentication required.";
pub const wrong_password_message =
    "WRONGPASS invalid username-password pair or user is disabled.";

/// Who wants to run a command, and where.
pub const Source = struct {
    registry: *ClientRegistry,
    client_id: u64,
    context: Context,

    pub const Context = enum { toplevel, multi, exec, script };

    pub fn init(registry: *ClientRegistry, client_id: u64, tx: *const TxState) Source {
        const context: Context = if (tx.is_in_script)
            .script
        else if (tx.is_in_exec) .exec else if (tx.active) .multi else .toplevel;
        return .{ .registry = registry, .client_id = client_id, .context = context };
    }
};

/// What to answer to a command that can do harm if the server was not started for it, or null. The
/// words are a command that there is.
pub fn refuseHarmful(
    storage: *const memory.Storage,
    source: Source,
    words: []const []const u8,
) ?[]const u8 {
    const permission, const message = if (std.ascii.eqlIgnoreCase(words[0], "DEBUG"))
        .{ storage.config.debug_permission, comptime harmMessage("DEBUG", "debug") }
    else if (std.ascii.eqlIgnoreCase(words[0], "MODULE") and !isHarmlessOfModule(words))
        .{ storage.config.module_permission, comptime harmMessage("MODULE", "module") }
    else
        return null;
    const is_allowed = switch (permission) {
        .no => false,
        .yes => true,
        .local => source.registry.isLocal(source.client_id),
    };
    return if (is_allowed) null else message;
}

fn isHarmlessOfModule(words: []const []const u8) bool {
    if (words.len < 2) return true;
    return std.ascii.eqlIgnoreCase(words[1], "LIST") or std.ascii.eqlIgnoreCase(words[1], "HELP");
}

fn harmMessage(comptime command: []const u8, comptime name: []const u8) []const u8 {
    return "ERR " ++ command ++ " command not allowed. If the enable-" ++ name ++ "-command " ++
        "option is set to \"local\", you can run it from a local connection, otherwise you " ++
        "need to set this option in the configuration file, and then restart the server.";
}

/// What to answer instead of running a command, allocated with `gpa`, or null if it may run. What
/// a user is not allowed to do goes to the log.
pub fn refuse(
    gpa: Allocator,
    storage: *memory.Storage,
    source: Source,
    words: []const []const u8,
) !?[]const u8 {
    const command = command_table.findCalled(words);
    if (command) |found| if (acl.isFree(found)) return null;
    const account = source.registry.accountOf(source.client_id);
    if (account.is_primary) return null;
    const server = storage.server;
    if (!account.is_logged_in and !server.users.default.isOpen()) {
        return try gpa.dupe(u8, no_login_message);
    }
    const user = account.user orelse server.users.default;
    if (user.is_free) return null;

    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const keys = try command_keys.find(arena, words);
    const denial = user.check(&.{ .command = command, .words = words, .keys = keys }) orelse
        return null;
    const name = if (command) |found| found.name else words[0];
    try note(arena, storage, source, .{
        .reason = switch (denial) {
            .command => .command,
            .key => .key,
            .channel => .channel,
        },
        .username = user.name,
        .object = switch (denial) {
            .command => name,
            inline else => |index| words[index],
        },
    });
    return try describe(gpa, source.context, denial, name);
}

fn describe(
    gpa: Allocator,
    context: Source.Context,
    denial: std.meta.Tag(acl.Denial),
    name: []const u8,
) ![]const u8 {
    switch (context) {
        .toplevel, .multi => {
            const start = "NOPERM this user has no permissions to ";
            return switch (denial) {
                .command => std.fmt.allocPrint(gpa, start ++ "run the '{s}' command", .{name}),
                .key => gpa.dupe(u8, start ++ "access one of the keys used as arguments"),
                .channel => gpa.dupe(u8, start ++ "access one of the channels used as arguments"),
            };
        },
        .exec => {
            const start = "NOPERM ACLs rules changed between the moment the transaction was " ++
                "accumulated and the EXEC call. This command is no longer allowed for the " ++
                "following reason: ";
            return gpa.dupe(u8, switch (denial) {
                .command => start ++ "no permission to execute the command or subcommand",
                .key => start ++ "no permission to touch the specified keys",
                .channel => start ++
                    "no permission to access one of the channels used as arguments",
            });
        },
        .script => {
            const start = "ERR The user executing the script can't ";
            return gpa.dupe(u8, switch (denial) {
                .command => start ++ "run this command or subcommand",
                .key => start ++ "access at least one of the keys mentioned in the command " ++
                    "arguments",
                .channel => start ++ "publish to the channel mentioned in the command",
            });
        },
    }
}

const Event = struct { reason: acl_log.Reason, username: []const u8, object: []const u8 };

fn note(arena: Allocator, storage: *memory.Storage, source: Source, event: Event) !void {
    const entries_max = storage.server.config.count("acllog-max-len");
    try storage.server.acl_log.add(.{
        .reason = event.reason,
        .context = switch (source.context) {
            .toplevel => .toplevel,
            .multi, .exec => .multi,
            .script => .lua,
        },
        .username = event.username,
        .object = event.object,
        .client = try client.describe(arena, storage, source.registry, source.client_id),
        .time_ms = clock.awake_ms(storage.io),
    }, entries_max);
}

/// Whether a script may run a command, without a word to the log.
pub fn mayRun(
    arena: Allocator,
    storage: *memory.Storage,
    source: Source,
    words: []const []const u8,
) !bool {
    const user = source.registry.accountOf(source.client_id).user orelse
        storage.server.users.default;
    return user.is_free or user.check(&.{
        .command = command_table.findCalled(words),
        .words = words,
        .keys = try command_keys.find(arena, words),
    }) == null;
}

fn sourceOf(call: *const Call) Source {
    const session = call.client.session;
    return .{
        .registry = session.client_registry,
        .client_id = session.client_id,
        .context = if (call.client.is_in_script)
            .script
        else if (call.client.is_in_exec) .exec else .toplevel,
    };
}

pub fn userOf(call: *const Call) *acl.User {
    const source = sourceOf(call);
    return source.registry.accountOf(source.client_id).user orelse
        call.storage.server.users.default;
}

/// Whether the user of a command may read whatever keys it comes upon.
pub fn mayReadAllKeys(call: *const Call) bool {
    return userOf(call).mayReadAllKeys(&.{
        .command = command_table.findCalled(call.words),
        .words = call.words,
        .keys = &.{},
    });
}

/// Go on as another user, if there is one with that password.
pub fn logIn(call: *Call, name: []const u8, password: []const u8) !void {
    const source = sourceOf(call);
    const users = &call.storage.server.users;
    if (users.get(name)) |user| if (user.takesPassword(password)) {
        source.registry.logIn(source.client_id, if (user == users.default) null else user);
        return;
    };
    try note(call.arena, call.storage, source, .{
        .reason = .auth,
        .username = name,
        .object = call.words[0],
    });
    return call.fail(wrong_password_message, .{});
}
