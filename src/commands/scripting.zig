//! The commands to run scripts and to keep them.
//!
//! A script runs its commands as the client that has sent it, with the same user, but with a
//! database and a protocol of its own. No other command runs before it ends. If that takes too
//! long, others are told so instead of having to wait, and may ask it to end with SCRIPT KILL.

const std = @import("std");
const clock = @import("../utils/clock.zig");
const command_table = @import("command_table.zig");
const engine_mod = @import("../scripting/engine.zig");
const memory_limit = @import("memory_limit.zig");
const scripts_mod = @import("../scripting/scripts.zig");
const dispatch = @import("dispatch.zig");
const write_commands = @import("write_commands.zig");
const timing = @import("timing.zig");
const Call = @import("call.zig").Call;
const Command = @import("call.zig").Command;
const Storage = @import("../storage/memory.zig").Storage;
const TxState = @import("transactions.zig").TxState;

const Engine = engine_mod.Engine;
const Flag = engine_mod.Flag;
const Flags = engine_mod.Flags;
const Host = engine_mod.Host;
const Script = scripts_mod.Script;

pub const commands = [_]struct { []const u8, Command }{
    .{ "EVAL", eval },
    .{ "EVALSHA", evalSha },
    .{ "EVAL_RO", evalRo },
    .{ "EVALSHA_RO", evalShaRo },
    .{ "SCRIPT", script },
};

/// How much memory one command of a script leaves allocated for the next one.
const scratch_kept_max: usize = 64 * 1024;

/// EVAL script numkeys [key ...] [arg ...]
fn eval(call: *Call) !void {
    try evaluate(call, false, false);
}

/// EVALSHA sha1 numkeys [key ...] [arg ...]
fn evalSha(call: *Call) !void {
    try evaluate(call, true, false);
}

/// EVAL_RO script numkeys [key ...] [arg ...]: the script may change nothing.
fn evalRo(call: *Call) !void {
    try evaluate(call, false, true);
}

/// EVALSHA_RO sha1 numkeys [key ...] [arg ...]
fn evalShaRo(call: *Call) !void {
    try evaluate(call, true, true);
}

fn evaluate(call: *Call, is_by_digest: bool, is_read_only: bool) !void {
    const keys_count = try call.integer(2);
    const arguments = call.words[3..];
    if (keys_count > arguments.len) {
        return call.fail("ERR Number of keys can't be greater than number of args", .{});
    }
    if (keys_count < 0) return call.fail("ERR Number of keys can't be negative", .{});
    const chosen = if (is_by_digest)
        call.storage.server.scripts.find(call.words[1]) orelse
            return call.fail("NOSCRIPT No matching script. Please use EVAL.", .{})
    else
        try load(call, call.words[1]);
    if (chosen.flags) |flags| try checkServer(call, flags, is_read_only);

    const no_writes = if (chosen.flags) |flags| flags.contains(.@"no-writes") else false;
    const count: usize = @intCast(keys_count);
    try run(call, .{
        .function = chosen.function,
        .name = &chosen.digest,
        .is_function = false,
        .is_line = chosen.is_line,
        .keys = arguments[0..count],
        .arguments = arguments[count..],
    }, .{ .is_read_only = is_read_only or no_writes, .minds_memory = chosen.flags == null });
}

/// A script that says what it does is refused before it starts, if it could not go on.
pub fn checkServer(call: *Call, flags: Flags, is_read_only: bool) !void {
    const session = call.client.session;
    if (flags.contains(.@"no-cluster") and session.isForCluster()) {
        return call.fail("ERR Can not run script on cluster, 'no-cluster' flag is set.", .{});
    }
    if (flags.contains(.@"no-writes")) return;
    if (session.repl) |repl| if (repl.role == .replica) {
        return call.fail("READONLY You can't write against a read only replica.", .{});
    };
    if (session.aof) |aof| if (aof.failing) {
        return call.fail("{s}", .{dispatch.aof_failing_message});
    };
    if (lacksReplicas(call)) return call.fail("{s}", .{dispatch.too_few_replicas_message});
    const turn = call.storage.turn;
    if (turn != null and turn.?.has_no_room and !flags.contains(.@"allow-oom")) {
        return call.fail(memory_limit.message, .{});
    }
    if (is_read_only) {
        return call.fail("ERR Can not execute a script with write flag using *_ro command.", .{});
    }
}

/// Whether nothing may write because there are too few replicas.
fn lacksReplicas(call: *const Call) bool {
    const repl = call.client.session.repl orelse return false;
    return !repl.hasReplicasToWrite(call.storage.config.replicas_needed);
}

/// The script with that text, which is compiled if it is new.
fn load(call: *Call, text: []const u8) !Script {
    const store = &call.storage.server.scripts;
    const digest = engine_mod.digest(text);
    if (store.find(&digest)) |known| return known;

    // The line break stays, so that the numbers of the lines are right in messages
    const first_line_len = std.mem.findScalar(u8, text, '\n') orelse text.len;
    const has_flags = std.mem.startsWith(u8, text, "#!");
    const flags = if (has_flags) try parseFlags(call, text, first_line_len) else null;
    const code = text[if (has_flags) first_line_len else 0..];
    var problem: []const u8 = "";
    const engine = try store.getEngine();
    const function = engine.compile(code, &problem) catch
        return call.fail("ERR Error compiling script (new function): {s}", .{problem});
    const compiled: Script = .{
        .function = function,
        .digest = digest,
        .is_line = first_line_len == text.len,
        .flags = flags,
    };
    try store.add(compiled);
    return compiled;
}

/// The first line of a script: "#!lua flags=no-writes,allow-stale".
fn parseFlags(call: *Call, text: []const u8, line_len: usize) !Flags {
    if (line_len == text.len) return call.fail("ERR Invalid script shebang", .{});
    var parts = std.mem.tokenizeAny(u8, text[0..line_len], " \t\r\x0b\x0c");
    const engine_name = parts.next().?; // "#!" at least
    if (!std.mem.eql(u8, engine_name, "#!lua")) {
        return call.fail("ERR Unexpected engine in script shebang: {s}", .{engine_name});
    }
    var flags: Flags = .empty;
    while (parts.next()) |part| {
        if (!std.mem.startsWith(u8, part, "flags=")) {
            return call.fail("ERR Unknown lua shebang option: {s}", .{part});
        }
        const list = part["flags=".len..];
        var names = std.mem.splitScalar(u8, list, ',');
        while (names.next()) |name| {
            if (list.len == 0) break;
            flags.insert(std.meta.stringToEnum(Flag, name) orelse
                return call.fail("ERR Unexpected flag in script shebang: {s}", .{name}));
        }
    }
    return flags;
}

pub const Limits = struct {
    /// Whether it may change nothing.
    is_read_only: bool,
    /// Whether its commands get no memory beyond `maxmemory`. A script that says what it does is
    /// refused before it starts instead.
    minds_memory: bool = false,
};

/// Run a script or a function as the client that has sent `call`.
pub fn run(call: *Call, script_run: Engine.Script, limits: Limits) !void {
    const session = call.client.session;
    const registry = session.client_registry;
    // The next command of the client goes on where it was
    const database_before = registry.getSelectedDb(session.client_id);
    const protocol_before = registry.getProtocol(session.client_id);
    defer registry.setSelectedDb(session.client_id, database_before);
    defer registry.setProtocol(session.client_id, protocol_before);

    const io = call.storage.io;
    var runner: Runner = .{
        .call = call,
        .limits = limits,
        .database_before = database_before,
        .start_ms = clock.awake_ms(io),
        .tx = .init(call.arena),
        .scratch = .init(call.reply.gpa),
        .name = script_run.name,
        .running = .{ .called = if (!script_run.is_function) null else .{
            .name = script_run.name,
            .words = call.words,
            .start_ms = clock.awake_ms(io),
        } },
    };
    runner.tx.is_in_exec = true;
    runner.tx.is_in_script = true;
    if (session.isForCluster()) runner.tx.slots = try .of(call.arena, call.words);
    defer runner.tx.deinit();
    defer runner.scratch.deinit();

    const store = &call.storage.server.scripts;
    std.debug.assert(store.running == null); // no script runs another
    store.running = &runner.running;
    defer store.running = null;
    if (call.storage.turn) |turn| turn.may_wait = false;
    defer if (call.storage.turn) |turn| turn.stopLending();
    const engine = try store.getEngine();
    session.tx.has_counted_error = try engine.run(script_run, runner.host(), &call.reply);
}

/// Runs the commands of a script.
const Runner = struct {
    call: *Call,
    limits: Limits,
    /// The number of the database that the client has selected.
    database_before: u16,
    start_ms: i64,
    tx: TxState,
    /// For one command at a time.
    scratch: std.heap.ArenaAllocator,
    /// The digest of the script or the name of the function.
    name: []const u8,
    running: scripts_mod.Running,

    fn host(self: *Runner) Host {
        return .{ .context = self, .call = callCommand, .mayCall = mayCall, .pause = pause };
    }

    fn callCommand(context: *anyopaque, words: []const []const u8, is_resp3: bool) []const u8 {
        const self: *Runner = @ptrCast(@alignCast(context));
        _ = self.scratch.reset(.{ .retain_with_limit = scratch_kept_max });
        return self.tryCall(words, is_resp3) catch |err| {
            std.log.warn("A command of a script failed: {t}", .{err});
            return "-ERR Internal server error\r\n";
        };
    }

    /// What a script gets instead of the reply if it may not run a command, or null.
    fn refusal(self: *Runner, words: []const []const u8) !?[]const u8 {
        const info = command_table.findCalled(words) orelse
            return "-ERR Unknown Redis command called from script\r\n";
        if (!info.takes(words.len)) {
            return "-ERR Wrong number of args calling Redis command from script\r\n";
        }
        if (info.hasFlag("noscript")) {
            return "-ERR This Redis command is not allowed from script\r\n";
        }
        if (waitsForData(info, words)) return try std.fmt.allocPrint(
            self.scratch.allocator(),
            "-ERR {s} command is not allowed with BLOCK option from scripts\r\n",
            .{words[0]},
        );
        if (self.limits.is_read_only and mayChange(info)) {
            return "-ERR Write commands are not allowed from read-only scripts.\r\n";
        }
        // Once a script has changed something, it has to come to its end
        if (self.limits.minds_memory and !self.running.has_written and info.hasFlag("denyoom")) {
            const turn = self.call.storage.turn;
            if (turn != null and turn.?.has_no_room) return "-" ++ memory_limit.message ++ "\r\n";
        }
        if (info.hasFlag("write")) {
            if (!self.running.has_written and lacksReplicas(self.call)) {
                return "-" ++ dispatch.too_few_replicas_message ++ "\r\n";
            }
            self.running.has_written = true;
        }
        return null;
    }

    fn tryCall(self: *Runner, words: []const []const u8, is_resp3: bool) ![]const u8 {
        if (try self.refusal(words)) |reply| {
            timing.note(self.call.storage, null, command_table.findCalled(words), words, .{
                .has_run = false,
                .error_text = reply[1..],
                .elapsed_us = 0,
            });
            return reply;
        }
        const session = self.call.client.session;
        const registry = session.client_registry;
        registry.setProtocol(session.client_id, if (is_resp3) .RESP3 else .RESP2);
        const start_us = clock.awake_us(self.call.storage.io);
        const storage = self.selected();
        const inner = session.within(&self.tx);
        const reply = try inner.run(self.scratch.allocator(), storage, words);
        const elapsed_us = clock.awake_us(self.call.storage.io) - start_us;
        const info = command_table.findCalled(words);
        timing.note(storage, null, info, words, .init(&self.tx, reply, elapsed_us));
        return reply;
    }

    /// The database in which the next command runs: another one after a SELECT.
    fn selected(self: *Runner) *Storage {
        const session = self.call.client.session;
        const index = session.client_registry.getSelectedDb(session.client_id);
        if (index == self.database_before or index >= self.call.databases.len) {
            return self.call.storage;
        }
        return &self.call.databases[index];
    }

    fn mayCall(context: *anyopaque, words: []const []const u8) ?bool {
        const self: *Runner = @ptrCast(@alignCast(context));
        if (command_table.findCalled(words) == null) return null;
        _ = self.scratch.reset(.{ .retain_with_limit = scratch_kept_max });
        const session = self.call.client.session;
        return session.mayRun(self.scratch.allocator(), self.call.storage, words) catch false;
    }

    /// If the script has run for too long, let others know, and see whether it has to end.
    fn pause(context: *anyopaque) bool {
        const self: *Runner = @ptrCast(@alignCast(context));
        const storage = self.call.storage;
        const turn = storage.turn orelse return false;
        if (!turn.isLent()) {
            const elapsed_ms = clock.awake_ms(storage.io) - self.start_ms;
            const limit_ms = timeLimitMs(storage);
            if (limit_ms <= 0 or elapsed_ms < limit_ms) return false;
            std.log.warn("Slow script detected: still in execution after {d} milliseconds. " ++
                "You can try killing the script using the {s} KILL command. " ++
                "Script name is: {s}.", .{
                elapsed_ms,
                if (self.running.called != null) "FUNCTION" else "SCRIPT",
                self.name,
            });
            turn.startLending();
        }
        turn.lend();
        const is_stopping = if (self.call.client.session.shutdown_state) |state|
            state.isRequested()
        else
            false;
        return self.running.is_killed or is_stopping;
    }
};

fn timeLimitMs(storage: *Storage) i64 {
    return storage.config.integer("busy-reply-threshold");
}

fn waitsForData(info: *const command_table.Command, words: []const []const u8) bool {
    if (!std.mem.startsWith(u8, info.name, "xread")) return false;
    // The options are in front of the streams, and each but NOACK has a value
    var index: usize = if (std.mem.eql(u8, info.name, "xread")) 1 else 4;
    while (index < words.len) : (index += 2) {
        if (std.ascii.eqlIgnoreCase(words[index], "BLOCK")) return true;
        if (std.ascii.eqlIgnoreCase(words[index], "STREAMS")) return false;
        if (std.ascii.eqlIgnoreCase(words[index], "NOACK")) index -= 1;
    }
    return false;
}

/// Whether a command changes data here or at the replicas.
fn mayChange(info: *const command_table.Command) bool {
    for ([_][]const u8{ "pfcount", "publish", "spublish" }) |name| {
        if (std.mem.eql(u8, info.name, name)) return true;
    }
    return info.hasFlag("write");
}

/// SCRIPT EXISTS | FLUSH | KILL | LOAD | DEBUG | HELP
fn script(call: *Call) !void {
    return runSubcommand(call, "script", "SCRIPT", &.{
        .{ "DEBUG", 3, 3, scriptDebug },
        .{ "EXISTS", 3, std.math.maxInt(usize), scriptExists },
        .{ "FLUSH", 2, std.math.maxInt(usize), scriptFlush },
        .{ "HELP", 2, 2, scriptHelp },
        .{ "KILL", 2, 2, scriptKill },
        .{ "LOAD", 3, 3, scriptLoad },
    });
}

/// Its name, how many words it has at least and at most, and what runs it.
pub const Subcommand = struct { []const u8, usize, usize, Command };

/// Run the subcommand that the second word names. `name` is that of the command.
pub fn runSubcommand(
    call: *Call,
    comptime name: []const u8,
    comptime name_upper: []const u8,
    subcommands: []const Subcommand,
) !void {
    for (subcommands) |entry| {
        const subcommand, const least, const most, const command = entry;
        if (!call.is(1, subcommand)) continue;
        if (call.words.len >= least and call.words.len <= most) return command(call);
        var lower: [8]u8 = undefined;
        return call.fail("ERR wrong number of arguments for '" ++ name ++ "|{s}' command", .{
            std.ascii.lowerString(&lower, subcommand),
        });
    }
    return call.fail("ERR unknown subcommand '{s}'. Try " ++ name_upper ++ " HELP.", .{
        call.words[1][0..@min(call.words[1].len, 128)],
    });
}

fn scriptLoad(call: *Call) !void {
    const loaded = try load(call, call.words[2]);
    try call.reply.text(&loaded.digest);
}

fn scriptExists(call: *Call) !void {
    try call.reply.array(call.words.len - 2);
    for (call.words[2..]) |digest| {
        try call.reply.yes(call.storage.server.scripts.find(digest) != null);
    }
}

/// Whether the memory is freed at once or later makes no difference here.
fn scriptFlush(call: *Call) !void {
    const is_known = call.words.len == 2 or
        call.words.len == 3 and (call.is(2, "SYNC") or call.is(2, "ASYNC"));
    if (!is_known) return call.fail("ERR SCRIPT FLUSH only support SYNC|ASYNC option", .{});
    call.storage.server.scripts.flush();
    try call.reply.ok();
}

fn scriptKill(call: *Call) !void {
    try kill(call, false);
}

/// What others are told while a script or a function runs for too long.
pub fn busyMessage(is_function: bool) []const u8 {
    return if (is_function)
        "BUSY Redis is busy running a script. " ++
            "You can only call FUNCTION KILL or SHUTDOWN NOSAVE."
    else
        "BUSY Redis is busy running a script. " ++
            "You can only call SCRIPT KILL or SHUTDOWN NOSAVE.";
}

/// End the function or the script that runs. This can only come while it lends the turn, or there
/// is none.
pub fn kill(call: *Call, is_function: bool) !void {
    const running = call.storage.server.scripts.running orelse
        return call.fail("NOTBUSY No scripts in execution right now.", .{});
    if (is_function != (running.called != null)) {
        return call.fail("{s}", .{busyMessage(running.called != null)});
    }
    if (running.has_written) {
        return call.fail("UNKILLABLE Sorry the script already executed write commands against " ++
            "the dataset. You can either wait the script termination or kill the server in a " ++
            "hard way using the SHUTDOWN NOSAVE command.", .{});
    }
    running.is_killed = true;
    try call.reply.ok();
}

/// There is no debugger for scripts, so none can be switched on.
fn scriptDebug(call: *Call) !void {
    if (call.is(2, "NO")) return call.reply.ok();
    if (call.is(2, "YES") or call.is(2, "SYNC")) {
        return call.fail("ERR this server has no debugger for scripts", .{});
    }
    return call.fail("ERR Use SCRIPT DEBUG YES/SYNC/NO", .{});
}

fn scriptHelp(call: *Call) !void {
    const lines = [_][]const u8{
        "SCRIPT <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
        "DEBUG (YES|SYNC|NO)",
        "    Set the debug mode for subsequent scripts executed.",
        "EXISTS <sha1> [<sha1> ...]",
        "    Return information about the existence of the scripts in the script cache.",
        "FLUSH [ASYNC|SYNC]",
        "    Flush the Lua scripts cache. Very dangerous on replicas.",
        "    When called without the optional mode argument, the behavior is determined by the",
        "    lazyfree-lazy-user-flush configuration directive. Valid modes are:",
        "    * ASYNC: Asynchronously flush the scripts cache.",
        "    * SYNC: Synchronously flush the scripts cache.",
        "KILL",
        "    Kill the currently executing Lua script.",
        "LOAD <script>",
        "    Load a script into the scripts cache without executing it.",
        "HELP",
        "    Prints this help.",
    };
    try call.reply.array(lines.len);
    for (lines) |line| try call.reply.word(line);
}
