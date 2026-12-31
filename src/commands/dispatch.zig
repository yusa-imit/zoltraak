//! Runs the commands of clients, of transactions and of scripts, and those that have run once
//! already: on the primary, or before a restart.
//!
//! First something may refuse a command. After MULTI it waits for EXEC. Otherwise it runs, and
//! then others hear of what it has changed.
//!
//! Allocation: the reply, and what a command needs until it is there.

const std = @import("std");
const access = @import("access.zig");
const call_mod = @import("call.zig");
const cluster_rules = @import("cluster_rules.zig");
const command_keys = @import("command_keys.zig");
const command_table = @import("command_table.zig");
const group_cluster = @import("group_cluster.zig");
const group_rules = @import("group_rules.zig");
const group_sentinel = @import("group_sentinel.zig");
const memory_limit = @import("memory_limit.zig");
const monitor = @import("monitor.zig");
const pubsub_commands = @import("pubsub.zig");
const scripting = @import("scripting.zig");
const tracking = @import("../storage/tracking.zig");
const write_commands = @import("write_commands.zig");
const Aof = @import("../storage/aof.zig").Aof;
const ClientRegistry = @import("../storage/clients.zig").ClientRegistry;
const PubSub = @import("../storage/pubsub.zig").PubSub;
const ReplicationState = @import("../storage/replication.zig").ReplicationState;
const ShutdownState = @import("../server.zig").ShutdownState;
const Storage = @import("../storage/memory.zig").Storage;
const TxState = @import("transactions.zig").TxState;

const Allocator = std.mem.Allocator;
const Words = []const []const u8;

/// The reply to a write command that would be lost if the server stopped.
pub const aof_failing_message =
    "MISCONF Errors writing to the append-only file. No data can be changed until that works.";

/// The reply to a command that writes while there are fewer replicas than the settings ask for.
pub const too_few_replicas_message = "NOREPLICAS Not enough good replicas to write.";

const read_only_message = "READONLY You can't write against a read only replica.";

/// The commands by their names in upper case.
const calls: std.StaticStringMap(call_mod.Command) = .initComptime(
    @import("acl.zig").commands ++
        @import("auth.zig").commands ++
        @import("bits.zig").commands ++
        @import("client.zig").commands ++
        @import("command.zig").commands ++
        @import("config.zig").commands ++
        @import("debug.zig").commands ++
        @import("functions.zig").commands ++
        @import("geo.zig").commands ++
        @import("group_raft.zig").commands ++
        @import("hashes.zig").commands ++
        @import("hyperloglog.zig").commands ++
        @import("info.zig").commands ++
        @import("json.zig").commands ++
        @import("keys.zig").commands ++
        @import("lists.zig").commands ++
        @import("lone_cluster.zig").commands ++
        @import("memory.zig").commands ++
        @import("migrate.zig").commands ++
        @import("modules.zig").commands ++
        monitor.commands ++
        @import("object.zig").commands ++
        pubsub_commands.commands ++
        @import("replication.zig").commands ++
        @import("saves.zig").commands ++
        @import("scans.zig").commands ++
        scripting.commands ++
        @import("server_itself.zig").commands ++
        @import("session.zig").commands ++
        @import("sets.zig").commands ++
        @import("sort.zig").commands ++
        @import("sorted_sets.zig").commands ++
        @import("stream_groups.zig").commands ++
        @import("stream_info.zig").commands ++
        @import("streams.zig").commands ++
        @import("string_values.zig").commands ++
        @import("timing.zig").commands ++
        @import("transactions.zig").commands,
);

/// Who sends a command, and what of the server it may use.
pub const Session = struct {
    databases: []Storage,
    client_registry: *ClientRegistry,
    pubsub: *PubSub,
    client_id: u64,
    /// That of the connection, of EXEC or of a script.
    tx: *TxState,
    aof: ?*Aof = null,
    /// Null for what has run once already, which is neither refused nor passed on.
    repl: ?*ReplicationState = null,
    shutdown_state: ?*ShutdownState = null,
    /// Which one of the replicas the connection is that sends PSYNC.
    replica_index: ?usize = null,

    /// For the commands that one of this session runs.
    pub fn within(self: *const Session, tx: *TxState) Session {
        var inner = self.*;
        inner.tx = tx;
        inner.replica_index = null;
        return inner;
    }

    /// Whether the user of the client may run a command.
    pub fn mayRun(self: *const Session, arena: Allocator, storage: *Storage, words: Words) !bool {
        return access.mayRun(arena, storage, .{
            .registry = self.client_registry,
            .client_id = self.client_id,
            .context = .script,
        }, words);
    }

    /// Whether the server is one of a group that can be a part of a cluster.
    pub fn isForCluster(self: *const Session) bool {
        const group = (self.repl orelse return false).group orelse return false;
        return group.cluster != null;
    }

    /// Run a command in `storage`, and return its reply.
    pub fn run(
        self: *const Session,
        arena: Allocator,
        storage: *Storage,
        words: Words,
    ) anyerror![]const u8 {
        const tx = self.tx;
        tx.has_run = false;
        tx.has_counted_error = false;
        const is_queued = tx.active and !runsInBlock(words[0]);
        // What is not queued for whatever reason must not be missing in what EXEC runs
        errdefer if (is_queued) {
            tx.has_refused = true;
        };
        if (try self.refusalOfClient(arena, storage, words)) |message| {
            return self.refuse(arena, words, message);
        }

        // A command in a MULTI block runs with EXEC, which follows what it runs
        const is_exec = isName(words[0], "EXEC");
        const from: monitor.Source = .{ .client_id = self.client_id, .is_script = tx.is_in_script };
        if (!is_exec and (!tx.active or isName(words[0], "DISCARD"))) {
            monitor.show(arena, storage, self.client_registry, from, words);
        }
        defer if (is_exec) monitor.show(arena, storage, self.client_registry, from, words);

        const info = command_table.findCalled(words).?; // Else it has been refused
        const is_write = write_commands.isWrite(info, words);
        if (try self.refusalOfCluster(arena, words, is_write)) |message| {
            // EXEC says this as it is too, and the transaction is over
            if (is_exec and tx.active) self.endTransaction() else tx.has_refused = tx.active;
            return errorReply(arena, message);
        }
        if (try self.refusalOfServer(arena, storage, words, is_write)) |message| {
            return self.refuse(arena, words, message);
        }

        if (is_queued) {
            try tx.enqueue(words, info);
            const watched_count: u32 = @intCast(tx.watched_keys.items.len);
            const queued_count: i32 = @intCast(tx.queue.items.len);
            self.client_registry.updateTxCounts(self.client_id, queued_count, watched_count);
            return "+QUEUED\r\n";
        }
        const is_failing = if (self.aof) |aof| aof.failing else false;
        if (is_write and is_failing and !self.client_registry.isPrimaryLink(self.client_id)) {
            return errorReply(arena, aof_failing_message);
        }
        tx.has_run = true;
        return self.runNow(arena, storage, words, is_write);
    }

    /// Run a command that nothing refuses.
    fn runNow(
        self: *const Session,
        arena: Allocator,
        storage: *Storage,
        words: Words,
        is_write: bool,
    ) ![]const u8 {
        const tx = self.tx;
        const registry = self.client_registry;
        if (storage.turn) |turn| {
            const is_quiet = registry.leavesNoTouch(self.client_id);
            turn.leaves_no_touch = leavesNoTouch(words[0], is_quiet);
            turn.command_number = @max(1, turn.command_number +% 1);
        }
        const name = try std.ascii.allocUpperString(arena, words[0]);
        const command = commandOfGroup(self.repl, name) orelse calls.get(name).?;
        const client: call_mod.Client = .{
            .session = self,
            .id = self.client_id,
            .is_resp3 = registry.getProtocol(self.client_id) == .RESP3,
            .is_in_exec = tx.is_in_exec,
            .is_in_script = tx.is_in_script,
            .pubsub = self.pubsub,
        };
        const outcome = try call_mod.run(arena, command, self.databases, storage, words, client);

        for ([_][]const u8{ "SUBSCRIBE", "HELLO", "RESET" }) |ending| {
            // How much a client listens to may have changed, or its protocol
            if (std.mem.endsWith(u8, name, ending)) self.noteListener();
        }
        if (std.mem.endsWith(u8, name, "PUBLISH")) {
            try write_commands.passOn(storage, null, self.repl, words);
        }
        if (is_write) {
            if (outcome.has_changed) {
                try self.recordWrite(arena, storage, name, words, outcome.reply);
            }
            // WAIT goes by the offset after the last write of its client
            if (self.repl) |repl| if (repl.role == .primary) {
                registry.updateClientReplOffset(self.client_id, repl.repl_offset);
            };
        } else if (storage.server.tracking.remembers(self.client_id)) {
            try self.recordRead(arena, storage, words);
        }
        return outcome.reply;
    }

    // ---- what refuses a command ----------------------------------------------------------------

    /// EXEC runs nothing if it is refused, or any other command of the transaction was.
    fn refuse(
        self: *const Session,
        arena: Allocator,
        words: Words,
        message: []const u8,
    ) ![]const u8 {
        if (!isName(words[0], "EXEC")) {
            if (self.tx.active) self.tx.has_refused = true;
            return errorReply(arena, message);
        }
        self.endTransaction();
        const reason = std.mem.cutPrefix(u8, message, "ERR ") orelse message;
        const format = "-EXECABORT Transaction discarded because of: {s}\r\n";
        return std.fmt.allocPrint(arena, format, .{reason});
    }

    fn endTransaction(self: *const Session) void {
        self.tx.reset();
        self.client_registry.updateTxCounts(self.client_id, -1, 0);
    }

    /// Whether there is such a command, and whether the client may run it now.
    fn refusalOfClient(
        self: *const Session,
        arena: Allocator,
        storage: *Storage,
        words: Words,
    ) !?[]const u8 {
        const is_in_group = if (self.repl) |repl| repl.group != null else false;
        if (try refusalOfForm(arena, words, is_in_group)) |message| return message;
        const source: access.Source = .init(self.client_registry, self.client_id, self.tx);
        if (access.refuseHarmful(storage, source, words)) |message| return message;
        if (try access.refuse(arena, storage, source, words)) |message| return message;
        const is_apart = command_table.findCalled(words).?.hasFlag("no_multi");
        if (is_apart and self.tx.active) return "ERR Command not allowed inside a transaction";
        if (!isLent(storage) or self.tx.is_in_script or mayRunBesideScript(words)) return null;
        return scripting.busyMessage(storage.server.scripts.running.?.called != null);
    }

    fn refusalOfCluster(
        self: *const Session,
        arena: Allocator,
        words: Words,
        is_write: bool,
    ) !?[]const u8 {
        const group = (self.repl orelse return null).group orelse return null;
        const reads_old_data = self.client_registry.readsOldData(self.client_id);
        return cluster_rules.refusal(arena, group, self.tx, words, is_write, reads_old_data);
    }

    /// Whether the server can run a command now.
    fn refusalOfServer(
        self: *const Session,
        arena: Allocator,
        storage: *Storage,
        words: Words,
        is_write: bool,
    ) !?[]const u8 {
        const tx = self.tx;
        const registry = self.client_registry;
        const info = command_table.findCalled(words).?;
        if (self.repl) |repl| if (repl.group != null) {
            const reads_old_data = registry.readsOldData(self.client_id);
            const reason = try group_rules.refusal(arena, repl, words, is_write, reads_old_data);
            if (reason) |message| return message;
            // What EXEC runs has passed this when it was queued. A script may go on for ever
            const may_grow = !tx.is_in_exec or tx.is_in_script;
            if (is_write and may_grow and !self.aof.?.hasRoomFor(tx.queued_len, words)) {
                return group_rules.too_long_message;
            }
        };
        if (self.repl) |repl| if (repl.role == .replica and is_write) return read_only_message;

        // What a script or EXEC runs has passed the rest before it started
        if (tx.is_in_exec) return null;
        const has_limit = storage.config.limits.bytes_max > 0;
        if (has_limit and !isLent(storage) and !registry.isPrimaryLink(self.client_id)) {
            const room = memory_limit.makeRoom(self.databases, self.aof, self.repl);
            if (storage.turn) |turn| turn.has_no_room = room == .full;
            if (room == .full and memory_limit.mustRefuse(words, tx)) return memory_limit.message;
        }
        if (self.repl) |repl| if (!repl.hasReplicasToWrite(storage.config.replicas_needed)) {
            const writes = if (isName(words[0], "EXEC")) tx.has_write else info.hasFlag("write");
            if (writes) return too_few_replicas_message;
        };
        // In RESP2 a client that listens takes every answer for a message
        const may_run = pubsub_commands.mayRunWhileListening(words[0]) or
            !self.pubsub.isSubscriber(self.client_id) or
            registry.getProtocol(self.client_id) == .RESP3;
        const format = "ERR Can't execute '{s}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / " ++
            "PING / QUIT / RESET are allowed in this context";
        return if (may_run) null else try std.fmt.allocPrint(arena, format, .{info.name});
    }

    // ---- what others hear of a command ---------------------------------------------------------

    /// Note what a client that keeps copies of values has read, to tell it when that changes. A
    /// script passes here with each of its commands.
    fn recordRead(self: *const Session, arena: Allocator, storage: *Storage, words: Words) !void {
        const info = command_table.findCalled(words).?;
        if (!info.hasFlag("readonly") or info.hasFlag("no_mandatory_keys")) return;
        const keys_max = storage.config.count("tracking-table-max-keys");
        for (try command_keys.find(arena, words)) |key| {
            try storage.server.tracking.noteRead(self.client_id, words[key.index], keys_max);
        }
    }

    /// Pass a write command that has just run on to the append-only file and to the replicas, and
    /// tell whoever waits for or watches the keys that it has changed.
    fn recordWrite(
        self: *const Session,
        arena: Allocator,
        storage: *Storage,
        name: []const u8,
        words: Words,
        reply: []const u8,
    ) !void {
        const replicas = if (self.repl) |repl| repl.passesOn() else false;
        const is_watched = self.tx.watched_keys.items.len > 0;
        const is_observed = if (storage.turn) |turn| turn.hasObservers() else is_watched;
        const is_cached = storage.server.tracking.clients.count() > 0;
        if (self.aof == null and !replicas and !is_observed and !is_cached) return;

        const recorded =
            try write_commands.record(arena, storage, name, words, reply) orelse return;
        const passed_on = if (std.mem.eql(u8, name, "FLUSHALL") and isInCluster(self.repl))
            try std.mem.concat(arena, []const u8, &.{ &.{"FLUSHDB"}, recorded[1..] })
        else
            recorded;
        if (is_observed or is_cached) {
            try self.announceChange(arena, storage, name, passed_on, reply);
        }
        // Not the database that the client has selected: a transaction or script stays in the one
        // where it started
        try write_commands.passOn(storage, self.aof, self.repl, passed_on);
    }

    fn announceChange(
        self: *const Session,
        arena: Allocator,
        storage: *Storage,
        name: []const u8,
        words: Words,
        reply: []const u8,
    ) !void {
        const tx = self.tx;
        for ([_][]const u8{ "FLUSHALL", "FLUSHDB", "SWAPDB" }) |without_keys| {
            if (!std.mem.eql(u8, name, without_keys)) continue;
            // Redis says nothing of SWAPDB either
            if (without_keys[0] == 'F') storage.server.tracking.everythingChanged();
            return if (storage.turn) |turn| turn.everythingChanged() else tx.everythingChanged();
        }
        var changed: std.ArrayList([]const u8) = .empty;
        if (write_commands.poppedKey(name, reply)) |key| {
            try changed.append(arena, key);
        } else for (try command_keys.find(arena, words)) |key| {
            if (key.isChanged()) try changed.append(arena, words[key.index]);
        }
        // These may change a key in another database
        const is_elsewhere = std.mem.eql(u8, name, "COPY") or std.mem.eql(u8, name, "MOVE");
        const database = if (is_elsewhere) null else storage;
        if (storage.turn) |turn| {
            turn.keysChanged(database, changed.items);
        } else {
            tx.keysChanged(database, changed.items);
        }
        // A client cannot know what its script changes. Redis tells it only with BCAST
        const source = if (tx.is_in_script) tracking.nobody else self.client_id;
        for (changed.items) |key| storage.server.tracking.keyChanged(key, source);
    }

    /// Note for CLIENT LIST to how much a client listens, and for messages which protocol it
    /// speaks.
    fn noteListener(self: *const Session) void {
        const id = self.client_id;
        const pubsub = self.pubsub;
        pubsub.setProtocol(id, self.client_registry.getProtocol(id) == .RESP3);
        self.client_registry.updateSubCounts(
            id,
            @intCast(pubsub.namesOf(id, .channel).len),
            @intCast(pubsub.namesOf(id, .pattern).len),
            @intCast(pubsub.namesOf(id, .shard).len),
        );
    }
};

fn errorReply(arena: Allocator, message: []const u8) ![]const u8 {
    return std.fmt.allocPrint(arena, "-{s}\r\n", .{message});
}

fn isName(word: []const u8, name: []const u8) bool {
    return std.ascii.eqlIgnoreCase(word, name);
}

/// Whether a script runs that lets others run commands meanwhile.
fn isLent(storage: *const Storage) bool {
    return if (storage.turn) |turn| turn.isLent() else false;
}

/// Commands that only ask about a key are no use of it.
const commands_without_touch = std.StaticStringMapWithEql(
    void,
    std.static_string_map.eqlAsciiIgnoreCase,
).initComptime(.{
    .{"exists"}, .{"type"},   .{"ttl"},   .{"pttl"},   .{"expiretime"}, .{"pexpiretime"},
    .{"scan"},   .{"object"}, .{"debug"}, .{"memory"},
});

/// Whether a command counts for no key as a use. `is_client_quiet` is CLIENT NO-TOUCH, which still
/// lets a client say so of a key by TOUCH.
fn leavesNoTouch(name: []const u8, is_client_quiet: bool) bool {
    if (is_client_quiet) return !isName(name, "touch");
    return commands_without_touch.has(name);
}

/// These run at once in a MULTI block too. A wrong use of them does not spoil the block.
fn runsInBlock(name: []const u8) bool {
    for ([_][]const u8{ "MULTI", "EXEC", "DISCARD", "WATCH", "RESET", "QUIT" }) |candidate| {
        if (isName(name, candidate)) return true;
    }
    return false;
}

/// Whether a command may run while a script lends the turn: it does not look at any data, or ends
/// the script.
fn mayRunBesideScript(words: Words) bool {
    const info = command_table.find(words[0]) orelse return false;
    const option = if (words.len > 1) words[1] else "";
    if (std.mem.eql(u8, info.name, "shutdown")) return words.len == 2 and isName(option, "NOSAVE");
    if (std.mem.eql(u8, info.name, "script")) return isName(option, "KILL");
    if (std.mem.eql(u8, info.name, "function")) {
        return isName(option, "KILL") or isName(option, "STATS");
    }
    return info.hasFlag("allow_busy");
}

/// Whether other groups can have some of the keys, and send them here.
fn isInCluster(repl: ?*const ReplicationState) bool {
    const group = (repl orelse return false).group orelse return false;
    const cluster = if (group.cluster) |*cluster| cluster else return false;
    return cluster.table.cluster != null;
}

/// The commands that a server of a group has instead of those of others.
fn commandOfGroup(repl: ?*const ReplicationState, name: []const u8) ?call_mod.Command {
    const group = (repl orelse return null).group orelse return null;
    if (std.mem.eql(u8, name, "SENTINEL")) return group_sentinel.sentinel;
    if (group.cluster == null) return null;
    if (std.mem.eql(u8, name, "CLUSTER")) return group_cluster.cluster;
    // The other database has keys of slots that are on their way here, and it is not about these
    if (std.mem.eql(u8, name, "FLUSHALL")) {
        return if (isInCluster(repl)) calls.get("FLUSHDB") else null;
    }
    return if (std.mem.eql(u8, name, "ASKING")) group_cluster.asking else null;
}

/// What to answer if the words are no command, or null.
fn refusalOfForm(arena: Allocator, words: Words, is_in_group: bool) !?[]const u8 {
    // A Redis that is no Sentinel does not know this one, and a server alone is not even like one
    if (isName(words[0], "SENTINEL") and !is_in_group) return try describeUnknown(arena, words);
    const parent = command_table.find(words[0]) orelse return try describeUnknown(arena, words);
    const command = command_table.findCalled(words) orelse {
        const name = try std.ascii.allocUpperString(arena, parent.name);
        const wrong = try arena.dupe(u8, words[1][0..@min(words[1].len, 128)]);
        putOnOneLine(wrong);
        const format = "ERR unknown subcommand '{s}'. Try {s} HELP.";
        return try std.fmt.allocPrint(arena, format, .{ wrong, name });
    };
    if (command.takes(words.len)) return null;
    const format = "ERR wrong number of arguments for '{s}' command";
    return try std.fmt.allocPrint(arena, format, .{command.name});
}

fn describeUnknown(arena: Allocator, words: Words) ![]const u8 {
    const shown_max = 128; // Bytes of the name, and of all arguments together
    var message: std.ArrayList(u8) = .empty;
    const name = words[0][0..@min(words[0].len, shown_max)];
    try message.print(arena, "ERR unknown command '{s}', with args beginning with: ", .{name});
    const start = message.items.len;
    for (words[1..]) |word| {
        const used = message.items.len - start;
        if (used >= shown_max) break;
        try message.print(arena, "'{s}' ", .{word[0..@min(word.len, shown_max - used)]});
    }
    putOnOneLine(message.items);
    return message.items;
}

/// As the text of an error has to be.
fn putOnOneLine(text: []u8) void {
    for (text) |*byte| if (byte.* == '\r' or byte.* == '\n') {
        byte.* = ' ';
    };
}

test "there is a function for every command in the table" {
    var buffer: [32]u8 = undefined;
    for (command_table.all) |*command| {
        const name = std.ascii.upperString(&buffer, command.name);
        // Only a server of a group has this one
        if (std.mem.eql(u8, name, "SENTINEL")) continue;
        if (!calls.has(name)) try std.testing.expectEqualStrings("a function", name);
    }
    try std.testing.expectEqual(command_table.all.len - 1, calls.keys().len);
}
