const std = @import("std");
const protocol = @import("../protocol/parser.zig");
const writer_mod = @import("../protocol/writer.zig");
const storage_mod = @import("../storage/memory.zig");

const RespValue = protocol.RespValue;
const Writer = writer_mod.Writer;
const Storage = storage_mod.Storage;
const CommandTurn = @import("../storage/command_turn.zig").CommandTurn;
const Slots = @import("../cluster/cluster.zig").Slots;

/// A queued command for transaction execution.
/// Stores the raw RESP-encoded bytes to replay during EXEC.
pub const QueuedCommand = struct {
    /// Raw RESP bytes of the command (owned, allocated with the TxState allocator)
    data: []const u8,

    pub fn deinit(self: *QueuedCommand, allocator: std.mem.Allocator) void {
        allocator.free(self.data);
    }
};

/// A key that has to stay as it is until EXEC.
pub const WatchedKey = struct {
    storage: *Storage,
    /// Owned copy, allocated with the TxState allocator
    key: []const u8,
    /// Whether there was such a key when the client asked to watch it
    existed: bool,
};

/// Per-connection transaction state.
/// Lives for the lifetime of a single client connection, and must not move while it watches keys.
/// In a server, whoever calls these functions has the turn.
pub const TxState = struct {
    allocator: std.mem.Allocator,
    /// Whether we are inside a MULTI block
    active: bool,
    /// Queued command RESP bytes
    queue: std.ArrayList(QueuedCommand),
    /// How many bytes the commands in it have.
    queued_len: usize = 0,
    /// Keys being watched
    watched_keys: std.ArrayList(WatchedKey),
    /// Where other clients find this to say that they have changed keys, if it watches any
    turn: ?*CommandTurn = null,
    node: std.DoublyLinkedList.Node = .{},
    /// Whether a watched key was modified — causes EXEC to return null array
    dirty: bool,
    /// Whether a command of the block could not be queued, so that EXEC must run none of them.
    has_refused: bool = false,
    /// Whether the last command ran, and was neither refused nor queued.
    has_run: bool = false,
    /// Whether this is for the commands that EXEC runs, and not for those of a client.
    is_in_exec: bool = false,
    /// Whether CLIENT PAUSE WRITE holds back one of the commands in `queue`.
    may_write: bool = false,
    /// Whether one of them is a command that writes.
    has_write: bool = false,
    /// Whether one of them may take memory.
    may_need_memory: bool = false,
    /// Whether this is for the commands that a script runs. Then `is_in_exec` is set too.
    is_in_script: bool = false,
    /// In a cluster: where the keys are of the commands in `queue`, or that the script has used.
    slots: Slots = .none,

    pub fn init(allocator: std.mem.Allocator) TxState {
        return TxState{
            .allocator = allocator,
            .active = false,
            .queue = std.ArrayList(QueuedCommand).empty,
            .watched_keys = std.ArrayList(WatchedKey).empty,
            .dirty = false,
        };
    }

    pub fn deinit(self: *TxState) void {
        for (self.queue.items) |*qc| {
            qc.deinit(self.allocator);
        }
        self.queue.deinit(self.allocator);

        self.unwatchAll();
        self.watched_keys.deinit(self.allocator);
    }

    /// Reset the transaction state (after EXEC or DISCARD)
    pub fn reset(self: *TxState) void {
        for (self.queue.items) |*qc| {
            qc.deinit(self.allocator);
        }
        self.queue.clearRetainingCapacity();
        self.queued_len = 0;

        self.unwatchAll();
        self.active = false;
        self.has_refused = false;
        self.may_write = false;
        self.has_write = false;
        self.may_need_memory = false;
        self.slots = .none;
    }

    /// Queue a raw command (takes ownership of `data`)
    pub fn enqueue(self: *TxState, data: []const u8) !void {
        try self.queue.append(self.allocator, QueuedCommand{ .data = data });
        self.queued_len += data.len;
    }

    /// Watch a key of the database `storage`
    pub fn watch(self: *TxState, storage: *Storage, key: []const u8) !void {
        if (self.isWatched(storage, key)) return;
        const owned = try self.allocator.dupe(u8, key);
        errdefer self.allocator.free(owned);
        try self.watched_keys.append(self.allocator, .{
            .storage = storage,
            .key = owned,
            .existed = storage.data.contains(key),
        });
        if (self.turn == null) if (storage.turn) |turn| {
            turn.watching.append(&self.node);
            self.turn = turn;
        };
    }

    pub fn unwatchAll(self: *TxState) void {
        for (self.watched_keys.items) |watched| self.allocator.free(watched.key);
        self.watched_keys.clearRetainingCapacity();
        self.dirty = false;
        if (self.turn) |turn| turn.watching.remove(&self.node);
        self.turn = null;
    }

    /// Check if a key is being watched
    pub fn isWatched(self: *const TxState, storage: *const Storage, key: []const u8) bool {
        for (self.watched_keys.items) |watched| {
            if (watched.storage == storage and std.mem.eql(u8, watched.key, key)) return true;
        }
        return false;
    }

    /// A command has changed the keys among `words`, in `storage` or, if that is null, in any
    /// database.
    pub fn keysChanged(self: *TxState, storage: ?*const Storage, words: []const []const u8) void {
        if (self.dirty) return;
        for (self.watched_keys.items) |watched| {
            if (storage) |changed| if (watched.storage != changed) continue;
            for (words) |word| {
                if (std.mem.eql(u8, watched.key, word)) self.dirty = true;
            }
        }
    }

    /// The databases have been emptied or exchanged.
    pub fn everythingChanged(self: *TxState) void {
        for (self.watched_keys.items) |watched| {
            if (watched.existed or watched.storage.data.contains(watched.key)) self.dirty = true;
        }
    }

    /// Whether the watched keys are not as they were, so that EXEC must do nothing. No command
    /// says so when a key expires.
    pub fn mustAbort(self: *const TxState) bool {
        if (self.dirty) return true;
        for (self.watched_keys.items) |watched| {
            if (watched.existed and !watched.storage.data.contains(watched.key)) return true;
        }
        return false;
    }
};

/// Handle MULTI command — begin a transaction block
/// Returns +OK or error if already in transaction
pub fn cmdMulti(allocator: std.mem.Allocator, tx: *TxState, args: []const RespValue) ![]const u8 {
    _ = args;
    var w = Writer.init(allocator);
    defer w.deinit();

    if (tx.active) {
        return w.writeError("ERR MULTI calls can not be nested");
    }

    tx.active = true;
    return w.writeOK();
}

/// Handle DISCARD command — abort a transaction block
pub fn cmdDiscard(allocator: std.mem.Allocator, tx: *TxState, args: []const RespValue) ![]const u8 {
    _ = args;
    var w = Writer.init(allocator);
    defer w.deinit();

    if (!tx.active) {
        return w.writeError("ERR DISCARD without MULTI");
    }

    tx.reset();
    return w.writeOK();
}

/// Handle WATCH key [key ...] — watch keys for modification
pub fn cmdWatch(
    allocator: std.mem.Allocator,
    tx: *TxState,
    storage: *Storage,
    args: []const RespValue,
) ![]const u8 {
    var w = Writer.init(allocator);
    defer w.deinit();

    if (tx.active) {
        return w.writeError("ERR WATCH inside MULTI is not allowed");
    }

    if (args.len < 2) {
        return w.writeError("ERR wrong number of arguments for 'watch' command");
    }

    for (args[1..]) |arg| {
        const key = switch (arg) {
            .bulk_string => |s| s,
            else => return w.writeError("ERR wrong type of argument"),
        };
        try tx.watch(storage, key);
    }

    return w.writeOK();
}

/// Handle UNWATCH command — unwatch all keys
pub fn cmdUnwatch(allocator: std.mem.Allocator, tx: *TxState, args: []const RespValue) ![]const u8 {
    _ = args;
    var w = Writer.init(allocator);
    defer w.deinit();

    tx.unwatchAll();
    return w.writeOK();
}

// ─── Unit Tests ───────────────────────────────────────────────────────────────

test "TxState init and deinit" {
    const allocator = std.testing.allocator;
    var tx = TxState.init(allocator);
    defer tx.deinit();

    try std.testing.expect(!tx.active);
    try std.testing.expect(!tx.dirty);
    try std.testing.expectEqual(@as(usize, 0), tx.queue.items.len);
    try std.testing.expectEqual(@as(usize, 0), tx.watched_keys.items.len);
}

test "TxState enqueue and reset" {
    const allocator = std.testing.allocator;
    var tx = TxState.init(allocator);
    defer tx.deinit();

    const data = try allocator.dupe(u8, "*1\r\n$4\r\nPING\r\n");
    try tx.enqueue(data);
    try std.testing.expectEqual(@as(usize, 1), tx.queue.items.len);

    tx.reset();
    try std.testing.expectEqual(@as(usize, 0), tx.queue.items.len);
    try std.testing.expect(!tx.active);
}

test "cmdMulti returns OK" {
    const allocator = std.testing.allocator;
    var tx = TxState.init(allocator);
    defer tx.deinit();

    const args = [_]RespValue{RespValue{ .bulk_string = "MULTI" }};
    const result = try cmdMulti(allocator, &tx, &args);
    defer allocator.free(result);

    try std.testing.expectEqualStrings("+OK\r\n", result);
    try std.testing.expect(tx.active);
}

test "cmdMulti nested returns error" {
    const allocator = std.testing.allocator;
    var tx = TxState.init(allocator);
    defer tx.deinit();

    tx.active = true;
    const args = [_]RespValue{RespValue{ .bulk_string = "MULTI" }};
    const result = try cmdMulti(allocator, &tx, &args);
    defer allocator.free(result);

    try std.testing.expect(std.mem.startsWith(u8, result, "-"));
}

test "cmdDiscard without MULTI returns error" {
    const allocator = std.testing.allocator;
    var tx = TxState.init(allocator);
    defer tx.deinit();

    const args = [_]RespValue{RespValue{ .bulk_string = "DISCARD" }};
    const result = try cmdDiscard(allocator, &tx, &args);
    defer allocator.free(result);

    try std.testing.expect(std.mem.startsWith(u8, result, "-"));
}

test "cmdDiscard with MULTI resets state" {
    const allocator = std.testing.allocator;
    var tx = TxState.init(allocator);
    defer tx.deinit();

    tx.active = true;
    const args = [_]RespValue{RespValue{ .bulk_string = "DISCARD" }};
    const result = try cmdDiscard(allocator, &tx, &args);
    defer allocator.free(result);

    try std.testing.expectEqualStrings("+OK\r\n", result);
    try std.testing.expect(!tx.active);
}

test "cmdWatch outside MULTI" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();
    var tx = TxState.init(allocator);
    defer tx.deinit();

    const args = [_]RespValue{
        RespValue{ .bulk_string = "WATCH" },
        RespValue{ .bulk_string = "key1" },
    };
    const result = try cmdWatch(allocator, &tx, storage, &args);
    defer allocator.free(result);

    try std.testing.expectEqualStrings("+OK\r\n", result);
    try std.testing.expect(tx.isWatched(storage, "key1"));
}

test "cmdWatch inside MULTI returns error" {
    const allocator = std.testing.allocator;
    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();
    var tx = TxState.init(allocator);
    defer tx.deinit();

    tx.active = true;
    const args = [_]RespValue{
        RespValue{ .bulk_string = "WATCH" },
        RespValue{ .bulk_string = "key1" },
    };
    const result = try cmdWatch(allocator, &tx, storage, &args);
    defer allocator.free(result);

    try std.testing.expect(std.mem.startsWith(u8, result, "-"));
}
