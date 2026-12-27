//! How commands take turns and wait, and how a transaction notices that its keys have changed.
//! `test_connections.zig` tests the same with clients of a server.

const std = @import("std");
const zoltraak = @import("zoltraak");

const command_turn = zoltraak.command_turn;
const testing = std.testing;
const CommandTurn = command_turn.CommandTurn;
const Io = std.Io;
const Storage = zoltraak.storage.Storage;
const TxState = zoltraak.transactions_commands.TxState;
const Wait = command_turn.Wait;
const Wake = command_turn.Wake;
const parseTimeout = command_turn.parseTimeout;

/// What tests have in place of a client that runs BLPOP: it takes one of `data` when there is any.
const Taker = struct {
    turn: *CommandTurn,
    storage: *Storage,
    data: *u32,
    timeout_ms: u64 = 0,
    order: *std.ArrayList(u32),
    number: u32,

    fn run(self: Taker) !Wake {
        const io = testing.io;
        const keys = [_][]const u8{"key"};
        try self.turn.take();
        defer self.turn.pass();
        self.turn.may_wait = true;
        var wait = Wait.init(self.storage, &keys, self.timeout_ms);
        defer wait.deinit();
        while (self.data.* == 0) {
            const wake = try wait.next();
            // Time for others to get in between if they could
            try io.sleep(.fromMilliseconds(1), .awake);
            if (wake != .changed) return wake;
        }
        self.data.* -= 1;
        try self.order.append(testing.allocator, self.number);
        return .changed;
    }
};

fn awakeMs() i64 {
    return Io.Clock.awake.now(testing.io).toMilliseconds();
}

fn waitUntilWaiting(turn: *CommandTurn, count: usize) !void {
    for (0..5000) |_| {
        const count_now = blk: {
            turn.takeUncancelable();
            defer turn.pass();
            break :blk turn.waits.len();
        };
        if (count_now == count) return;
        try testing.io.sleep(.fromMilliseconds(1), .awake);
    }
    return error.NotWaiting;
}

/// Take the turn, note in which round of another task that was, and pass it on.
fn noteRound(turn: *CommandTurn, round: *const u32) Io.Cancelable!u32 {
    try turn.take();
    defer turn.pass();
    return round.*;
}

fn waitForLine(turn: *CommandTurn, count: usize) !void {
    for (0..5000) |_| {
        const count_now = blk: {
            turn.mutex.lockUncancelable(testing.io);
            defer turn.mutex.unlock(testing.io);
            break :blk turn.line.len();
        };
        if (count_now == count) return;
        try testing.io.sleep(.fromMilliseconds(1), .awake);
    }
    return error.NotInLine;
}

test "whoever takes the turn again and again lets the others have it" {
    const io = testing.io;
    var turn: CommandTurn = .{ .io = io };
    var round: u32 = 0;
    var others: [4]Io.Future(Io.Cancelable!u32) = undefined;
    turn.takeUncancelable();
    for (&others, 0..) |*other, i| {
        other.* = try io.concurrent(noteRound, .{ &turn, &round });
        try waitForLine(&turn, i + 1);
    }
    for (0..100) |_| {
        // Such as a command that takes long
        try io.sleep(.fromMilliseconds(1), .awake);
        turn.pass();
        turn.takeUncancelable();
        round += 1;
    }
    turn.pass();
    for (&others) |*other| {
        // One round each if nobody was faster, and one or two before the first
        const round_noted = try other.await(io);
        try testing.expect(round_noted <= 2 * others.len + 1);
    }
    try testing.expect(!turn.is_taken);
}

test "a client may keep the turn, but not for long and not from those who wait for data" {
    const storage = try Storage.init(testing.allocator, testing.io, 6379, "127.0.0.1");
    defer storage.deinit();
    var turn: CommandTurn = .{ .io = testing.io };
    storage.turn = &turn;
    var data: u32 = 0;
    var order = std.ArrayList(u32).empty;
    defer order.deinit(testing.allocator);
    const taker: Taker = .{
        .turn = &turn,
        .storage = storage,
        .data = &data,
        .order = &order,
        .number = 1,
    };
    var taking = try testing.io.concurrent(Taker.run, .{taker});
    try waitUntilWaiting(&turn, 1);

    turn.takeUncancelable();
    turn.started_us = 1000;
    try testing.expect(turn.keep(1100));
    turn.started_us = 1100;
    try testing.expect(turn.keep(1499));
    // The time counts from the first command
    turn.started_us = 1499;
    try testing.expect(!turn.keep(1500));
    turn.pass();

    turn.takeUncancelable();
    turn.started_us = 1500;
    try testing.expect(turn.keep(1600));
    turn.startLending();
    try testing.expect(!turn.keep(1600));
    turn.stopLending();
    data = 1;
    turn.keysChanged(storage, &.{ "RPUSH", "key" });
    try testing.expect(!turn.keep(1600));
    turn.pass();
    try testing.expectEqual(Wake.changed, try taking.await(testing.io));
    try testing.expectEqual(@as(u32, 0), data);
}

test "whoever is canceled in line leaves it" {
    const io = testing.io;
    var turn: CommandTurn = .{ .io = io };
    const round: u32 = 7;
    turn.takeUncancelable();
    var first = try io.concurrent(noteRound, .{ &turn, &round });
    try waitForLine(&turn, 1);
    var second = try io.concurrent(noteRound, .{ &turn, &round });
    try waitForLine(&turn, 2);
    try testing.expectError(error.Canceled, first.cancel(io));
    turn.pass();
    try testing.expectEqual(7, try second.await(io));
    try testing.expect(!turn.is_taken);
    try testing.expectEqual(0, turn.line.len());
}

test "waits are served in the order in which they came, before anyone else" {
    const storage = try Storage.init(testing.allocator, testing.io, 6379, "127.0.0.1");
    defer storage.deinit();
    var turn: CommandTurn = .{ .io = testing.io };
    storage.turn = &turn;
    var data: u32 = 0;
    var order = std.ArrayList(u32).empty;
    defer order.deinit(testing.allocator);

    var takers: [8]Io.Future(@typeInfo(@TypeOf(Taker.run)).@"fn".return_type.?) = undefined;
    for (&takers, 0..) |*future, i| {
        const taker: Taker = .{
            .turn = &turn,
            .storage = storage,
            .data = &data,
            .order = &order,
            .number = @intCast(i),
        };
        future.* = try testing.io.concurrent(Taker.run, .{taker});
        try waitUntilWaiting(&turn, i + 1);
    }

    turn.takeUncancelable();
    turn.keysChanged(storage, &.{ "SET", "other" });
    try testing.expectEqual(@as(u32, 0), turn.ready_count);
    data = 5;
    turn.keysChanged(storage, &.{ "RPUSH", "key" });
    turn.pass();
    // All five are done before this gets the turn
    turn.takeUncancelable();
    try testing.expectEqualSlices(u32, &.{ 0, 1, 2, 3, 4 }, order.items);
    try testing.expectEqual(@as(u32, 0), data);
    // The others have kept their places
    data = 3;
    turn.everythingChanged();
    turn.pass();
    for (&takers) |*future| {
        try testing.expectEqual(Wake.changed, try future.await(testing.io));
    }
    try testing.expectEqualSlices(u32, &.{ 0, 1, 2, 3, 4, 5, 6, 7 }, order.items);
    try testing.expect(!turn.hasObservers());
}

test "a wait ends by its timeout, by UNBLOCK and by cancelation" {
    const storage = try Storage.init(testing.allocator, testing.io, 6379, "127.0.0.1");
    defer storage.deinit();
    var turn: CommandTurn = .{ .io = testing.io };
    storage.turn = &turn;
    var data: u32 = 0;
    var order = std.ArrayList(u32).empty;
    defer order.deinit(testing.allocator);
    var taker: Taker = .{
        .turn = &turn,
        .storage = storage,
        .data = &data,
        .order = &order,
        .timeout_ms = 30,
        .number = 0,
    };

    const start_ms = awakeMs();
    try testing.expectEqual(Wake.timed_out, try taker.run());
    try testing.expect(awakeMs() - start_ms >= 29);

    taker.timeout_ms = 0;
    for ([_]Wake{ .timed_out, .unblocked, .became_replica }) |wake| {
        var waiting = try testing.io.concurrent(Taker.run, .{taker});
        try waitUntilWaiting(&turn, 1);
        turn.takeUncancelable();
        const wait: *Wait = @fieldParentPtr("node", turn.waits.first.?);
        wait.ended = wake;
        turn.everythingChanged();
        turn.pass();
        try testing.expectEqual(wake, try waiting.await(testing.io));
    }

    var waiting = try testing.io.concurrent(Taker.run, .{taker});
    try waitUntilWaiting(&turn, 1);
    try testing.expectError(error.Canceled, waiting.cancel(testing.io));
    // The turn is free, and the wait is gone
    try testing.expect(!turn.is_taken);
    try testing.expect(!turn.hasObservers());
}

test "a command that must not wait times out at once" {
    const storage = try Storage.init(testing.allocator, testing.io, 6379, "127.0.0.1");
    defer storage.deinit();
    var turn: CommandTurn = .{ .io = testing.io };
    storage.turn = &turn;
    turn.takeUncancelable();
    defer turn.pass();
    var wait = Wait.init(storage, &.{}, 0);
    defer wait.deinit();
    try testing.expectEqual(Wake.timed_out, try wait.next());
}

test "parseTimeout takes seconds with a fraction" {
    const cases = [_]struct { []const u8, error{ InvalidTimeout, NegativeTimeout }!u64 }{
        .{ "0", 0 },                                      .{ "1", 1000 },
        .{ "0.25", 250 },                                 .{ "0.0001", 1 },
        .{ "-1", error.NegativeTimeout },                 .{ "x", error.InvalidTimeout },
        .{ "nan", error.InvalidTimeout },                 .{ "inf", error.InvalidTimeout },
        .{ "1e300", error.InvalidTimeout },               .{ "", error.InvalidTimeout },
        .{ "9223372036854775807", error.InvalidTimeout },
    };
    for (cases) |case| {
        try testing.expectEqualDeep(case[1], parseTimeout(case[0]));
    }
}

test "TxState keeps apart the keys of two databases" {
    const allocator = testing.allocator;
    const storage = try Storage.init(allocator, testing.io, 6379, "127.0.0.1");
    defer storage.deinit();
    const other = try Storage.init(allocator, testing.io, 6379, "127.0.0.1");
    defer other.deinit();
    var tx = TxState.init(allocator);
    defer tx.deinit();

    try tx.watch(storage, "key1");
    try testing.expect(tx.isWatched(storage, "key1"));
    try testing.expect(!tx.isWatched(storage, "key2"));
    try testing.expect(!tx.isWatched(other, "key1"));

    tx.keysChanged(storage, &.{ "SET", "key2", "value" });
    tx.keysChanged(other, &.{ "SET", "key1", "value" });
    try testing.expect(!tx.mustAbort());
    tx.keysChanged(storage, &.{ "SET", "key1", "value" });
    try testing.expect(tx.mustAbort());
    tx.reset();
    try testing.expect(!tx.mustAbort());

    // MOVE has two databases
    try tx.watch(other, "key1");
    tx.keysChanged(null, &.{ "MOVE", "key1", "1" });
    try testing.expect(tx.mustAbort());
}

test "TxState notices that a watched key is gone" {
    const allocator = testing.allocator;
    const storage = try Storage.init(allocator, testing.io, 6379, "127.0.0.1");
    defer storage.deinit();
    var tx = TxState.init(allocator);
    defer tx.deinit();

    try tx.watch(storage, "missing");
    tx.everythingChanged();
    try testing.expect(!tx.mustAbort());

    try storage.set("key", "value", storage.nowMs() + 20);
    try tx.watch(storage, "key");
    try testing.expect(!tx.mustAbort());
    try testing.io.sleep(.fromMilliseconds(25), .awake);
    try testing.expect(tx.mustAbort());
}
