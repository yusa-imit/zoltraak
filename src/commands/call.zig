//! One command of a client while it runs: its words, its database and its reply.
//!
//! A command is a function that gets a `Call` and writes one value into the reply. When it runs,
//! the number of words is right. It checks everything that can be wrong with them before it
//! changes anything, and ends with `fail` if something is. A key of another type is an error that
//! it only has to pass on.
//!
//! Allocation: `arena` lives as long as the command.

const std = @import("std");
const command_turn = @import("../storage/command_turn.zig");
const memory = @import("../storage/memory.zig");
const notifications = @import("../storage/notifications.zig");
const numbers = @import("../utils/numbers.zig");
const PubSub = @import("../storage/pubsub.zig").PubSub;
const Reply = @import("../protocol/reply.zig").Reply;
const Session = @import("dispatch.zig").Session;

const Allocator = std.mem.Allocator;
const Storage = memory.Storage;

pub const wrong_type_message =
    "WRONGTYPE Operation against a key holding the wrong kind of value";

pub const Command = *const fn (*Call) anyerror!void;

/// Who has sent a command.
pub const Client = struct {
    id: u64,
    is_resp3: bool,
    /// Whether EXEC or a script runs the command.
    is_in_exec: bool,
    is_in_script: bool,
    /// What this client and all others listen to.
    pubsub: *PubSub,
    /// For the commands of a script.
    session: *const Session,
};

pub const Call = struct {
    arena: Allocator,
    client: Client,
    /// The database of the client, which is one of `databases`.
    storage: *Storage,
    databases: []Storage,
    /// The first one is the name of the command.
    words: []const []const u8,
    reply: Reply,
    /// What is wrong if the command ends with `error.Refused`.
    refusal: []const u8 = "",
    /// Whether the command has changed anything.
    has_changed: bool = false,
    /// What the log and the replicas get then, if it is not `words`.
    passed_on: ?[]const []const u8 = null,
    /// Whether the client gets no reply.
    is_silent: bool = false,

    pub const Error = error{ Refused, OutOfMemory };

    pub fn fail(self: *Call, comptime format: []const u8, args: anytype) Error {
        self.refusal = try std.fmt.allocPrint(self.arena, format, args);
        return error.Refused;
    }

    pub fn failSyntax(self: *Call) Error {
        return self.fail("ERR syntax error", .{});
    }

    pub fn failWordCount(self: *Call) Error {
        const name = try std.ascii.allocLowerString(self.arena, self.words[0]);
        return self.fail("ERR wrong number of arguments for '{s}' command", .{name});
    }

    /// Fail if there are more words than that.
    pub fn atMost(self: *Call, count_max: usize) Error!void {
        if (self.words.len > count_max) return self.failWordCount();
    }

    /// The few commands that have no reply say so.
    pub fn beSilent(self: *Call) void {
        self.is_silent = true;
    }

    pub fn key(self: *const Call) []const u8 {
        return self.words[1];
    }

    /// Whether a word is `option`, in any case.
    pub fn is(self: *const Call, index: usize, option: []const u8) bool {
        return index < self.words.len and std.ascii.eqlIgnoreCase(self.words[index], option);
    }

    pub fn integer(self: *Call, index: usize) Error!i64 {
        return numbers.parseInt(i64, self.words[index]) catch
            self.fail("ERR value is not an integer or out of range", .{});
    }

    /// The database whose number a word is.
    pub fn database(self: *Call, index: usize) Error!*Storage {
        const number = std.math.cast(i32, try self.integer(index)) orelse
            return self.fail("ERR value is out of range, value must between {d} and {d}", .{
                std.math.minInt(i32), std.math.maxInt(i32),
            });
        const place = std.math.cast(usize, number) orelse self.databases.len;
        if (place < self.databases.len) return &self.databases[place];
        return self.fail("ERR DB index is out of range", .{});
    }

    /// An integer that is zero or more. `message` is for one below that.
    pub fn count(self: *Call, index: usize, comptime message: []const u8) Error!usize {
        return self.integerFrom(index, 0, message);
    }

    pub fn integerFrom(
        self: *Call,
        index: usize,
        least: i64,
        comptime message: []const u8,
    ) Error!usize {
        const value = numbers.parseInt(i64, self.words[index]) catch
            return self.fail("ERR " ++ message, .{});
        if (value < least) return self.fail("ERR " ++ message, .{});
        return @intCast(value);
    }

    pub const TimeUnit = enum {
        ex,
        px,
        exat,
        pxat,

        /// Null if the word is none of them.
        pub fn parse(word: []const u8) ?TimeUnit {
            for (std.enums.values(TimeUnit)) |unit| {
                if (std.ascii.eqlIgnoreCase(word, @tagName(unit))) return unit;
            }
            return null;
        }
    };

    /// When a key expires, in milliseconds since 1970: after so many seconds (`ex`) or milliseconds
    /// (`px`), or at such a time.
    pub fn expiry(self: *Call, index: usize, unit: TimeUnit) Error!i64 {
        const value = try self.integer(index);
        const base_ms = switch (unit) {
            .ex, .px => self.storage.nowMs(),
            .exat, .pxat => 0,
        };
        const unit_ms: i64 = switch (unit) {
            .ex, .exat => 1000,
            .px, .pxat => 1,
        };
        if (value > 0) {
            if (numbers.expiryMs(base_ms, value, unit_ms)) |time_ms| return time_ms else |_| {}
        }
        const name = try std.ascii.allocLowerString(self.arena, self.words[0]);
        return self.fail("ERR invalid expire time in '{s}' command", .{name});
    }

    /// Say that a command has changed a key. `event` is for whoever listens to such changes.
    pub fn noteChange(
        self: *Call,
        class: notifications.NotificationFlag,
        event: []const u8,
        changed_key: []const u8,
    ) void {
        self.noteChangeIn(self.storage, class, event, changed_key);
    }

    pub fn noteChangeIn(
        self: *Call,
        storage: *Storage,
        class: notifications.NotificationFlag,
        event: []const u8,
        changed_key: []const u8,
    ) void {
        self.has_changed = true;
        storage.noteChange(changed_key);
        storage.notify(class, event, changed_key);
    }

    /// Say that a command has changed something of a key that nobody hears of who watches it.
    pub fn noteInnerChange(self: *Call, changed_key: []const u8) void {
        self.has_changed = true;
        self.storage.noteInnerChange(changed_key);
    }

    /// Say that a command has changed something that is no key.
    pub fn noteOtherChange(self: *Call) void {
        self.has_changed = true;
        self.storage.incrementDirty(1);
    }

    /// Let the log and the replicas have another command than this one. Whoever runs it on the same
    /// data has to get the same data, so chance, the order inside a set and other servers must
    /// have no part in it. It lasts as long as `arena`.
    pub fn passOn(self: *Call, words: []const []const u8) void {
        self.passed_on = words;
    }

    /// Remove a key that has nothing in it any more, or that something else takes the place of.
    pub fn removeKey(self: *Call, removed_key: []const u8) void {
        self.has_changed = true;
        self.storage.removeKey(removed_key);
    }

    /// The timeout of a command that waits, in milliseconds.
    pub fn timeout(self: *Call, index: usize) Error!u64 {
        return command_turn.parseTimeout(self.words[index]) catch |err|
            self.fail("{s}", .{command_turn.describeTimeoutError(err)});
    }

    /// Wait until it is worth to look again. Returns false if the time is over.
    pub fn waitAgain(self: *Call, wait: *command_turn.Wait) !bool {
        const wake = try wait.next();
        return switch (wake) {
            .changed => true,
            .timed_out => false,
            .unblocked, .became_replica => self.fail("{s}", .{wake.message()}),
        };
    }

    /// The words of LMPOP and ZMPOP: numkeys key [key ...] first|last [COUNT count]. `start` is
    /// where the number of keys is.
    pub fn popOptions(
        self: *Call,
        start: usize,
        comptime first: []const u8,
        comptime last: []const u8,
    ) Error!PopOptions {
        const keys_count = try self.integerFrom(start, 1, "numkeys should be greater than 0");
        const keys_start = start + 1;
        if (keys_count >= self.words.len - keys_start) return self.failSyntax();
        const end = keys_start + keys_count;
        if (!self.is(end, first) and !self.is(end, last)) return self.failSyntax();
        const option = end + 1;
        var pop_count: usize = 1;
        if (option < self.words.len) {
            if (!self.is(option, "COUNT")) return self.failSyntax();
            if (option + 1 == self.words.len) return self.failSyntax();
            pop_count = try self.integerFrom(option + 1, 1, "count should be greater than 0");
            if (option + 2 < self.words.len) return self.failSyntax();
        }
        const keys = self.words[keys_start..end];
        return .{ .keys = keys, .is_last = self.is(end, last), .count = pop_count };
    }

    /// The count of a command that takes elements by chance.
    pub fn choiceCount(self: *Call, index: usize) Error!i64 {
        const value = try self.integer(index);
        const max = std.math.maxInt(i64);
        if (value < -max) {
            const message = "ERR value is out of range, value must between {d} and {d}";
            return self.fail(message, .{ -max, max });
        }
        // To ask for more than that, each as often as it comes, would only use up the memory
        if (value < -(1 << 24)) return self.fail("ERR value is out of range", .{});
        return value;
    }

    /// Refuse a count of pairs that Redis could not count one by one.
    pub fn refuseManyPairs(self: *Call, pairs_count: i64) Error!void {
        const max = std.math.maxInt(i64) / 2;
        if (pairs_count > max) return self.fail("ERR value is out of range", .{});
    }

    /// The numbers below `end` that such a command takes: so many different ones, if there are, or
    /// with a count below zero any ones, which may be the same.
    pub fn choosePlaces(self: *Call, end: usize, choice: i64) ![]const usize {
        const amount: usize = std.math.cast(usize, @abs(choice)) orelse std.math.maxInt(usize);
        if (choice >= 0) return self.randomPlaces(end, @min(end, amount));
        var source: std.Random.IoSource = .{ .io = self.storage.io };
        const random = source.interface();
        const places = try self.arena.alloc(usize, amount);
        for (places) |*place| place.* = random.uintLessThan(usize, end);
        return places;
    }

    /// `amount` different numbers below `end`.
    pub fn randomPlaces(self: *Call, end: usize, amount: usize) ![]const usize {
        std.debug.assert(amount <= end);
        var source: std.Random.IoSource = .{ .io = self.storage.io };
        const random = source.interface();
        // Every choice is as likely as any other, and takes one random number for each place
        var places: std.AutoArrayHashMapUnmanaged(usize, void) = .empty;
        try places.ensureTotalCapacity(self.arena, amount);
        for (end - amount..end) |last| {
            const place = random.uintAtMost(usize, last);
            const is_taken = places.contains(place);
            places.putAssumeCapacityNoClobber(if (is_taken) last else place, {});
        }
        return places.keys();
    }
};

/// Where to pop from, and how much.
pub const PopOptions = struct { keys: []const []const u8, is_last: bool, count: usize };

/// Run a command. The reply is there then, also if it is an error.
pub fn run(call: *Call, command: Command) !void {
    command(call) catch |err| switch (err) {
        error.Refused => try call.reply.refuse(call.refusal),
        error.WrongType => try call.reply.refuse(wrong_type_message),
        else => return err,
    };
    std.debug.assert(call.is_silent == (call.reply.bytes.items.len == 0));
}
