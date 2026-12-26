//! The users of ACL SETUSER, and what each of them may do.
//!
//! A user has one set of permissions, and may have more of them that are called selectors. One of
//! them has to allow a whole command: the command itself, its keys and its channels.
//!
//! Allocation: a user lives in an arena. A change copies the user into a new one, so a wrong rule
//! changes nothing, and nothing is freed one by one. The place of a `User` stays the same.

const std = @import("std");
const command_keys = @import("../commands/command_keys.zig");
const command_table = @import("../commands/command_table.zig");
const glob = @import("../utils/glob.zig");

const Allocator = std.mem.Allocator;
const ArenaAllocator = std.heap.ArenaAllocator;
const Command = command_table.Command;
const Sha256 = std.crypto.hash.sha2.Sha256;

pub const default_name = "default";

/// The digest of a password in hexadecimal digits.
pub const Password = [Sha256.digest_length * 2]u8;

pub fn passwordOf(text: []const u8) Password {
    var digest: [Sha256.digest_length]u8 = undefined;
    Sha256.hash(text, &digest, .{});
    return std.fmt.bytesToHex(digest, .lower);
}

/// Why a command may not run.
pub const Denial = union(enum) {
    command,
    /// The place of the key among the words. It is the name of the command, at 0, if the command
    /// comes upon keys that it does not name.
    key: usize,
    channel: usize,

    /// Of the reasons of several permissions, the one that came the furthest is told.
    fn isBefore(self: Denial, other: Denial) bool {
        if (@backingInt(self) != @backingInt(other)) {
            return @backingInt(self) < @backingInt(other);
        }
        return switch (self) {
            .command => false,
            .key => |index| index < other.key,
            .channel => |index| index < other.channel,
        };
    }
};

pub const RuleError = error{
    BadHash,
    ChannelAfterAll,
    KeyAfterAll,
    NoSuchPassword,
    OutOfMemory,
    Syntax,
    UnknownCommand,
    WordOfSubcommand,
};

/// What Redis says about a wrong rule.
pub fn describe(err: RuleError) []const u8 {
    return switch (err) {
        error.UnknownCommand => "Unknown command or category name in ACL",
        error.Syntax => "Syntax error",
        error.KeyAfterAll => "Adding a pattern after the * pattern (or the 'allkeys' flag) is " ++
            "not valid and does not have any effect. Try 'resetkeys' to start with an empty " ++
            "list of patterns",
        error.ChannelAfterAll => "Adding a pattern after the * pattern (or the 'allchannels' " ++
            "flag) is not valid and does not have any effect. Try 'resetchannels' to start " ++
            "with an empty list of channels",
        error.NoSuchPassword => "The password you are trying to remove from the user does not " ++
            "exist",
        error.BadHash => "The password hash must be exactly 64 characters and contain only " ++
            "lowercase hexadecimal characters",
        error.WordOfSubcommand => "Allowing first-arg of a subcommand is not supported",
        error.OutOfMemory => "Out of memory",
    };
}

const Commands = std.StaticBitSet(command_table.numbers_count);

pub const Permissions = struct {
    commands: Commands = .empty,
    /// Whether the rules start with `+@all`, which is also about commands of modules.
    has_all: bool = false,
    /// The rules about commands after that, as they were given: "+@read", "-get".
    rules: std.ArrayList([]const u8) = .empty,
    /// For `+select|0`: a command may run if this is the word after it.
    first_words: std.ArrayList(FirstWord) = .empty,
    has_all_keys: bool = false,
    keys: std.ArrayList(KeyPattern) = .empty,
    has_all_channels: bool = false,
    channels: std.ArrayList([]const u8) = .empty,

    const FirstWord = struct { command: usize, word: []const u8 };

    const KeyPattern = struct {
        pattern: []const u8,
        reads: bool,
        writes: bool,
    };

    fn copy(self: *const Permissions, arena: Allocator) !Permissions {
        var made = self.*;
        made.rules = try .initCapacity(arena, self.rules.items.len + 1);
        for (self.rules.items) |rule| made.rules.appendAssumeCapacity(try arena.dupe(u8, rule));
        made.first_words = try .initCapacity(arena, self.first_words.items.len + 1);
        for (self.first_words.items) |first| {
            const word = try arena.dupe(u8, first.word);
            made.first_words.appendAssumeCapacity(.{ .command = first.command, .word = word });
        }
        made.keys = try .initCapacity(arena, self.keys.items.len + 1);
        for (self.keys.items) |key| {
            var copied = key;
            copied.pattern = try arena.dupe(u8, key.pattern);
            made.keys.appendAssumeCapacity(copied);
        }
        made.channels = try .initCapacity(arena, self.channels.items.len + 1);
        for (self.channels.items) |channel| {
            made.channels.appendAssumeCapacity(try arena.dupe(u8, channel));
        }
        return made;
    }

    /// `rule` is not empty.
    fn apply(self: *Permissions, arena: Allocator, rule: []const u8) RuleError!void {
        const is = std.ascii.eqlIgnoreCase;
        if (is(rule, "allkeys") or is(rule, "~*")) {
            self.has_all_keys = true;
            self.keys.clearRetainingCapacity();
        } else if (is(rule, "resetkeys")) {
            self.has_all_keys = false;
            self.keys.clearRetainingCapacity();
        } else if (is(rule, "allchannels") or is(rule, "&*")) {
            self.has_all_channels = true;
            self.channels.clearRetainingCapacity();
        } else if (is(rule, "resetchannels")) {
            self.has_all_channels = false;
            self.channels.clearRetainingCapacity();
        } else if (is(rule, "allcommands") or is(rule, "+@all")) {
            self.setAllCommands(true);
        } else if (is(rule, "nocommands") or is(rule, "-@all")) {
            self.setAllCommands(false);
        } else switch (rule[0]) {
            '~', '%' => try self.addKeys(arena, rule),
            '&' => try self.addChannel(arena, rule[1..]),
            '+', '-' => try self.setCommands(arena, rule),
            else => return error.Syntax,
        }
    }

    fn setAllCommands(self: *Permissions, are_allowed: bool) void {
        self.commands = if (are_allowed) .full else .empty;
        self.has_all = are_allowed;
        self.rules.clearRetainingCapacity();
        self.first_words.clearRetainingCapacity();
    }

    /// `~pattern`, or with `%R`, `%W` or `%RW` in front of it.
    fn addKeys(self: *Permissions, arena: Allocator, rule: []const u8) RuleError!void {
        if (self.has_all_keys) return error.KeyAfterAll;
        const start = std.mem.findScalar(u8, rule, '~') orelse rule.len;
        var key: KeyPattern = .{ .pattern = "", .reads = rule[0] == '~', .writes = rule[0] == '~' };
        for (rule[@min(1, start)..start]) |letter| switch (letter) {
            'R', 'r' => key.reads = true,
            'W', 'w' => key.writes = true,
            else => return error.Syntax,
        };
        if (!key.reads and !key.writes) return error.Syntax;
        const pattern = rule[@min(start + 1, rule.len)..];
        if (hasSpace(pattern)) return error.Syntax;
        if (key.reads and key.writes and std.mem.eql(u8, pattern, "*")) {
            return self.apply(arena, "allkeys");
        }
        for (self.keys.items) |*known| if (std.mem.eql(u8, known.pattern, pattern)) {
            known.reads = known.reads or key.reads;
            known.writes = known.writes or key.writes;
            return;
        };
        key.pattern = try arena.dupe(u8, pattern);
        try self.keys.append(arena, key);
    }

    fn addChannel(self: *Permissions, arena: Allocator, pattern: []const u8) RuleError!void {
        if (self.has_all_channels) return error.ChannelAfterAll;
        if (hasSpace(pattern)) return error.Syntax;
        for (self.channels.items) |known| if (std.mem.eql(u8, known, pattern)) return;
        try self.channels.append(arena, try arena.dupe(u8, pattern));
    }

    /// `+command`, `+command|subcommand`, `+command|word`, `+@category`, or with `-`. A rule that
    /// makes no difference is not kept.
    fn setCommands(self: *Permissions, arena: Allocator, rule: []const u8) RuleError!void {
        const is_allowed = rule[0] == '+';
        const name = rule[1..];
        const commands_before = self.commands;
        const words_count_before = self.first_words.items.len;
        if (name.len > 0 and name[0] == '@') {
            if (!isCategory(name)) return error.UnknownCommand;
            for (command_table.all) |*command| {
                if (command.isIn(name)) self.setCommand(command, is_allowed);
                for (command.subcommands) |*subcommand| {
                    if (subcommand.isIn(name)) self.setCommand(subcommand, is_allowed);
                }
            }
        } else if (command_table.find(name)) |command| {
            self.setCommand(command, is_allowed);
        } else {
            if (!is_allowed) return error.UnknownCommand;
            return self.addFirstWord(arena, rule);
        }
        if (self.commands.eql(commands_before) and
            self.first_words.items.len == words_count_before) return;
        try self.noteRule(arena, rule[0], try std.ascii.allocLowerString(arena, name));
    }

    /// With its subcommands.
    fn setCommand(self: *Permissions, command: *const Command, is_allowed: bool) void {
        const number = command_table.numberOf(command);
        self.commands.setValue(number, is_allowed);
        for (command.subcommands) |*subcommand| self.setCommand(subcommand, is_allowed);
        var index = self.first_words.items.len;
        while (index > 0) {
            index -= 1;
            if (self.first_words.items[index].command != number) continue;
            _ = self.first_words.orderedRemove(index);
        }
    }

    /// `+command|word` allows a command only if this is its first word.
    fn addFirstWord(self: *Permissions, arena: Allocator, rule: []const u8) RuleError!void {
        const bar = std.mem.findScalarLast(u8, rule, '|') orelse return error.UnknownCommand;
        const command = command_table.find(rule[1..bar]) orelse return error.UnknownCommand;
        if (std.mem.findScalar(u8, command.name, '|') != null) return error.WordOfSubcommand;
        if (command.subcommands.len > 0) return error.UnknownCommand;
        const number = command_table.numberOf(command);
        if (self.commands.isSet(number)) return;
        const word = try arena.dupe(u8, rule[bar + 1 ..]);
        for (self.first_words.items) |known| {
            if (known.command == number and std.mem.eql(u8, known.word, word)) return;
        }
        try self.first_words.append(arena, .{ .command = number, .word = word });
        const name = try std.mem.concat(arena, u8, &.{ command.name, "|", word });
        try self.noteRule(arena, '+', name);
    }

    /// Keep a rule. Those before it about the same command, or a subcommand of it, count no more.
    fn noteRule(self: *Permissions, arena: Allocator, sign: u8, name: []const u8) !void {
        var index = self.rules.items.len;
        while (index > 0) {
            index -= 1;
            const rest = std.mem.cutPrefix(u8, self.rules.items[index][1..], name) orelse continue;
            if (rest.len == 0 or rest[0] == '|') _ = self.rules.orderedRemove(index);
        }
        try self.rules.append(arena, try std.mem.concat(arena, u8, &.{ &.{sign}, name }));
    }

    fn check(self: *const Permissions, called: *const Called) ?Denial {
        if (!self.allowsCommand(called)) return .command;
        if (!self.has_all_keys) for (called.keys) |key| {
            if (!self.allowsKey(called.words[key.index], key)) return .{ .key = key.index };
        };
        if (readsUnnamedKeys(called.command) and !self.readsAllKeys()) return .{ .key = 0 };
        if (self.has_all_channels) return null;
        const channels = channelsOf(called) orelse return null;
        for (called.words[channels.start..channels.end], channels.start..) |channel, index| {
            if (!self.allowsChannel(channel, channels.are_patterns)) {
                return .{ .channel = index };
            }
        }
        return null;
    }

    fn allowsCommand(self: *const Permissions, called: *const Called) bool {
        const command = called.command orelse return self.has_all;
        if (isFree(command)) return true;
        const number = command_table.numberOf(command);
        if (self.commands.isSet(number)) return true;
        if (called.words.len < 2) return false;
        for (self.first_words.items) |first| {
            if (first.command != number) continue;
            if (std.ascii.eqlIgnoreCase(first.word, called.words[1])) return true;
        }
        return false;
    }

    fn allowsKey(self: *const Permissions, name: []const u8, key: command_keys.Key) bool {
        for (self.keys.items) |known| {
            if (key.isRead() and !known.reads or key.isChanged() and !known.writes) continue;
            if (glob.matchGlob(known.pattern, name)) return true;
        }
        return false;
    }

    /// Whoever listens to a pattern needs just this pattern.
    pub fn allowsChannel(self: *const Permissions, channel: []const u8, is_pattern: bool) bool {
        if (self.has_all_channels) return true;
        for (self.channels.items) |known| {
            if (is_pattern and std.mem.eql(u8, known, channel)) return true;
            if (!is_pattern and glob.matchGlob(known, channel)) return true;
        }
        return false;
    }

    fn readsAllKeys(self: *const Permissions) bool {
        if (self.has_all_keys) return true;
        for (self.keys.items) |known| {
            if (known.reads and std.mem.eql(u8, known.pattern, "*")) return true;
        }
        return false;
    }

    /// `-@all +@read -get`
    pub fn writeCommands(self: *const Permissions, writer: *std.Io.Writer) !void {
        try writer.writeAll(if (self.has_all) "+@all" else "-@all");
        for (self.rules.items) |rule| try writer.print(" {s}", .{rule});
    }

    /// `~a* %R~b*`
    pub fn writeKeys(self: *const Permissions, writer: *std.Io.Writer) !void {
        if (self.has_all_keys) return writer.writeAll("~*");
        for (self.keys.items, 0..) |known, index| {
            if (index > 0) try writer.writeByte(' ');
            if (!known.writes) try writer.writeAll("%R");
            if (!known.reads) try writer.writeAll("%W");
            try writer.print("~{s}", .{known.pattern});
        }
    }

    pub fn writeChannels(self: *const Permissions, writer: *std.Io.Writer) !void {
        if (self.has_all_channels) return writer.writeAll("&*");
        for (self.channels.items, 0..) |known, index| {
            if (index > 0) try writer.writeByte(' ');
            try writer.print("&{s}", .{known});
        }
    }

    /// As rules that make the same permissions again.
    fn write(self: *const Permissions, writer: *std.Io.Writer) !void {
        try self.writeKeys(writer);
        if (self.has_all_keys or self.keys.items.len > 0) try writer.writeByte(' ');
        if (!self.has_all_channels) try writer.writeAll("resetchannels ");
        try self.writeChannels(writer);
        if (self.has_all_channels or self.channels.items.len > 0) try writer.writeByte(' ');
        try self.writeCommands(writer);
    }
};

/// Everybody may run these, also before logging in.
pub fn isFree(command: *const Command) bool {
    for ([_][]const u8{ "auth", "hello", "quit", "reset" }) |name| {
        if (std.mem.eql(u8, command.name, name)) return true;
    }
    return false;
}

pub fn isCategory(name: []const u8) bool {
    for (command_table.all) |*command| if (command.isIn(name)) return true;
    return false;
}

fn hasSpace(text: []const u8) bool {
    for (text) |byte| if (byte == 0 or std.ascii.isWhitespace(byte)) return true;
    return false;
}

/// A command that somebody wants to run.
pub const Called = struct {
    /// Null if it is one of a module.
    command: ?*const Command,
    words: []const []const u8,
    keys: []const command_keys.Key,
};

/// These answer with values of keys that the command does not name.
fn readsUnnamedKeys(command: ?*const Command) bool {
    const names = std.StaticStringMap(void).initComptime(.{
        .{"ft.aggregate"},  .{"ft.cursor"},  .{"ft.hybrid"}, .{"ft.profile"}, .{"ft.search"},
        .{"ft.spellcheck"}, .{"ft.tagvals"}, .{"ts.mget"},   .{"ts.mrange"},  .{"ts.mrevrange"},
    });
    return names.has((command orelse return false).name);
}

const Channels = struct { start: usize, end: usize, are_patterns: bool };

/// The channels that a command sends to or starts to listen to.
fn channelsOf(called: *const Called) ?Channels {
    const command = called.command orelse return null;
    const count = called.words.len;
    const is_listening = std.StaticStringMap(bool).initComptime(.{
        .{ "publish", false },   .{ "spublish", false },  .{ "subscribe", true },
        .{ "ssubscribe", true }, .{ "psubscribe", true },
    }).get(command.name) orelse return null;
    return .{
        .start = @min(1, count),
        .end = if (is_listening) count else @min(2, count),
        .are_patterns = std.mem.eql(u8, command.name, "psubscribe"),
    };
}

pub const User = struct {
    arena: ArenaAllocator,
    name: []const u8,
    is_enabled: bool = false,
    /// Any password is right.
    needs_no_password: bool = false,
    /// What was said about RESTORE. It checks every value here.
    sanitizing: enum { unsaid, skip, sanitize } = .unsaid,
    passwords: std.ArrayList(Password) = .empty,
    main: Permissions = .{},
    selectors: std.ArrayList(Permissions) = .empty,
    /// Whether everything is allowed, which is quick to see.
    is_free: bool = false,

    /// Takes over `arena`.
    fn init(arena: *ArenaAllocator, name: []const u8) !User {
        const kept_name = try arena.allocator().dupe(u8, name);
        return .{ .arena = arena.*, .name = kept_name };
    }

    pub fn deinit(self: *User) void {
        self.arena.deinit();
        self.* = undefined;
    }

    fn copy(self: *const User, gpa: Allocator) !User {
        var arena = ArenaAllocator.init(gpa);
        errdefer arena.deinit();
        const allocator = arena.allocator();
        var made = self.*;
        made.name = try allocator.dupe(u8, self.name);
        made.passwords = try self.passwords.clone(allocator);
        made.main = try self.main.copy(allocator);
        made.selectors = try .initCapacity(allocator, self.selectors.items.len + 1);
        for (self.selectors.items) |*selector| {
            made.selectors.appendAssumeCapacity(try selector.copy(allocator));
        }
        made.arena = arena;
        return made;
    }

    fn apply(self: *User, rule: []const u8, new_channels_are_all: bool) RuleError!void {
        if (rule.len == 0) return; // Redis takes it too
        const arena = self.arena.allocator();
        const is = std.ascii.eqlIgnoreCase;
        if (is(rule, "on")) {
            self.is_enabled = true;
        } else if (is(rule, "off")) {
            self.is_enabled = false;
        } else if (is(rule, "nopass")) {
            self.needs_no_password = true;
            self.passwords.clearRetainingCapacity();
        } else if (is(rule, "resetpass")) {
            self.needs_no_password = false;
            self.passwords.clearRetainingCapacity();
        } else if (is(rule, "skip-sanitize-payload")) {
            self.sanitizing = .skip;
        } else if (is(rule, "sanitize-payload")) {
            self.sanitizing = .sanitize;
        } else if (is(rule, "clearselectors")) {
            self.selectors.clearRetainingCapacity();
        } else if (is(rule, "reset")) {
            self.* = .{ .arena = self.arena, .name = self.name, .sanitizing = .sanitize };
            self.main.has_all_channels = new_channels_are_all;
        } else if (rule.len > 1 and rule[0] == '(' and rule[rule.len - 1] == ')') {
            var selector: Permissions = .{ .has_all_channels = new_channels_are_all };
            var parts = std.mem.tokenizeAny(u8, rule[1 .. rule.len - 1], " \t\r\n");
            while (parts.next()) |part| try selector.apply(arena, part);
            try self.selectors.append(arena, selector);
        } else switch (rule[0]) {
            '>' => try self.addPassword(passwordOf(rule[1..])),
            '#' => try self.addPassword(try readPassword(rule[1..])),
            '<' => try self.removePassword(passwordOf(rule[1..])),
            '!' => try self.removePassword(try readPassword(rule[1..])),
            else => try self.main.apply(arena, rule),
        }
    }

    /// These rules are known to be right.
    fn applyAll(self: *User, rules: []const []const u8) !void {
        for (rules) |rule| self.apply(rule, false) catch |err| {
            std.debug.assert(err == error.OutOfMemory);
            return error.OutOfMemory;
        };
        self.noteWhetherFree();
    }

    fn noteWhetherFree(self: *User) void {
        self.is_free = self.main.has_all_keys and self.main.has_all_channels and
            self.main.has_all and self.main.commands.eql(.full);
    }

    fn addPassword(self: *User, password: Password) RuleError!void {
        self.needs_no_password = false;
        if (self.findPassword(password) != null) return;
        try self.passwords.append(self.arena.allocator(), password);
    }

    fn removePassword(self: *User, password: Password) RuleError!void {
        const index = self.findPassword(password) orelse return error.NoSuchPassword;
        _ = self.passwords.orderedRemove(index);
    }

    fn findPassword(self: *const User, password: Password) ?usize {
        // Take the same time, however much of a digest is right
        var found: ?usize = null;
        for (self.passwords.items, 0..) |known, index| {
            if (std.crypto.timing_safe.eql(Password, known, password)) found = index;
        }
        return found;
    }

    /// Whether somebody with this password may be the user.
    pub fn takesPassword(self: *const User, text: []const u8) bool {
        if (!self.is_enabled) return false;
        return self.needs_no_password or self.findPassword(passwordOf(text)) != null;
    }

    /// Whether anybody is this user without a password.
    pub fn isOpen(self: *const User) bool {
        return self.is_enabled and self.needs_no_password;
    }

    /// Why the user may not run a command, or null if nothing is against it.
    pub fn check(self: *const User, called: *const Called) ?Denial {
        if (self.is_free) return null;
        var denial = self.main.check(called) orelse return null;
        for (self.selectors.items) |*selector| {
            const other = selector.check(called) orelse return null;
            if (denial.isBefore(other)) denial = other;
        }
        return denial;
    }

    /// Whether the user may run a command on whatever keys there are, as SORT BY needs it.
    pub fn mayReadAllKeys(self: *const User, called: *const Called) bool {
        if (self.is_free) return true;
        if (self.main.allowsCommand(called) and self.main.readsAllKeys()) return true;
        for (self.selectors.items) |*selector| {
            if (selector.allowsCommand(called) and selector.readsAllKeys()) return true;
        }
        return false;
    }

    /// Whether the user may still listen to a channel.
    pub fn mayListen(self: *const User, channel: []const u8, is_pattern: bool) bool {
        if (self.main.allowsChannel(channel, is_pattern)) return true;
        for (self.selectors.items) |*selector| {
            if (selector.allowsChannel(channel, is_pattern)) return true;
        }
        return false;
    }

    /// `user NAME on nopass ~* &* +@all`, which makes the same user again.
    pub fn write(self: *const User, writer: *std.Io.Writer) !void {
        try writer.print("user {s} {s} ", .{ self.name, if (self.is_enabled) "on" else "off" });
        if (self.needs_no_password) try writer.writeAll("nopass ");
        switch (self.sanitizing) {
            .unsaid => {},
            .skip => try writer.writeAll("skip-sanitize-payload "),
            .sanitize => try writer.writeAll("sanitize-payload "),
        }
        for (self.passwords.items) |*password| try writer.print("#{s} ", .{password});
        try self.main.write(writer);
        for (self.selectors.items) |*selector| {
            try writer.writeAll(" (");
            try selector.write(writer);
            try writer.writeByte(')');
        }
    }
};

fn readPassword(text: []const u8) RuleError!Password {
    if (text.len != @sizeOf(Password)) return error.BadHash;
    for (text) |byte| switch (byte) {
        '0'...'9', 'a'...'f' => {},
        else => return error.BadHash,
    };
    return text[0..@sizeOf(Password)].*;
}

/// The rule of several that is wrong, and why.
pub const Problem = struct { index: usize, reason: RuleError };

pub const Users = struct {
    gpa: Allocator,
    /// By their names, which belong to this map.
    users: std.StringHashMapUnmanaged(*User) = .empty,
    /// Who sends the commands of a connection that has not logged in. It is always there.
    default: *User,
    /// Whether new users and selectors start with all channels, as `acl-pubsub-default` says.
    new_channels_are_all: bool = false,

    pub fn init(gpa: Allocator) !Users {
        var self: Users = .{ .gpa = gpa, .default = undefined };
        errdefer self.deinit();
        self.default = try self.add(default_name);
        try self.default.applyAll(&default_rules);
        return self;
    }

    const default_rules = [_][]const u8{ "on", "nopass", "~*", "&*", "+@all" };

    pub fn deinit(self: *Users) void {
        var entries = self.users.iterator();
        while (entries.next()) |entry| self.free(entry.key_ptr.*, entry.value_ptr.*);
        self.users.deinit(self.gpa);
        self.* = undefined;
    }

    fn free(self: *Users, name: []const u8, user: *User) void {
        user.deinit();
        self.gpa.destroy(user);
        self.gpa.free(name);
    }

    pub fn get(self: *const Users, name: []const u8) ?*User {
        return self.users.get(name);
    }

    fn add(self: *Users, name: []const u8) !*User {
        const kept_name = try self.gpa.dupe(u8, name);
        errdefer self.gpa.free(kept_name);
        const user = try self.gpa.create(User);
        errdefer self.gpa.destroy(user);
        var arena = ArenaAllocator.init(self.gpa);
        errdefer arena.deinit();
        user.* = try .init(&arena, name);
        user.main.has_all_channels = self.new_channels_are_all;
        try self.users.putNoClobber(self.gpa, kept_name, user);
        return user;
    }

    /// Change a user by rules, one after the other. There may be none with that name yet. If one
    /// of the rules is wrong, nothing changes, and that is what comes back.
    pub fn change(self: *Users, name: []const u8, rules: []const []const u8) !?Problem {
        const known = self.get(name);
        var changed = if (known) |user| try user.copy(self.gpa) else fresh: {
            var arena = ArenaAllocator.init(self.gpa);
            errdefer arena.deinit();
            var user: User = try .init(&arena, name);
            user.main.has_all_channels = self.new_channels_are_all;
            break :fresh user;
        };
        errdefer changed.deinit();
        for (rules, 0..) |rule, index| {
            changed.apply(rule, self.new_channels_are_all) catch |err| {
                if (err == error.OutOfMemory) return error.OutOfMemory;
                changed.deinit();
                return .{ .index = index, .reason = err };
            };
        }
        changed.noteWhetherFree();
        const user = known orelse try self.add(name);
        user.deinit();
        user.* = changed;
        return null;
    }

    /// Nobody may have the user any more.
    pub fn remove(self: *Users, user: *User) void {
        std.debug.assert(user != self.default);
        const entry = self.users.fetchRemove(user.name).?;
        self.free(entry.key, entry.value);
    }

    /// `requirepass` is the only password of the default user. If it is empty, none is needed.
    pub fn setDefaultPassword(self: *Users, password: []const u8) !void {
        const rule = try std.mem.concat(self.gpa, u8, &.{ ">", password });
        defer self.gpa.free(rule);
        const problem = try self.change(default_name, &.{
            "resetpass", if (password.len == 0) "nopass" else rule,
        });
        std.debug.assert(problem == null);
    }

    /// All users in the order of their names.
    pub fn sorted(self: *const Users, arena: Allocator) ![]const *User {
        const list = try arena.alloc(*User, self.users.count());
        var users = self.users.valueIterator();
        for (list) |*user| user.* = users.next().?.*;
        std.mem.sort(*User, list, {}, isBefore);
        return list;
    }

    fn isBefore(_: void, a: *User, b: *User) bool {
        return std.mem.lessThan(u8, a.name, b.name);
    }

    /// Every user on a line, as ACL SAVE writes them and `parse` reads them.
    pub fn write(self: *const Users, arena: Allocator, writer: *std.Io.Writer) !void {
        for (try self.sorted(arena)) |user| {
            try user.write(writer);
            try writer.writeByte('\n');
        }
    }

    /// Read what `write` has written. Everything wrong in it goes to `problems`, and if that is
    /// anything, null comes back. `path` is for these messages.
    pub fn parse(
        self: *const Users,
        arena: Allocator,
        text: []const u8,
        path: []const u8,
        problems: *std.Io.Writer,
    ) !?Users {
        var users = try Users.init(self.gpa);
        errdefer users.deinit();
        users.new_channels_are_all = self.new_channels_are_all;
        var is_seen: std.StringHashMapUnmanaged(void) = .empty;
        var is_good = true;
        var lines = std.mem.splitScalar(u8, text, '\n');
        var number: usize = 0;
        while (lines.next()) |whole_line| {
            number += 1;
            const line = std.mem.trim(u8, whole_line, " \t\r");
            if (line.len == 0) continue;
            const line_is_good = try users.parseLine(arena, .{
                .path = path,
                .number = number,
                .text = line,
            }, &is_seen, problems);
            is_good = is_good and line_is_good;
        }
        if (is_good) return users;
        users.deinit();
        return null;
    }

    const Line = struct { path: []const u8, number: usize, text: []const u8 };

    fn parseLine(
        self: *Users,
        arena: Allocator,
        line: Line,
        is_seen: *std.StringHashMapUnmanaged(void),
        problems: *std.Io.Writer,
    ) !bool {
        var words: std.ArrayList([]const u8) = .empty;
        var parts = std.mem.splitScalar(u8, line.text, ' ');
        while (parts.next()) |part| try words.append(arena, part);
        if (!std.mem.eql(u8, words.items[0], "user") or words.items.len < 2) {
            try problems.print("{s}:{d} should start with user keyword followed by the " ++
                "username. ", .{ line.path, line.number });
            return false;
        }
        const name = words.items[1];
        if (hasSpace(name)) {
            try problems.print("'{s}:{d}: username '{s}' contains invalid characters. ", .{
                line.path, line.number, name,
            });
            return false;
        }
        if ((try is_seen.getOrPut(arena, name)).found_existing) {
            try problems.print("WARNING: Duplicate user '{s}' found on line {d}. ", .{
                name, line.number,
            });
            return false;
        }
        const rules = try mergeSelectors(arena, words.items[2..]);
        if (rules.unmatched != null) {
            try problems.print("{s}:{d}: Unmatched parentheses in selector definition. ", .{
                line.path, line.number,
            });
            return false;
        }
        const problem = try self.change(name, rules.words) orelse return true;
        try problems.print("{s}:{d}: Error in applying operation '{s}': {s}. ", .{
            line.path, line.number, rules.words[problem.index], describe(problem.reason),
        });
        return false;
    }

    /// Take over `others`, who may only be used through these now. The default user stays where it
    /// is, and nobody may have any other user any more.
    pub fn replace(self: *Users, others: *Users) void {
        std.mem.swap(User, self.default, others.default);
        const default_entry = self.users.getEntry(default_name).?;
        const other_entry = others.users.getEntry(default_name).?;
        std.mem.swap(*User, default_entry.value_ptr, other_entry.value_ptr);
        std.mem.swap(*User, &self.default, &others.default);
        std.mem.swap(Users, self, others);
        others.deinit();
    }
};

/// A selector may be spread over several words: `(+get`, `~a*)`. Put them together. `unmatched` is
/// the first word of one that does not end.
pub fn mergeSelectors(
    arena: Allocator,
    words: []const []const u8,
) !struct { words: []const []const u8, unmatched: ?usize } {
    var merged: std.ArrayList([]const u8) = .empty;
    var start: ?usize = null;
    for (words, 0..) |word, index| {
        const ends = word.len > 0 and word[word.len - 1] == ')';
        if (start) |first| {
            if (!ends) continue;
            try merged.append(arena, try std.mem.join(arena, " ", words[first .. index + 1]));
            start = null;
        } else if (word.len > 0 and word[0] == '(' and !ends) {
            start = index;
        } else try merged.append(arena, word);
    }
    return .{ .words = merged.items, .unmatched = start };
}

const testing = std.testing;

fn expectUser(rules: []const u8, expected: []const u8) !void {
    var arena_state = ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    var users: Users = try .init(testing.allocator);
    defer users.deinit();
    var words: std.ArrayList([]const u8) = .empty;
    var parts = std.mem.tokenizeScalar(u8, rules, ' ');
    while (parts.next()) |part| try words.append(arena_state.allocator(), part);
    const merged = try mergeSelectors(arena_state.allocator(), words.items);
    var written: std.Io.Writer.Allocating = .init(arena_state.allocator());
    if (try users.change("u", merged.words)) |problem| {
        try written.writer.print("{d} {t}", .{ problem.index, problem.reason });
        try testing.expectEqual(null, users.get("u"));
    } else try users.get("u").?.write(&written.writer);
    try testing.expectEqualStrings(expected, written.written());
}

test "the rules of a user" {
    try expectUser("", "user u off resetchannels -@all");
    try expectUser("on nopass ~* &* +@all", "user u on nopass ~* &* +@all");
    try expectUser("+get +set +get", "user u off resetchannels -@all +get +set");
    try expectUser("+@all +get -@read +get", "user u off resetchannels +@all -@read +get");
    try expectUser("+@read -get", "user u off resetchannels -@all +@read -get");
    try expectUser("+@all -config|get +config", "user u off resetchannels +@all +config");
    try expectUser("+SELECT|0 +get|x", "user u off resetchannels -@all +select|0 +get|x");
    try expectUser("+select|0 +select", "user u off resetchannels -@all +select");
    try expectUser("%R~a* %w~b %RW~c ~a*", "user u off ~a* %W~b ~c resetchannels -@all");
    try expectUser("&a &b* &a", "user u off resetchannels &a &b* -@all");
    try expectUser("( +get ~a ) (~b &*)", "user u off resetchannels -@all " ++
        "(~a resetchannels -@all +get) (~b &* -@all)");
    try expectUser("on ~a +get reset", "user u off sanitize-payload resetchannels -@all");
    const digest = "30c952fab122c3f9759f02a6d95c3758b246b4fee239957b2d4fee46e26170c4";
    try expectUser(">pw #" ++ digest, "user u off #" ++ digest ++ " resetchannels -@all");
    try expectUser(">pw !" ++ digest, "user u off resetchannels -@all");
    try expectUser(">pw nopass", "user u off nopass resetchannels -@all");
}

test "a wrong rule changes nothing" {
    try expectUser("+get +nope", "1 UnknownCommand");
    try expectUser("+@nope", "0 UnknownCommand");
    try expectUser("-select|0", "0 UnknownCommand");
    try expectUser("+config|get|x", "0 WordOfSubcommand");
    try expectUser("~* ~a", "1 KeyAfterAll");
    try expectUser("&* &a", "1 ChannelAfterAll");
    try expectUser("<pw", "0 NoSuchPassword");
    try expectUser("#abc", "0 BadHash");
    try expectUser("%X~a", "0 Syntax");
    try expectUser("(on)", "0 Syntax");
    try expectUser("nonsense", "0 Syntax");
}

/// Whether a user with these rules may run a command: `ok`, `command`, `key 1` or `channel 1`.
fn expectCheck(rules: []const []const u8, command: []const u8, expected: []const u8) !void {
    var arena_state = ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var users: Users = try .init(testing.allocator);
    defer users.deinit();
    try testing.expectEqual(null, try users.change("u", rules));
    var words: std.ArrayList([]const u8) = .empty;
    var parts = std.mem.splitScalar(u8, command, ' ');
    while (parts.next()) |part| try words.append(arena, part);
    const denial = users.get("u").?.check(&.{
        .command = command_table.findCalled(words.items),
        .words = words.items,
        .keys = try command_keys.find(arena, words.items),
    });
    const text = if (denial) |found| switch (found) {
        .command => "command",
        inline else => |index| try std.fmt.allocPrint(arena, "{t} {d}", .{ found, index }),
    } else "ok";
    try testing.expectEqualDeep(.{ command, expected }, .{ command, text });
}

test "a command needs its keys and channels too" {
    const some = &.{ "+@read", "+del", "+publish", "+psubscribe", "+set", "~a*", "&c*" };
    try expectCheck(some, "GET a1", "ok");
    try expectCheck(some, "GET b", "key 1");
    try expectCheck(some, "DEL a1 b", "key 2");
    try expectCheck(some, "INCR a1", "command");
    try expectCheck(some, "SUNION a1 a2 b", "key 3");
    try expectCheck(some, "PUBLISH c1 text", "ok");
    try expectCheck(some, "PUBLISH d text", "channel 1");
    try expectCheck(some, "PSUBSCRIBE c* c1*", "channel 2");
    try expectCheck(some, "AUTH x", "ok");
    try expectCheck(some, "module.command", "command");
    try expectCheck(&.{ "+@all", "~a" }, "module.command", "ok");

    const halves = &.{ "+@all", "%R~r", "%W~w", "~b" };
    try expectCheck(halves, "GET w", "key 1");
    try expectCheck(halves, "SET r 1", "key 1");
    try expectCheck(halves, "SET w 1", "ok");
    try expectCheck(halves, "SET w 1 GET", "key 1");
    try expectCheck(halves, "COPY r w", "ok");
    try expectCheck(halves, "COPY w r", "key 1");
    try expectCheck(halves, "INCR b", "ok");
    try expectCheck(halves, "STRLEN w", "ok");
}

test "one of several permissions has to allow all of a command" {
    const rules = &.{ "+get", "~a", "(+set ~b)", "(+get ~c)", "+select|0", "+config|get" };
    try expectCheck(rules, "GET a", "ok");
    try expectCheck(rules, "GET c", "ok");
    try expectCheck(rules, "SET b 1", "ok");
    try expectCheck(rules, "SET a 1", "key 1");
    try expectCheck(rules, "GET b", "key 1");
    try expectCheck(rules, "INCR a", "command");
    try expectCheck(rules, "SELECT 0", "ok");
    try expectCheck(rules, "SELECT 1", "command");
    try expectCheck(rules, "CONFIG GET x", "ok");
    try expectCheck(rules, "CONFIG SET x 1", "command");
}

test "users are written and read again" {
    var arena_state = ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var users: Users = try .init(testing.allocator);
    defer users.deinit();
    const place = users.default;
    try testing.expectEqual(null, try users.change("b", &.{ "on", ">x", "+@read", "-get", "~a" }));
    try testing.expectEqual(null, try users.change("a", &.{ "(+set ~b)", "&c" }));
    try users.setDefaultPassword("secret");
    var written: std.Io.Writer.Allocating = .init(arena);
    try users.write(arena, &written.writer);

    var problems: std.Io.Writer.Allocating = .init(arena);
    var others = (try users.parse(arena, written.written(), "f", &problems.writer)).?;
    _ = try users.change("gone", &.{"on"});
    users.replace(&others);
    try testing.expectEqual(place, users.default);
    try testing.expectEqual(place, users.get(default_name).?);
    try testing.expect(!users.default.isOpen());
    var again: std.Io.Writer.Allocating = .init(arena);
    try users.write(arena, &again.writer);
    try testing.expectEqualStrings(written.written(), again.written());

    const wrong = "user a on\nusr b\nuser c +nope\nuser a off\nuser d (+get\n";
    try testing.expectEqual(null, try users.parse(arena, wrong, "f", &problems.writer));
    try testing.expectEqualStrings("f:2 should start with user keyword followed by the " ++
        "username. f:3: Error in applying operation '+nope': Unknown command or category name " ++
        "in ACL. WARNING: Duplicate user 'a' found on line 4. " ++
        "f:5: Unmatched parentheses in selector definition. ", problems.written());
}
