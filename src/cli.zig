//! zoltraak-cli: sends commands to a server, and shows what it replies.
//!
//! What stands behind the options is a command. Without one it reads commands, one in each line.
//!
//! Allocation: an arena for each command and its reply.

const std = @import("std");
const sailor = @import("sailor");
const browser = @import("client/browser.zig");
const Connection = @import("client/connection.zig").Connection;
const plain_words = @import("network/plain_words.zig");
const Reply = @import("client/reply.zig").Reply;
const Format = @import("client/reply.zig").Format;
const Target = @import("client/connection.zig").Target;
const typing = @import("client/typing.zig");

const Allocator = std.mem.Allocator;
const Io = std.Io;
const Text = []const u8;

const flags = [_]sailor.arg.FlagDef{
    .{ .name = "host", .short = 'h', .type = .string, .help = "The server (127.0.0.1)" },
    .{ .name = "port", .short = 'p', .type = .int, .help = "Its port (6379)" },
    .{ .name = "user", .type = .string, .help = "Log in as this user" },
    .{ .name = "pass", .short = 'a', .type = .string, .help = "With this password" },
    .{ .name = "db", .short = 'n', .type = .int, .help = "Use this database (0)" },
    .{ .name = "raw", .type = .bool, .help = "Only what the server says" },
    .{ .name = "no-raw", .type = .bool, .help = "Say what everything is, also to a pipe" },
    .{ .name = "csv", .type = .bool, .help = "Replies as lines of CSV" },
    .{ .name = "json", .type = .bool, .help = "Replies as lines of JSON" },
    .{ .name = "tui", .short = 't', .type = .bool, .help = "Look through the keys" },
    .{ .name = "help", .type = .bool, .help = "Show this" },
    .{ .name = "version", .short = 'v', .type = .bool, .help = "Show the version" },
};
const Parser = sailor.arg.Parser(&flags);

const usage =
    \\zoltraak-cli [OPTIONS] [COMMAND [ARGUMENTS]]
    \\
    \\Without a command it reads them, one in each line. REDISCLI_AUTH can hold the password, which
    \\others on this machine can see in an option.
    \\
    \\
;

const Options = struct {
    target: Target = .{},
    /// Null if it depends on whether somebody looks.
    format: ?Format = null,
    is_browser: bool = false,
    /// What to show in place of a connection.
    shows: enum { nothing, help, version } = .nothing,
    command: []const Text = &.{},

    /// Says what is wrong, and returns null, if anything is.
    fn read(gpa: Allocator, words: []const Text) !?Options {
        const command_start = commandStart(words);
        var parser: Parser = .init(gpa);
        defer parser.deinit();
        parser.parse(words[0..command_start]) catch |err| {
            const what = switch (err) {
                error.UnknownFlag => "there is no such option",
                error.MissingValue => "the last option needs a value",
                error.InvalidValue => "an option has a value of another kind",
                else => return err,
            };
            if (parser.suggestion) |name| {
                std.log.err("{s}. Did you mean --{s}?", .{ what, name });
            } else {
                std.log.err("{s}. --help shows them all", .{what});
            }
            return null;
        };
        const rest = words[command_start..];
        const has_dashes = rest.len > 0 and std.mem.eql(u8, rest[0], "--");
        var options: Options = .{ .command = rest[@intFromBool(has_dashes)..] };
        options.target.host = parser.getString("host", options.target.host);
        const port = parser.getInt("port", options.target.port);
        options.target.port = std.math.cast(u16, port) orelse {
            std.log.err("{d} is no port", .{port});
            return null;
        };
        const database = parser.getInt("db", 0);
        options.target.database = std.math.cast(u32, database) orelse {
            std.log.err("{d} is no database", .{database});
            return null;
        };
        const user = parser.getString("user", "");
        if (user.len > 0) options.target.user = user;
        const password = parser.getString("pass", "");
        if (password.len > 0) options.target.password = password;
        inline for (.{ "raw", "csv", "json" }) |name| {
            if (parser.getBool(name, false)) options.format = @field(Format, name);
        }
        if (parser.getBool("no-raw", false)) options.format = .terminal;
        options.is_browser = parser.getBool("tui", false);
        options.target.is_resp3 = options.format == .json and !options.is_browser;
        if (parser.getBool("version", false)) options.shows = .version;
        if (parser.getBool("help", false)) options.shows = .help;
        return options;
    }

    /// The first word that is no option, and no value of one. Behind it, `-1` is a number.
    fn commandStart(words: []const Text) usize {
        var index: usize = 0;
        while (index < words.len) : (index += 1) {
            const word = words[index];
            const is_option = word.len > 1 and word[0] == '-';
            if (!is_option or std.mem.eql(u8, word, "--")) break;
            const has_value = for (flags) |flag| {
                const is_it = if (word[1] == '-')
                    std.mem.eql(u8, word[2..], flag.name)
                else
                    word[word.len - 1] == flag.short;
                if (is_it) break flag.type != .bool;
            } else false;
            if (has_value) index += 1;
        }
        return @min(index, words.len);
    }
};

/// What became of a command.
const Outcome = enum { done, refused, no_connection };

const Session = struct {
    gpa: Allocator,
    io: Io,
    out: *Io.Writer,
    target: Target,
    format: Format,
    connection: ?Connection = null,
    /// Between MULTI and EXEC. What stands there must not run without the rest.
    transaction: ?Transaction = null,

    const Transaction = struct {
        /// The one that a SELECT in it names.
        database: ?u32 = null,
    };

    fn deinit(self: *Session) void {
        if (self.connection) |*connection| connection.close();
    }

    /// Connects if there is no connection. Says why if that fails, and returns false.
    fn connect(self: *Session, arena: Allocator) !bool {
        if (self.connection) |*connection| {
            if (!connection.hasEnded()) return true;
            const is_part = self.transaction != null;
            self.drop();
            if (is_part) {
                std.log.err("the connection has ended, and its transaction has not run", .{});
                return false;
            }
        }
        self.connection = @as(Connection, undefined);
        errdefer self.connection = null;
        const target = self.target;
        const host = target.host;
        const port = target.port;
        const opened = self.connection.?.open(arena, self.io, target) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => {
                std.log.err("no connection to {s}:{d}: {t}", .{ host, port, err });
                self.connection = null;
                return false;
            },
        };
        const problem = opened orelse return true;
        std.log.err("{s}:{d} says: {s}", .{ host, port, problem });
        self.connection = null;
        return false;
    }

    fn drop(self: *Session) void {
        self.connection.?.close();
        self.connection = null;
        self.transaction = null;
    }

    /// Sends a command, and shows the reply.
    fn run(self: *Session, words: []const Text) !Outcome {
        var arena_state: std.heap.ArenaAllocator = .init(self.gpa);
        defer arena_state.deinit();
        const arena = arena_state.allocator();
        if (!try self.connect(arena)) return .no_connection;
        return self.exchange(&arena_state, words) catch |err| switch (err) {
            error.OutOfMemory, error.WriteFailed => |other| return other,
            else => {
                self.drop();
                // There is no other sign that this has worked
                if (isOneOf(words[0], &.{"SHUTDOWN"})) return .done;
                const what = switch (err) {
                    error.EndOfStream => "the server has closed it",
                    else => @errorName(err),
                };
                std.log.err("the connection has ended: {s}. What was sent may have run", .{what});
                return .no_connection;
            },
        };
    }

    fn exchange(
        self: *Session,
        arena_state: *std.heap.ArenaAllocator,
        words: []const Text,
    ) !Outcome {
        const arena = arena_state.allocator();
        const connection = &self.connection.?;
        try connection.send(arena, words);
        const listening = [_]Text{ "MONITOR", "SUBSCRIBE", "PSUBSCRIBE", "SSUBSCRIBE" };
        const is_listening = isOneOf(words[0], &listening);
        while (true) {
            const received = try connection.receive(arena);
            const reply: Reply = if (received == .text and isForPeople(words))
                .{ .verbatim = received.text }
            else
                received;
            try reply.write(self.out, self.format);
            try self.out.flush();
            if (isOneOf(words[0], &.{ "EXEC", "DISCARD", "RESET" })) self.endTransaction(reply);
            if (reply == .failure) return .refused;
            if (is_listening) {
                _ = arena_state.reset(.retain_capacity);
                continue;
            }
            // Those that nobody asked for come between the others.
            if (reply == .push) continue;
            self.follow(words);
            return .done;
        }
    }

    /// Whether the reply is a text with lines of its own.
    fn isForPeople(words: []const Text) bool {
        if (isOneOf(words[0], &.{ "INFO", "LOLWUT" })) return true;
        if (words.len < 2) return false;
        const cases = [_]struct { Text, []const Text }{
            .{ "CLIENT", &.{ "INFO", "LIST" } },
            .{ "CLUSTER", &.{ "INFO", "NODES" } },
            .{ "LATENCY", &.{ "DOCTOR", "GRAPH" } },
            .{ "MEMORY", &.{ "DOCTOR", "MALLOC-STATS" } },
        };
        return for (cases) |case| {
            if (isOneOf(words[0], &.{case[0]})) break isOneOf(words[1], case[1]);
        } else false;
    }

    /// Remembers what a new connection has to be told too.
    fn follow(self: *Session, words: []const Text) void {
        if (isOneOf(words[0], &.{"RESET"})) self.target.database = 0;
        if (isOneOf(words[0], &.{"MULTI"})) self.transaction = .{};
        if (words.len == 2 and isOneOf(words[0], &.{"SELECT"})) {
            const database = std.fmt.parseInt(u32, words[1], 10) catch return;
            if (self.transaction) |*transaction| {
                transaction.database = database;
            } else {
                self.target.database = database;
            }
        }
    }

    fn endTransaction(self: *Session, reply: Reply) void {
        const transaction = self.transaction orelse return;
        self.transaction = null;
        if (reply == .array) self.target.database = transaction.database orelse return;
    }

    /// Runs what somebody types, until that is enough.
    fn runTyped(self: *Session, environ_map: *const std.process.Environ.Map) !void {
        var arena_state: std.heap.ArenaAllocator = .init(self.gpa);
        defer arena_state.deinit();
        const history = if (environ_map.get("HOME")) |home|
            try std.fmt.allocPrint(arena_state.allocator(), "{s}/.zoltraak_history", .{home})
        else
            null;
        var repl: sailor.repl.Repl = try .init(self.gpa, environ_map, self.io, .{
            .history_file = history,
            .is_secret = typing.hasPassword,
            .completer = typing.complete,
        });
        defer repl.deinit();
        var prompt: Io.Writer.Allocating = .init(self.gpa);
        defer prompt.deinit();
        while (true) {
            prompt.clearRetainingCapacity();
            try self.writePrompt(&prompt.writer);
            repl.config.prompt = prompt.written();
            const typed = try repl.readLine(self.out) orelse {
                try self.out.writeByte('\n');
                break;
            };
            defer self.gpa.free(typed);
            try self.out.flush();
            const line = try self.gpa.dupe(u8, typed);
            defer self.gpa.free(line);
            _ = try self.runLine(line) orelse break;
        }
        try self.out.flush();
    }

    /// Runs the lines of stdin. Returns whether all of them have been, without an error.
    fn runLines(self: *Session) !bool {
        var buffer: [4096]u8 = undefined;
        var stdin = Io.File.stdin().readerStreaming(self.io, &buffer);
        const reader = &stdin.interface;
        var line: Io.Writer.Allocating = .init(self.gpa);
        defer line.deinit();
        var is_good = true;
        while (true) {
            line.clearRetainingCapacity();
            _ = try reader.streamDelimiterEnding(&line.writer, '\n');
            const outcome = try self.runLine(line.written()) orelse break;
            if (outcome != .done) is_good = false;
            if (outcome == .no_connection) break;
            // Behind the last line there is no end of a line.
            if (reader.bufferedLen() == 0) break;
            reader.toss(1);
        }
        return is_good;
    }

    /// Null if it says that this is the end.
    fn runLine(self: *Session, line: []u8) !?Outcome {
        const words = plain_words.split(self.gpa, line) catch |err| switch (err) {
            error.OutOfMemory => return err,
            error.UnbalancedQuotes => {
                std.log.err("a quote has no end, or no space behind it", .{});
                return .refused;
            },
        };
        defer self.gpa.free(words);
        if (words.len == 0) return .done;
        return if (isOneOf(words[0], &.{ "quit", "exit" })) null else try self.run(words);
    }

    fn writePrompt(self: *const Session, writer: *Io.Writer) !void {
        if (self.connection == null) return writer.writeAll("not connected> ");
        try writer.print("{s}:{d}", .{ self.target.host, self.target.port });
        if (self.target.database > 0) try writer.print("[{d}]", .{self.target.database});
        if (self.transaction != null) try writer.writeAll("(TX)");
        try writer.writeAll("> ");
    }
};

fn isOneOf(word: Text, names: []const Text) bool {
    for (names) |name| if (std.ascii.eqlIgnoreCase(word, name)) return true;
    return false;
}

pub fn main(init: std.process.Init) !u8 {
    const io = init.io;
    const args = try init.minimal.args.toSlice(init.arena.allocator());
    var options = try Options.read(init.gpa, args[@min(1, args.len)..]) orelse return 1;
    if (options.target.password == null) {
        options.target.password = init.environ_map.get("REDISCLI_AUTH");
    }

    var buffer: [4096]u8 = undefined;
    var stdout = Io.File.stdout().writerStreaming(io, &buffer);
    const out = &stdout.interface;
    switch (options.shows) {
        .nothing => {},
        .help => {
            try out.writeAll(usage);
            try Parser.writeHelp(out);
            try out.flush();
            return 0;
        },
        .version => {
            try out.print("zoltraak-cli {s}\n", .{@import("build_options").version});
            try out.flush();
            return 0;
        },
    }

    const is_shown = try Io.File.stdout().isTty(io);
    const default: Format = if (is_shown) .terminal else .raw;
    var session: Session = .{
        .gpa = init.gpa,
        .io = io,
        .out = out,
        .target = options.target,
        .format = options.format orelse default,
    };
    defer session.deinit();
    if (options.command.len > 0) {
        return @intFromBool(try session.run(options.command) != .done);
    }
    const is_typed = is_shown and try Io.File.stdin().isTty(io);
    if (options.is_browser and !is_typed) {
        std.log.err("--tui needs a terminal", .{});
        return 1;
    }
    const is_connected = try session.connect(init.arena.allocator());
    if (!is_connected and (options.is_browser or !is_typed)) return 1;
    if (options.is_browser) {
        browser.run(init.gpa, io, &session.connection.?) catch |err| {
            std.log.err("the connection has ended: {t}", .{err});
            return 1;
        };
        return 0;
    }
    if (!is_typed) return @intFromBool(!try session.runLines());
    try session.runTyped(init.environ_map);
    return 0;
}

test {
    _ = plain_words;
    _ = Reply;
    _ = typing;
}

test "options end where the command begins" {
    const cases = [_]struct { usize, []const Text }{
        .{ 0, &.{} },
        .{ 0, &.{ "LRANGE", "l", "0", "-1" } },
        .{ 4, &.{ "-h", "server", "--port", "1", "GET", "--raw" } },
        .{ 2, &.{ "--port=1", "--raw", "GET" } },
        .{ 1, &.{ "--csv", "--", "-odd" } },
        .{ 2, &.{ "-vn", "2", "GET" } },
        .{ 1, &.{"-h"} },
    };
    for (cases) |case| try std.testing.expectEqual(case[0], Options.commandStart(case[1]));
}
