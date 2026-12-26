//! Sends the same random commands to redis-server and to zoltraak, and tells where a reply or what
//! is stored afterwards differs. Finds commands that end zoltraak as well.
//!
//! `zig build compare -- [--commands COUNT] [--seed SEED]` needs `redis-server` 7.0 in the path.
//! The same seed makes the same commands, so that a run on another machine finds the same.

const std = @import("std");
const commands = @import("compare/commands.zig");
const plain_text = @import("compare/plain_text.zig");
const Command = commands.Command;
const Connection = @import("compare/connection.zig").Connection;
const Generator = commands.Generator;
const Reply = @import("compare/connection.zig").Reply;
const Round = commands.Round;

const assert = std.debug.assert;
const Allocator = std.mem.Allocator;
const Io = std.Io;

/// Where zoltraak is meant to differ. `forms.txt` leaves out the commands of two types whose values
/// Redis stores with other numbers, GEO and HyperLogLog, until it is decided to follow it.
const Known = struct {
    command: []const u8,
    /// One of its words.
    word: ?[]const u8 = null,
    what: Difference.What = .reply,
    /// What is in the text of Redis, and in that of zoltraak.
    redis: []const u8 = "",
    zoltraak: []const u8 = "",
    why: []const u8,
};

const least_integer = "-9223372036854775808";

const known_differences = [_]Known{
    .{ .command = "BITFIELD", .word = least_integer, .why = "Redis takes the wrong end of SAT" },
    .{
        .command = "BITFIELD",
        .word = least_integer,
        .what = .data,
        .why = "Redis takes the wrong end of SAT",
    },
    .{ .command = "ZRANK", .redis = "-ERR wrong number", .why = "Redis 7.2 has WITHSCORE" },
    .{ .command = "ZREVRANK", .redis = "-ERR wrong number", .why = "Redis 7.2 has WITHSCORE" },
    .{ .command = "XREADGROUP", .redis = "-ERR Unbalanced XREAD", .why = "It says XREADGROUP" },
    .{ .command = "LPOS", .word = least_integer, .why = "Redis 7.2 refuses it" },
    .{ .command = "XPENDING", .zoltraak = "-ERR syntax", .why = "Redis skips a word too many" },
    .{
        .command = "XREADGROUP",
        .what = .data,
        .zoltraak = "\"pel-count\" (0) \"pending\" []",
        .why = "Redis 7.2 keeps a consumer that has got nothing yet",
    },
};

const Options = struct {
    commands_count: u64 = 20_000,
    seed: u64 = 1,
    zoltraak_path: []const u8,

    fn parse(args: []const [:0]const u8) !Options {
        if (args.len < 2) return error.NoServer;
        var options: Options = .{ .zoltraak_path = args[1] };
        var index: usize = 2;
        while (index + 1 < args.len) : (index += 2) {
            const number = try std.fmt.parseInt(u64, args[index + 1], 10);
            if (std.mem.eql(u8, args[index], "--commands")) {
                options.commands_count = number;
            } else if (std.mem.eql(u8, args[index], "--seed")) {
                options.seed = number;
            } else return error.UnknownOption;
        }
        return if (index == args.len) options else error.OptionWithoutNumber;
    }
};

const Server = struct {
    child: std.process.Child,
    dir_path: []const u8,
    connection: Connection,

    /// `self` must stay where it is.
    fn start(self: *Server, io: Io, arena: Allocator, argv: []const []const u8) !void {
        const port = try freePort(io);
        const cwd = Io.Dir.cwd();
        self.dir_path = try std.fmt.allocPrint(arena, ".zig-cache/tmp/compare-{d}", .{port});
        try cwd.createDirPath(io, self.dir_path);
        var dir = try cwd.openDir(io, self.dir_path, .{});
        defer dir.close(io);
        const log = try dir.createFile(io, "log", .{});
        defer log.close(io);
        const port_text = try std.fmt.allocPrint(arena, "{d}", .{port});
        self.child = try std.process.spawn(io, .{
            .argv = try std.mem.concat(arena, []const u8, &.{ argv, &.{ "--port", port_text } }),
            .cwd = .{ .dir = dir },
            .stdin = .ignore,
            .stdout = .{ .file = log },
            .stderr = .{ .file = log },
        });
        errdefer self.child.kill(io);
        for (0..1000) |_| {
            if (self.connection.open(io, port)) |_| return else |_| {}
            try io.sleep(.fromMilliseconds(10), .awake);
        }
        return error.ServerNotListening;
    }

    fn writeLog(self: *Server, io: Io, arena: Allocator, writer: *Io.Writer) !void {
        const path = try std.fs.path.join(arena, &.{ self.dir_path, "log" });
        const log = try Io.Dir.cwd().readFileAlloc(io, path, arena, .limited(1 << 24));
        try writer.print("Its log ends so:\n{s}\n", .{log[log.len -| 4096..]});
    }

    fn stop(self: *Server, io: Io) void {
        self.connection.close();
        self.child.kill(io);
        Io.Dir.cwd().deleteTree(io, self.dir_path) catch {};
    }
};

fn freePort(io: Io) !u16 {
    const address: Io.net.IpAddress = .{ .ip4 = .loopback(0) };
    var listener = try address.listen(io, .{});
    defer listener.deinit(io);
    return listener.socket.address.getPort();
}

/// The reply to a command, or one of those that EXEC brings.
const Answer = struct { command: Command, text: []const u8 };

const Difference = struct {
    /// The number of the command in its round after which it shows.
    index: usize,
    /// The command that differs, which EXEC may have run.
    command: Command,
    what: What,
    /// Of redis-server, then of zoltraak.
    texts: [2][]const u8,

    const What = enum { reply, data };

    /// `round` are the commands up to the one after which it shows.
    fn isKnown(self: *const Difference, round: []const Command) bool {
        for (known_differences) |known| {
            if (known.what != self.what) continue;
            if (std.mem.find(u8, self.texts[0], known.redis) == null) continue;
            if (std.mem.find(u8, self.texts[1], known.zoltraak) == null) continue;
            // EXEC stores what the commands before it say
            const commands_possible = if (self.what == .data) round else &.{self.command};
            for (commands_possible) |command| {
                if (!std.ascii.eqlIgnoreCase(known.command, command[0])) continue;
                const word = known.word orelse return true;
                for (command) |other| if (std.mem.eql(u8, word, other)) return true;
            }
        }
        return false;
    }
};

const Comparison = struct {
    io: Io,
    servers: [2]Server,
    /// What has been told already, so that each kind is told once.
    told: std.StringHashMapUnmanaged(void) = .empty,
    unknown_count: u32 = 0,
    /// Keeps `told`.
    arena: Allocator,

    /// Send the commands to both. Returns the first difference.
    fn play(self: *Comparison, arena: Allocator, round: Round, is_slow: bool) !?Difference {
        for (&self.servers) |*server| {
            for ([_]Command{ &.{"RESET"}, &.{"FLUSHALL"} }) |words| {
                _ = try server.connection.ask(arena, words);
            }
            const is_resp3 = round.protocol == 3;
            if (is_resp3) _ = try server.connection.ask(arena, &.{ "HELLO", "3" });
        }
        var is_in_transaction = false;
        for (round.commands, 0..) |words, index| {
            for (&self.servers) |*server| {
                try server.connection.send(words);
                try server.connection.flush();
            }
            const before = round.commands[0..index];
            const redis = try read(arena, &self.servers[0].connection, before, words);
            const zoltraak = try read(arena, &self.servers[1].connection, before, words);
            const is_same_kind = redis.len == zoltraak.len;
            for (redis, 0..) |answer, place| {
                const text = if (is_same_kind) zoltraak[place].text else "something else";
                if (std.mem.eql(u8, answer.text, text)) continue;
                return .{
                    .index = index,
                    .command = answer.command,
                    .what = .reply,
                    .texts = .{ answer.text, text },
                };
            }
            // What expires soon has done so then on both sides
            if (is_slow) try self.io.sleep(.fromMilliseconds(120), .awake);
            is_in_transaction = std.mem.eql(u8, words[0], "MULTI") or
                is_in_transaction and !isEnd(words);
            if (is_in_transaction) continue;
            const redis_lines = try dataLines(arena, &self.servers[0].connection);
            const zoltraak_lines = try dataLines(arena, &self.servers[1].connection);
            for (0..@max(redis_lines.len, zoltraak_lines.len)) |line| {
                const texts = .{ lineAt(redis_lines, line), lineAt(zoltraak_lines, line) };
                if (std.mem.eql(u8, texts[0], texts[1])) continue;
                return .{ .index = index, .command = words, .what = .data, .texts = texts };
            }
        }
        return null;
    }

    fn lineAt(lines: []const []const u8, index: usize) []const u8 {
        return if (index < lines.len) lines[index] else "nothing";
    }

    /// Tell about a difference that is there each time, unless one of its kind has been told.
    fn check(
        self: *Comparison,
        round_arena: Allocator,
        writer: *Io.Writer,
        round: Round,
    ) !void {
        if (try self.play(round_arena, round, false) == null) return;
        const difference = try self.play(round_arena, round, true) orelse return;
        const told = round.commands[0 .. difference.index + 1];
        if (difference.isKnown(told)) return;
        const command = difference.command;
        const redis_text, const zoltraak_text = difference.texts;
        const kind = try std.fmt.allocPrint(self.arena, "{s} {t} {s}", .{
            command[0],
            difference.what,
            if (difference.what == .reply) redis_text[0..@min(24, redis_text.len)] else "",
        });
        const entry = try self.told.getOrPut(self.arena, kind);
        if (entry.found_existing) return;
        self.unknown_count += 1;
        try writer.print("\nThe {t} differs after the last of these:\n", .{difference.what});
        try writeCommands(writer, round, told);
        try writer.print("  redis:    {s}\n  zoltraak: {s}\n", .{ redis_text, zoltraak_text });
        try writer.flush();
    }
};

fn writeCommands(writer: *Io.Writer, round: Round, told: []const Command) !void {
    if (round.protocol == 3) try writer.writeAll("    HELLO 3\n");
    for (told) |words| {
        try writer.writeAll("   ");
        for (words) |word| try writer.print(" {f}", .{Quoted{ .word = word }});
        try writer.writeByte('\n');
    }
}

fn isEnd(words: Command) bool {
    return std.mem.eql(u8, words[0], "EXEC") or std.mem.eql(u8, words[0], "DISCARD");
}

/// Read the reply to the command `words`. The answers of EXEC are those to the commands since
/// MULTI, which come before it: it brings some only if all of them were taken.
fn read(
    arena: Allocator,
    connection: *Connection,
    before: []const Command,
    words: Command,
) ![]const Answer {
    const reply = try connection.read(arena);
    const is_exec = std.mem.eql(u8, words[0], "EXEC") and reply == .array;
    const replies = if (is_exec) reply.array else &.{reply};
    const answered = if (is_exec) before[before.len - replies.len ..] else &.{words};
    const answers = try arena.alloc(Answer, replies.len);
    for (answers, answered, replies) |*answer, command, element| {
        var text: Io.Writer.Allocating = .init(arena);
        try plain_text.write(arena, &text.writer, command, element);
        answer.* = .{ .command = command, .text = text.written() };
    }
    return answers;
}

/// All that is stored, one line for each key.
fn dataLines(arena: Allocator, connection: *Connection) ![]const []const u8 {
    const listing = try connection.ask(arena, &.{ "KEYS", "*" });
    const keys = try arena.alloc([]const u8, listing.array.len);
    for (keys, listing.array) |*key, reply| key.* = reply.text;
    std.mem.sort([]const u8, keys, {}, plain_text.lessThan);
    for (keys) |key| try connection.send(&.{ "TYPE", key });
    try connection.flush();
    const types = try arena.alloc([]const u8, keys.len);
    for (types) |*name| name.* = (try connection.read(arena)).status;

    var questions: std.ArrayList(Command) = .empty;
    for (keys, types) |key, name| {
        try questions.append(arena, try arena.dupe([]const u8, &.{ "PTTL", key }));
        const words: []const []const u8 = if (std.mem.eql(u8, name, "string"))
            &.{ "GET", key }
        else if (std.mem.eql(u8, name, "list"))
            &.{ "LRANGE", key, "0", "-1" }
        else if (std.mem.eql(u8, name, "set"))
            &.{ "SMEMBERS", key }
        else if (std.mem.eql(u8, name, "zset"))
            &.{ "ZRANGE", key, "0", "-1", "WITHSCORES" }
        else if (std.mem.eql(u8, name, "hash"))
            &.{ "HGETALL", key }
        else if (std.mem.eql(u8, name, "stream"))
            &.{ "XINFO", "STREAM", key, "FULL" }
        else
            &.{ "TYPE", key };
        try questions.append(arena, try arena.dupe([]const u8, words));
    }
    for (questions.items) |words| try connection.send(words);
    try connection.flush();
    const lines = try arena.alloc([]const u8, keys.len);
    for (keys, types, lines, 0..) |key, name, *line, index| {
        var text: Io.Writer.Allocating = .init(arena);
        try text.writer.print("{f} {s}, expires ", .{ Quoted{ .word = key }, name });
        for (questions.items[2 * index ..][0..2]) |words| {
            try plain_text.write(arena, &text.writer, words, try connection.read(arena));
            try text.writer.writeByte(' ');
        }
        line.* = text.written();
    }
    return lines;
}

/// A word as somebody would type it for redis-cli.
const Quoted = struct {
    word: []const u8,

    pub fn format(self: Quoted, writer: *Io.Writer) !void {
        for (self.word) |byte| {
            if (!std.ascii.isPrint(byte) or byte == ' ' or byte == '"') break;
        } else if (self.word.len > 0) return writer.writeAll(self.word);
        try writer.print("\"{f}\"", .{std.zig.fmtString(self.word)});
    }
};

pub fn main(init: std.process.Init) !void {
    const io = init.io;
    const arena = init.arena.allocator();
    const options = try Options.parse(try init.minimal.args.toSlice(arena));
    var out_buffer: [4096]u8 = undefined;
    var out = Io.File.stdout().writer(io, &out_buffer);
    const writer = &out.interface;

    const unknown_count = try compare(io, init.gpa, arena, &options, writer);
    if (unknown_count > 0) std.process.exit(1);
}

/// Returns how many differences there are that nobody knows of.
fn compare(
    io: Io,
    gpa: Allocator,
    arena: Allocator,
    options: *const Options,
    writer: *Io.Writer,
) !u32 {
    var self: Comparison = .{ .io = io, .servers = undefined, .arena = arena };
    try self.servers[0].start(io, arena, &.{ "redis-server", "--save", "" });
    defer self.servers[0].stop(io);
    const path = try Io.Dir.cwd().realPathFileAlloc(io, options.zoltraak_path, arena);
    try self.servers[1].start(io, arena, &.{path});
    defer self.servers[1].stop(io);

    var source: std.Random.DefaultPrng = .init(options.seed);
    var generator: Generator = try .init(arena, source.random(), @embedFile("compare/forms.txt"));
    var round_arena_state = std.heap.ArenaAllocator.init(gpa);
    defer round_arena_state.deinit();
    const round_arena = round_arena_state.allocator();
    var commands_count: u64 = 0;
    while (commands_count < options.commands_count) {
        defer _ = round_arena_state.reset(.retain_capacity);
        const round = try generator.round(round_arena);
        self.check(round_arena, writer, round) catch |err| switch (err) {
            error.EndOfStream, error.ReadFailed, error.WriteFailed => {
                try writer.writeAll("\nA server has ended after some of these:\n");
                try writeCommands(writer, round, round.commands);
                try self.servers[1].writeLog(io, round_arena, writer);
                try writer.flush();
                return 1;
            },
            else => return err,
        };
        commands_count += round.commands.len;
    }
    const format = "{d} commands, {d} unknown kinds of differences\n";
    try writer.print(format, .{ commands_count, self.unknown_count });
    try writer.flush();
    return self.unknown_count;
}

test {
    _ = plain_text;
    _ = commands;
}
