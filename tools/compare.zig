//! Sends the same random commands to redis-server and to zoltraak, and tells where a reply or what
//! is stored afterwards differs. In the end each gets the values of the other one with DUMP and
//! RESTORE, and has to have the same as before. Now and then new servers begin with the files that
//! both have saved, each with that of the other one. Finds commands that end zoltraak as well.
//!
//! `zig build compare -- [--commands COUNT] [--seed SEED] [--servers 1|3 | --follow | --table]` needs
//! `redis-server` 7.0 in the path. The same seed makes the same commands, so that a run on another
//! machine finds the same. With three servers of zoltraak, which are a group then, the two that do
//! not lead must have the same data in the end as the one that got the commands. With `--follow`
//! only redis-server gets the commands, and zoltraak is its replica. With `--table` redis-server gets
//! the commands of `tests/table.txt`, and has to give the answers that the tests expect of zoltraak.

const std = @import("std");
const commands = @import("compare/commands.zig");
const plain_text = @import("compare/plain_text.zig");
const Command = commands.Command;
const Connection = @import("compare/connection.zig").Connection;
const Generator = commands.Generator;
const Reply = @import("compare/connection.zig").Reply;
const Round = commands.Round;
const table = @import("table");

const assert = std.debug.assert;
const Allocator = std.mem.Allocator;
const Io = std.Io;

/// Where zoltraak is meant to differ. `forms.txt` leaves out the commands of HyperLogLog, whose
/// strings have the last count in Redis too.
const Known = struct {
    command: []const u8,
    /// One of its words.
    word: ?[]const u8 = null,
    what: Difference.What = .reply,
    /// What is in the text of Redis, and in that of zoltraak.
    redis: []const u8 = "",
    zoltraak: []const u8 = "",
    /// All that differs are the values after this name.
    name: ?[]const u8 = null,
    why: []const u8,
};

const trimmed = "Redis before 7.2.9 counts entries that were trimmed";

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
    .{
        .command = "XGROUP",
        .what = .data,
        .redis = "\"lag\" nil",
        .zoltraak = "\"lag\" (",
        .why = "Redis cannot tell how many entries come after some IDs",
    },
    .{ .command = "XADD", .what = .data, .name = "\"lag\" ", .why = trimmed },
    .{ .command = "XTRIM", .what = .data, .name = "\"lag\" ", .why = trimmed },
    .{
        .command = "XREADGROUP",
        .what = .followed,
        .name = "\"entries-read\" ",
        .why = "Redis does not tell its replicas",
    },
    .{
        .command = "BITFIELD",
        .word = "FAIL",
        .what = .followed,
        .why = "Redis makes the text longer and does not tell its replicas",
    },
    .{ .command = "GEOHASH", .redis = "\"bp0", .why = "Redis goes round the earth for inf" },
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
    /// Of zoltraak.
    servers_count: u64 = 1,
    /// Whether zoltraak is a replica of redis-server.
    follows: bool = false,
    is_table: bool = false,

    fn parse(args: []const [:0]const u8) !Options {
        if (args.len < 2) return error.NoServer;
        var options: Options = .{ .zoltraak_path = args[1] };
        var index: usize = 2;
        if (args.len > index and std.mem.eql(u8, args[index], "--follow")) {
            options.follows = true;
            index += 1;
        }
        if (args.len == index + 1 and std.mem.eql(u8, args[index], "--table")) {
            options.is_table = true;
            index += 1;
        }
        while (index + 1 < args.len) : (index += 2) {
            const number = try std.fmt.parseInt(u64, args[index + 1], 10);
            if (std.mem.eql(u8, args[index], "--commands")) {
                options.commands_count = number;
            } else if (std.mem.eql(u8, args[index], "--seed")) {
                options.seed = number;
            } else if (std.mem.eql(u8, args[index], "--servers") and (number == 1 or number == 3)) {
                options.servers_count = number;
            } else return error.UnknownOption;
        }
        return if (index == args.len) options else error.OptionWithoutNumber;
    }
};

const Server = struct {
    port: u16,
    child: std.process.Child,
    dir_path: []const u8,
    connection: Connection,

    const dump_name = "dump.rdb";

    /// `self` must stay where it is.
    fn start(self: *Server, io: Io, arena: Allocator, port: u16, argv: []const []const u8) !void {
        return self.startWith(io, arena, port, argv, null);
    }

    /// Start a server that begins with a file, if there is one.
    fn startWith(
        self: *Server,
        io: Io,
        arena: Allocator,
        port: u16,
        argv: []const []const u8,
        dump: ?[]const u8,
    ) !void {
        const cwd = Io.Dir.cwd();
        self.port = port;
        self.dir_path = try std.fmt.allocPrint(arena, ".zig-cache/tmp/compare-{d}", .{port});
        try cwd.createDirPath(io, self.dir_path);
        var dir = try cwd.openDir(io, self.dir_path, .{});
        defer dir.close(io);
        if (dump) |data| try dir.writeFile(io, .{ .sub_path = dump_name, .data = data });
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

    /// Let it save its file, and return that.
    fn save(self: *Server, io: Io, arena: Allocator) ![]const u8 {
        // It may still have a transaction, or be in another database
        _ = try self.connection.ask(arena, &.{"RESET"});
        const reply = try self.connection.ask(arena, &.{"SAVE"});
        if (reply != .status) return error.NotSaved;
        const path = try std.fs.path.join(arena, &.{ self.dir_path, dump_name });
        return Io.Dir.cwd().readFileAlloc(io, path, arena, .unlimited);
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

/// Start three servers of zoltraak that are a group. Returns the place of the one that leads.
fn startGroup(io: Io, arena: Allocator, path: []const u8, servers: *[3]Server) !usize {
    var ports: [servers.len]u16 = undefined;
    var nodes: Io.Writer.Allocating = .init(arena);
    for (&ports, 1..) |*port, id| {
        port.* = try freePort(io);
        if (id > 1) try nodes.writer.writeByte(',');
        try nodes.writer.print("{d}=127.0.0.1:{d}@{d}", .{ id, port.*, try freePort(io) });
    }
    for (servers, ports, 1..) |*server, port, id| {
        const id_text = try std.fmt.allocPrint(arena, "{d}", .{id});
        errdefer for (servers[0 .. id - 1]) |*other| other.stop(io);
        try server.start(io, arena, port, &.{
            path, "--raft-nodes", nodes.written(), "--raft-id", id_text,
        });
    }
    errdefer for (servers) |*server| server.stop(io);
    for (0..1000) |_| {
        for (servers, 0..) |*server, place| {
            const role = try server.connection.ask(arena, &.{"ROLE"});
            if (std.mem.eql(u8, role.array[0].text, "master")) return place;
        }
        try io.sleep(.fromMilliseconds(10), .awake);
    }
    return error.NoLeader;
}

/// It is none of those that the system gives to clients, which could have it a moment later.
fn freePort(io: Io) !u16 {
    while (true) {
        var number: u16 = undefined;
        io.random(std.mem.asBytes(&number));
        const port = 20_000 + number % 12_000;
        const address: Io.net.IpAddress = .{ .ip4 = .loopback(port) };
        var listener = address.listen(io, .{}) catch |err| {
            if (err == error.AddressInUse) continue;
            return err;
        };
        listener.deinit(io);
        return port;
    }
}

/// The reply to a command, or one of those that EXEC brings.
const Answer = struct { command: Command, text: []const u8 };

const Difference = struct {
    /// The number of the command in its round after which it shows.
    index: usize,
    /// The command that differs, which EXEC may have run.
    command: Command,
    what: What,
    /// Of redis-server, then of zoltraak. Of a follower: of the server that leads, then its own.
    texts: [2][]const u8,

    /// `followed` is the data of a zoltraak that follows redis-server.
    const What = enum { reply, data, exchange, follower, followed };

    /// `round` are the commands up to the one after which it shows.
    fn isKnown(self: *const Difference, round: []const Command) bool {
        for (known_differences) |known| {
            const is_data = self.what == .followed and known.what == .data;
            if (known.what != self.what and !is_data) continue;
            if (std.mem.find(u8, self.texts[0], known.redis) == null) continue;
            if (std.mem.find(u8, self.texts[1], known.zoltraak) == null) continue;
            if (known.name) |name| if (!self.isValueOf(name)) continue;
            // EXEC stores what the commands before it say
            const commands_possible = if (self.what == .reply) &.{self.command} else round;
            for (commands_possible) |command| {
                if (!std.ascii.eqlIgnoreCase(known.command, command[0])) continue;
                const word = known.word orelse return true;
                for (command) |other| if (std.mem.eql(u8, word, other)) return true;
            }
        }
        return false;
    }

    /// Whether the texts are the same but for the values after `name`.
    fn isValueOf(self: *const Difference, name: []const u8) bool {
        var redis = std.mem.splitSequence(u8, self.texts[0], name);
        var zoltraak = std.mem.splitSequence(u8, self.texts[1], name);
        if (!std.mem.eql(u8, redis.first(), zoltraak.first())) return false;
        while (redis.next()) |redis_part| {
            const zoltraak_part = zoltraak.next() orelse return false;
            if (!std.mem.eql(u8, afterValue(redis_part), afterValue(zoltraak_part))) return false;
        }
        return zoltraak.next() == null;
    }

    fn afterValue(text: []const u8) []const u8 {
        return text[std.mem.findScalar(u8, text, ' ') orelse text.len ..];
    }
};

const Comparison = struct {
    io: Io,
    /// redis-server, and zoltraak or the one that leads its group.
    servers: [2]*Server,
    /// What starts one of each kind.
    argvs: [2][]const []const u8,
    /// Those of the group that do not lead.
    followers: []const *Server = &.{},
    /// What has been told already, so that each kind is told once.
    told: std.StringHashMapUnmanaged(void) = .empty,
    unknown_count: u32 = 0,
    follows: bool,
    /// How many rounds only redis-server got.
    leads_count: u32 = 0,
    /// Elements that a HyperLogLog has counted.
    numbers_count: u32 = 0,
    /// Keeps `told`.
    arena: Allocator,

    /// Send the commands to both. Returns the first difference.
    fn play(self: *Comparison, arena: Allocator, round: Round, is_slow: bool) !?Difference {
        if (self.follows) return self.lead(arena, round, is_slow);
        for (self.servers) |server| {
            for ([_]Command{ &.{"RESET"}, &.{"FLUSHALL"} }) |words| {
                _ = try server.connection.ask(arena, words);
            }
            const is_resp3 = round.protocol == 3;
            if (is_resp3) _ = try server.connection.ask(arena, &.{ "HELLO", "3" });
        }
        // What is stored comes in another form with each
        for (self.followers) |follower| {
            const version = if (round.protocol == 3) "3" else "2";
            _ = try follower.connection.ask(arena, &.{ "HELLO", version });
        }
        var is_in_transaction = false;
        for (round.commands, 0..) |words, index| {
            for (self.servers) |server| {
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
            const texts = try dataDiffers(arena, self.servers[0], self.servers[1]) orelse continue;
            return .{ .index = index, .command = words, .what = .data, .texts = texts };
        }
        // It would keep the questions about its data for EXEC
        if (is_in_transaction) return null;
        if (try self.exchangeDiffers(arena)) |texts| {
            const index = round.commands.len - 1;
            const command = round.commands[index];
            return .{ .index = index, .command = command, .what = .exchange, .texts = texts };
        }
        return self.followersDiffer(arena, round);
    }

    // ---- when zoltraak is a replica of redis-server ------------------------------------------------

    /// Send the commands to redis-server. Returns the first difference between what the two have.
    fn lead(self: *Comparison, arena: Allocator, round: Round, is_slow: bool) !?Difference {
        const redis, const zoltraak = self.servers;
        // What it had in the round before should not be there any more
        for ([_]Command{ &.{"RESET"}, &.{"FLUSHALL"} }) |words| {
            _ = try redis.connection.ask(arena, words);
        }
        const version = if (round.protocol == 3) "3" else "2";
        for (self.servers) |server| {
            _ = try server.connection.ask(arena, &.{ "HELLO", version });
        }
        self.leads_count += 1;
        if (self.leads_count % 10 == 0) {
            // It goes on where it was, among the commands
            _ = try redis.connection.ask(arena, &.{ "CLIENT", "KILL", "TYPE", "replica" });
        }
        var is_in_transaction = false;
        for (round.commands, 0..) |words, index| {
            _ = try redis.connection.ask(arena, words);
            is_in_transaction = std.mem.eql(u8, words[0], "MULTI") or
                is_in_transaction and !isEnd(words);
            // What expires soon has done so then on both sides
            if (!is_slow or is_in_transaction) continue;
            try self.io.sleep(.fromMilliseconds(120), .awake);
            const texts = try self.replicaDiffers(arena) orelse continue;
            return .{ .index = index, .command = words, .what = .followed, .texts = texts };
        }
        if (is_in_transaction) return null;
        const index = round.commands.len - 1;
        const last = round.commands[index];
        if (try self.replicaDiffers(arena)) |texts| {
            return .{ .index = index, .command = last, .what = .followed, .texts = texts };
        }
        if (self.leads_count % 20 != 1) return null;
        // It goes on alone with what it has, and gets everything anew
        _ = try zoltraak.connection.ask(arena, &.{ "REPLICAOF", "NO", "ONE" });
        const alone = try dataDiffers(arena, redis, zoltraak);
        const from_memory = if (self.leads_count % 40 == 1) "yes" else "no";
        const diskless = "repl-diskless-sync";
        _ = try redis.connection.ask(arena, &.{ "CONFIG", "SET", diskless, from_memory });
        try self.follow(arena);
        const texts = alone orelse try self.replicaDiffers(arena) orelse return null;
        return .{ .index = index, .command = last, .what = .followed, .texts = texts };
    }

    /// The same as `countsDiffer` for elements that only redis-server gets.
    fn countsFollowed(self: *Comparison, arena: Allocator) !?[2][]const u8 {
        const redis = self.servers[0];
        for ([_]Command{ &.{"RESET"}, &.{"FLUSHALL"} }) |words| {
            _ = try redis.connection.ask(arena, words);
        }
        for ([_]u32{ 1, 100, 1000, 10_000, 100_000 }) |count| {
            var words: std.ArrayList([]const u8) = .empty;
            try words.appendSlice(arena, &.{ "PFADD", "count" });
            for (0..count) |_| {
                const number = self.numbers_count;
                self.numbers_count += 1;
                try words.append(arena, try std.fmt.allocPrint(arena, "element {d}", .{number}));
            }
            _ = try redis.connection.ask(arena, words.items);
            _ = try redis.connection.ask(arena, &.{ "PFMERGE", "sum", "count", "sum" });
            _ = try redis.connection.ask(arena, &.{ "WAIT", "1", "20000" });
            var texts: [2][]const u8 = undefined;
            for (self.servers, &texts) |server, *text| {
                const all = try server.connection.ask(arena, &.{ "PFCOUNT", "count" });
                const sum = try server.connection.ask(arena, &.{ "PFCOUNT", "sum" });
                if (all != .integer or sum != .integer) return error.UnexpectedReply;
                text.* = try std.fmt.allocPrint(arena, "{d} {d}", .{ all.integer, sum.integer });
            }
            if (!std.mem.eql(u8, texts[0], texts[1])) return texts;
        }
        return null;
    }

    fn follow(self: *Comparison, arena: Allocator) !void {
        const redis, const zoltraak = self.servers;
        const port = try std.fmt.allocPrint(arena, "{d}", .{redis.port});
        const reply = try zoltraak.connection.ask(arena, &.{ "REPLICAOF", "127.0.0.1", port });
        if (reply != .status) return error.UnexpectedReply;
    }

    /// The first difference once zoltraak has got everything that redis-server has done.
    fn replicaDiffers(self: *Comparison, arena: Allocator) !?[2][]const u8 {
        const redis, const zoltraak = self.servers;
        const reply = try redis.connection.ask(arena, &.{ "WAIT", "1", "20000" });
        if (reply != .integer or reply.integer != 1) return error.NoReplica;
        return dataDiffers(arena, redis, zoltraak);
    }

    /// Give each server the values of the other one. Returns the first difference after that.
    fn exchangeDiffers(self: *Comparison, arena: Allocator) !?[2][]const u8 {
        return try self.exchange(arena) orelse
            dataDiffers(arena, self.servers[0], self.servers[1]);
    }

    /// Returns what a server says to a value that it does not take, if there is one.
    fn exchange(self: *Comparison, arena: Allocator) !?[2][]const u8 {
        const listing = try self.servers[0].connection.ask(arena, &.{ "KEYS", "*" });
        for (listing.array) |key| {
            var dumps: [2]Reply = undefined;
            for (self.servers, &dumps) |server, *dump| {
                dump.* = try server.connection.ask(arena, &.{ "DUMP", key.text });
            }
            for (self.servers, 0..) |server, place| {
                // It can have expired meanwhile
                const dump = switch (dumps[1 - place]) {
                    .text => |bytes| bytes,
                    else => {
                        _ = try server.connection.ask(arena, &.{ "DEL", key.text });
                        continue;
                    },
                };
                const words = [_][]const u8{ "RESTORE", key.text, "0", dump, "REPLACE" };
                const reply = try server.connection.ask(arena, &words);
                if (reply == .status) continue;
                var texts: [2][]const u8 = @splat("takes the value of the other one");
                texts[place] = try std.fmt.allocPrint(arena, "{f}: {s}", .{
                    Quoted{ .word = dump }, if (reply == .failure) reply.failure else "something else",
                });
                return texts;
            }
        }
        return null;
    }

    /// Count many elements with HyperLogLogs, which each server goes on with in those of the other
    /// one. What is in them is not the same, but what they say is. Returns the first difference.
    fn countsDiffer(self: *Comparison, arena: Allocator) !?[2][]const u8 {
        for (self.servers) |server| _ = try server.connection.ask(arena, &.{"FLUSHALL"});
        for ([_]u32{ 1, 100, 1000, 10_000, 100_000 }) |count| {
            var words: std.ArrayList([]const u8) = .empty;
            try words.appendSlice(arena, &.{ "PFADD", "count" });
            for (0..count) |_| {
                const number = self.numbers_count;
                self.numbers_count += 1;
                try words.append(arena, try std.fmt.allocPrint(arena, "element {d}", .{number}));
            }
            var texts: [2][]const u8 = undefined;
            for (self.servers, &texts) |server, *text| {
                _ = try server.connection.ask(arena, words.items);
                const again = try server.connection.ask(arena, words.items);
                const all = try server.connection.ask(arena, &.{ "PFCOUNT", "count" });
                if (again != .integer or all != .integer) return error.UnexpectedReply;
                text.* = try std.fmt.allocPrint(arena, "{d} {d}", .{ again.integer, all.integer });
            }
            if (!std.mem.eql(u8, texts[0], texts[1])) return texts;
            if (try self.exchange(arena)) |difference| return difference;
        }
        return null;
    }

    /// Let a new server of each kind begin with the file of the other one. Returns the first
    /// difference between what it has and what the other one has.
    fn filesDiffer(self: *Comparison, arena: Allocator) !?[2][]const u8 {
        for (self.servers, 0..) |server, place| {
            const dump = try server.save(self.io, arena);
            var new: Server = undefined;
            const port = try freePort(self.io);
            try new.startWith(self.io, arena, port, self.argvs[1 - place], dump);
            defer new.stop(self.io);
            // In the order that they are told in
            const pair: [2]*Server = if (place == 0) .{ server, &new } else .{ &new, server };
            if (try dataDiffers(arena, pair[0], pair[1])) |texts| return texts;
        }
        return null;
    }

    /// The first line of what is stored that is not the same on both servers.
    fn dataDiffers(arena: Allocator, one: *Server, other: *Server) !?[2][]const u8 {
        const lines = try dataLines(arena, &one.connection);
        const other_lines = try dataLines(arena, &other.connection);
        for (0..@max(lines.len, other_lines.len)) |line| {
            const texts = .{ lineAt(lines, line), lineAt(other_lines, line) };
            if (!std.mem.eql(u8, texts[0], texts[1])) return texts;
        }
        return null;
    }

    /// Wait until the followers have the data of the server that leads. Returns the first difference
    /// if they do not get it.
    fn followersDiffer(self: *Comparison, arena: Allocator, round: Round) !?Difference {
        for (self.followers) |follower| {
            var tries: u32 = 0;
            while (try dataDiffers(arena, self.servers[1], follower)) |texts| : (tries += 1) {
                try self.io.sleep(.fromMilliseconds(10), .awake);
                if (tries < 200) continue;
                const index = round.commands.len - 1;
                const command = round.commands[index];
                return .{ .index = index, .command = command, .what = .follower, .texts = texts };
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
        const first = try self.play(round_arena, round, false) orelse return;
        if (first.what == .followed and first.isKnown(round.commands)) return;
        const difference = try self.play(round_arena, round, true) orelse return;
        const told = round.commands[0 .. difference.index + 1];
        if (difference.isKnown(told)) return;
        const command = difference.command;
        const redis_text = difference.texts[0];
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
        const names: [2][]const u8 = if (difference.what == .follower)
            .{ "leader:  ", "follower:" }
        else
            .{ "redis:   ", "zoltraak:" };
        for (names, difference.texts) |name, text| try writer.print("  {s} {s}\n", .{ name, text });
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

    const unknown_count = if (options.is_table)
        try checkTable(io, init.gpa, arena, writer)
    else
        try compare(io, init.gpa, arena, &options, writer);
    if (unknown_count > 0) std.process.exit(1);
}

/// Returns how many answers of the table redis-server does not give.
fn checkTable(io: Io, gpa: Allocator, arena: Allocator, writer: *Io.Writer) !usize {
    const argv = &.{ "redis-server", "--save", "", "--enable-debug-command", "yes" };
    var redis: Server = undefined;
    try redis.start(io, arena, try freePort(io), argv);
    defer redis.stop(io);
    const address: Io.net.IpAddress = .{ .ip4 = .loopback(redis.port) };
    var wrong_count: usize = 0;
    for ([_]table.Protocol{ .resp2, .resp3 }) |protocol| {
        const options: table.Options = .{ .protocol = protocol, .is_redis_7_0 = true };
        wrong_count += try table.play(gpa, io, address, options);
    }
    try writer.print("redis-server gives {d} other answers than the table\n", .{wrong_count});
    try writer.flush();
    return wrong_count;
}

/// Returns how many differences there are that nobody knows of.
fn compare(
    io: Io,
    gpa: Allocator,
    arena: Allocator,
    options: *const Options,
    writer: *Io.Writer,
) !u32 {
    const path = try Io.Dir.cwd().realPathFileAlloc(io, options.zoltraak_path, arena);
    const redis_argv = &.{ "redis-server", "--save", "", "--repl-diskless-sync-delay", "0" };
    const argvs: [2][]const []const u8 = .{ redis_argv, &.{path} };
    var redis: Server = undefined;
    try redis.start(io, arena, try freePort(io), argvs[0]);
    defer redis.stop(io);
    var group: [3]Server = undefined;
    const servers = group[0..options.servers_count];
    var leader: usize = 0;
    if (servers.len == group.len) {
        leader = try startGroup(io, arena, path, &group);
    } else try group[0].start(io, arena, try freePort(io), argvs[1]);
    defer for (servers) |*server| server.stop(io);
    var followers: std.ArrayList(*Server) = .empty;
    for (servers, 0..) |*server, place| {
        if (place == leader) continue;
        _ = try server.connection.ask(arena, &.{"READONLY"});
        try followers.append(arena, server);
    }
    var self: Comparison = .{
        .io = io,
        .servers = .{ &redis, &group[leader] },
        .argvs = argvs,
        .followers = followers.items,
        .follows = options.follows,
        .arena = arena,
    };
    if (self.follows) try self.follow(arena);

    var source: std.Random.DefaultPrng = .init(options.seed);
    var generator: Generator = try .init(arena, source.random(), @embedFile("compare/forms.txt"));
    var round_arena_state = std.heap.ArenaAllocator.init(gpa);
    defer round_arena_state.deinit();
    const round_arena = round_arena_state.allocator();
    var commands_count: u64 = 0;
    const rounds_per_file = 20;
    var rounds_count: u64 = 0;
    while (commands_count < options.commands_count) : (rounds_count += 1) {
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
        if (self.follows or rounds_count % rounds_per_file > 0) continue;
        const texts = try self.filesDiffer(round_arena) orelse continue;
        self.unknown_count += 1;
        try writer.writeAll("\nWhat comes out of a file differs after these:\n");
        try writeCommands(writer, round, round.commands);
        try writer.print("  redis:    {s}\n  zoltraak: {s}\n", .{ texts[0], texts[1] });
        try writer.flush();
    }
    const texts_of_counts =
        if (self.follows) try self.countsFollowed(round_arena) else try self.countsDiffer(round_arena);
    if (texts_of_counts) |texts| {
        self.unknown_count += 1;
        try writer.print("\nHyperLogLogs differ:\n  redis:    {s}\n  zoltraak: {s}\n", .{
            texts[0], texts[1],
        });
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
