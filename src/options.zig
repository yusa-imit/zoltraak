//! What the server is started with: the command line, and the file with settings that it names.
//!
//!     zoltraak zoltraak.toml --port 6380 --maxmemory 1gb
//!
//! Each setting is an option as well, which counts more than the file. Anything unknown or wrong
//! keeps the server from starting: it would seem to work, and without a password that somebody
//! had asked for.

const std = @import("std");
const repair = @import("repair.zig");
const settings = @import("storage/settings.zig");
const settings_file = @import("storage/settings_file.zig");
const version_mod = @import("version.zig");

const Allocator = std.mem.Allocator;
const Given = settings_file.Given;
const Io = std.Io;
const testing = std.testing;

pub const usage =
    \\Usage: zoltraak [FILE] [OPTIONS]
    \\
    \\FILE has settings in TOML, such as: maxmemory = "1gb"
    \\Each setting is an option too, and counts more there: --maxmemory 1gb
    \\
    \\Options:
    \\  --host HOST              Where to listen, the same as --bind (default: 127.0.0.1)
    \\  -p, --port PORT          Listen port (default: 6379)
    \\  --dir PATH               Where the files with the data are (default: here)
    \\  --requirepass PASSWORD   What a client has to say in AUTH
    \\  --replicaof HOST:PORT    Replicate from the primary at HOST:PORT
    \\  --raft-nodes LIST        The servers of a group: 1=HOST:PORT,2=HOST:PORT,3=HOST:PORT
    \\  --raft-id NUMBER         Which of them this one is
    \\  --aclfile PATH           File with the users, see ACL SAVE
    \\  --SETTING VALUE          Any other setting that CONFIG SET can change
    \\  --check-log              Start no server, but say whether appendonlydir is damaged
    \\  --repair-log             The same, and keep all of a damaged one that can be kept
    \\  -h, --help               Show this help message
    \\  -v, --version            Show the version
    \\
    \\Examples:
    \\  zoltraak --host 0.0.0.0 --port 6380 --requirepass secret
    \\  zoltraak zoltraak.toml
    \\  zoltraak --port 6380 --replicaof 127.0.0.1:6379
    \\  zoltraak --check-log --dir data
    \\
;

pub const version_line = "zoltraak " ++ version_mod.own ++ "\n";

pub const Options = struct {
    /// What the file and the command line say.
    given: Given = .{},
    /// The whole path of the file, or null if there is none.
    path: ?[]const u8 = null,
    /// What to show instead of starting the server.
    shows: ?enum { help, version } = null,
    /// What to do with the log instead of starting the server.
    task: ?repair.Task = null,

    /// Read the words after the name of the program, and the file. The result belongs to the
    /// arena. Null after writing to `problem` what is wrong.
    pub fn read(
        arena: Allocator,
        io: Io,
        words: []const []const u8,
        problem: *Io.Writer,
    ) !?Options {
        var from_words = try fromWords(arena, words, problem) orelse return null;
        if (from_words.shows != null) return from_words;
        const path = from_words.path orelse return from_words;
        // The server may go to another directory, and still has to find it for CONFIG REWRITE
        const whole_path = Io.Dir.cwd().realPathFileAlloc(io, path, arena) catch |err| {
            if (err == error.OutOfMemory) return error.OutOfMemory;
            try problem.print("could not read {s}: {t}", .{ path, err });
            return null;
        };
        from_words.path = whole_path;
        const from_file = try settings_file.read(arena, io, path, whole_path, problem) orelse
            return null;
        for (&from_words.given.texts, from_file.texts) |*text, file_text| {
            text.* = text.* orelse file_text;
        }
        return from_words;
    }

    fn fromWords(arena: Allocator, words: []const []const u8, problem: *Io.Writer) !?Options {
        var options: Options = .{};
        var i: usize = 0;
        while (i < words.len) : (i += 1) {
            const word = words[i];
            if (isAmong(word, &.{ "-h", "--help" })) return .{ .shows = .help };
            if (isAmong(word, &.{ "-v", "--version" })) return .{ .shows = .version };
            if (std.mem.eql(u8, word, "--check-log")) {
                options.task = .check;
                continue;
            }
            if (std.mem.eql(u8, word, "--repair-log")) {
                options.task = .repair;
                continue;
            }
            const is_option = std.mem.startsWith(u8, word, "--") or std.mem.eql(u8, word, "-p");
            if (!is_option) {
                if (word.len == 0 or word[0] == '-') {
                    try problem.print("unknown option '{s}'", .{word});
                    return null;
                }
                if (options.path != null or i > 0) {
                    try problem.print("'{s}' is no option. The file with the settings comes " ++
                        "first, and a value with spaces needs quotes", .{word});
                    return null;
                }
                options.path = word;
                continue;
            }
            const equals = std.mem.findScalar(u8, word, '=');
            const option = word[0 .. equals orelse word.len];
            const place = placeOf(option) orelse {
                try problem.print("unknown option '{s}'", .{option});
                return null;
            };
            if (equals == null) i += 1;
            if (i == words.len) {
                try problem.print("{s} needs a value", .{option});
                return null;
            }
            const value = if (equals) |at| word[at + 1 ..] else words[i];
            options.given.put(arena, place, value) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                else => |wrong| {
                    try problem.print("{s}: ", .{option});
                    try settings.explain(&settings.all[place], wrong, problem);
                    return null;
                },
            };
        }
        return options;
    }

    fn placeOf(option: []const u8) ?usize {
        if (std.mem.eql(u8, option, "-p")) return settings.find("port");
        if (std.mem.eql(u8, option, "--host")) return settings.find("bind");
        return settings.find(option["--".len..]);
    }

    fn isAmong(word: []const u8, others: []const []const u8) bool {
        for (others) |other| if (std.mem.eql(u8, word, other)) return true;
        return false;
    }

    /// The text of a setting, or null if it is not given or empty.
    pub fn textOf(self: *const Options, comptime name: []const u8) ?[]const u8 {
        const text = self.given.get(name) orelse return null;
        return if (text.len == 0) null else text;
    }
};

/// What `read` says of words without a file.
fn expectOptions(words: []const []const u8, name: []const u8, expected: []const u8) !void {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var problem: Io.Writer.Allocating = .init(arena);
    const options = try Options.read(arena, testing.io, words, &problem.writer) orelse {
        return testing.expectEqualStrings(expected, problem.written());
    };
    try testing.expectEqualStrings("", problem.written());
    const place = settings.find(name).?;
    try testing.expectEqualStrings(expected, options.given.texts[place] orelse "not given");
}

test "every setting is an option, and what is none is an error" {
    try expectOptions(&.{}, "port", "not given");
    try expectOptions(&.{ "-p", "7000" }, "port", "7000");
    try expectOptions(&.{"--port=7000"}, "port", "7000");
    try expectOptions(&.{ "--port", "1", "--port", "2" }, "port", "2");
    try expectOptions(&.{ "--host", "::1" }, "bind", "::1");
    try expectOptions(&.{ "--slowlog-log-slower-than", "-1" }, "slowlog-log-slower-than", "-1");
    try expectOptions(&.{ "--lua-time-limit", "9" }, "busy-reply-threshold", "9");
    try expectOptions(&.{ "--requirepass", "--a=b" }, "requirepass", "--a=b");
    try expectOptions(&.{ "--appendonly", "yes" }, "appendonly", "yes");
    const problems = [_]struct { []const []const u8, []const u8 }{
        .{ &.{"--maxmemry"}, "unknown option '--maxmemry'" },
        .{ &.{ "--maxmemry=1", "a" }, "unknown option '--maxmemry'" },
        .{ &.{"-x"}, "unknown option '-x'" },
        .{ &.{"--port"}, "--port needs a value" },
        .{ &.{ "--port", "x" }, "--port: argument couldn't be parsed into an integer" },
        .{ &.{ "--port", "65536" }, "--port: argument must be between 0 and 65535 inclusive" },
        .{ &.{ "--replicaof", "here" }, "--replicaof: argument must be a host and a port" },
        .{ &.{ "--maxmemory", "much" }, "--maxmemory: argument must be a memory value" },
        .{ &.{ "--save", "60 1" }, "--save: it is always '' in this server, which has nothing " ++
            "to choose there" },
        .{ &.{ "--daemonize", "yes" }, "--daemonize: it is always 'no' in this server, which " ++
            "has nothing to choose there" },
        .{ &.{ "--bind", "::1", "::2" }, "'::2' is no option. The file with the settings comes " ++
            "first, and a value with spaces needs quotes" },
        .{ &.{"no.toml"}, "could not read no.toml: FileNotFound" },
    };
    for (problems) |case| try expectOptions(case[0], "port", case[1]);
}

test "the server says what it is instead of starting" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var problem: Io.Writer.Allocating = .init(arena);
    for ([_][]const u8{ "-v", "--version", "-h", "--help" }, 0..) |word, index| {
        const words = [_][]const u8{ "--port", "7000", word, "--none" };
        const options = (try Options.read(arena, testing.io, &words, &problem.writer)).?;
        try testing.expectEqual(index < 2, options.shows == .version);
        try testing.expectEqual(index >= 2, options.shows == .help);
    }
    try testing.expect(std.mem.startsWith(u8, version_line, "zoltraak 0."));
}

test "the help names the options that one starts with" {
    for ([_][]const u8{ "--host", "-p, --port", "--dir", "--replicaof", "--aclfile" }) |option| {
        try testing.expect(std.mem.find(u8, usage, option) != null);
    }
}
