//! zoltraak-cli, as a program that talks to a real server.

const builtin = @import("builtin");
const std = @import("std");
const testing = std.testing;
const Process = @import("server_process.zig").Process;

const Text = []const u8;

/// What the program is given, and what has to come of it.
const Run = struct {
    words: []const Text = &.{},
    /// What stands in stdin.
    input: Text = "",
    /// In REDISCLI_AUTH.
    password: ?Text = null,
    code: u8 = 0,
    output: Text = "",
    /// A part of what it says on stderr. Nothing if this is empty.
    problem: Text = "",
};

const Program = struct {
    arena_state: std.heap.ArenaAllocator,
    dir: std.Io.Dir,
    run: Run,
    child: std.process.Child,

    fn start(server: *Process, run: Run) !Program {
        const io = testing.io;
        const dir = server.dir.dir;
        var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
        errdefer arena_state.deinit();
        const arena = arena_state.allocator();
        var words: std.ArrayList(Text) = .empty;
        const path = @import("build_options").cli_path;
        try words.append(arena, try std.Io.Dir.cwd().realPathFileAlloc(io, path, arena));
        try words.append(arena, try std.fmt.allocPrint(arena, "--port={d}", .{server.port}));
        try words.appendSlice(arena, run.words);
        var environ_map: std.process.Environ.Map = .init(arena);
        if (run.password) |password| try environ_map.put("REDISCLI_AUTH", password);
        const output = try dir.createFile(io, "out", .{});
        defer output.close(io);
        const problem = try dir.createFile(io, "problem", .{});
        defer problem.close(io);
        var program: Program = .{
            .arena_state = arena_state,
            .dir = dir,
            .run = run,
            .child = try std.process.spawn(io, .{
                .argv = words.items,
                .environ_map = &environ_map,
                .stdin = .pipe,
                .stdout = .{ .file = output },
                .stderr = .{ .file = problem },
            }),
        };
        errdefer program.child.kill(io);
        // It may have ended without a look at its lines.
        program.write(run.input) catch |err| switch (err) {
            error.BrokenPipe => {},
            else => return err,
        };
        return program;
    }

    fn write(program: *Program, text: Text) !void {
        try program.child.stdin.?.writeStreamingAll(testing.io, text);
    }

    /// Wait until it has shown `text`.
    fn waitFor(program: *Program, text: Text) !void {
        const arena = program.arena_state.allocator();
        for (0..1000) |_| {
            const shown = try program.dir.readFileAlloc(testing.io, "out", arena, .unlimited);
            if (std.mem.eql(u8, shown, text)) return;
            try testing.io.sleep(.fromMilliseconds(10), .awake);
        }
        return error.NotShown;
    }

    fn end(program: *Program) !void {
        defer program.arena_state.deinit();
        const arena = program.arena_state.allocator();
        const io = testing.io;
        const run = program.run;
        program.child.stdin.?.close(io);
        program.child.stdin = null;
        const term = try program.child.wait(io);
        const shown = try program.dir.readFileAlloc(io, "out", arena, .unlimited);
        const said = try program.dir.readFileAlloc(io, "problem", arena, .unlimited);
        errdefer std.debug.print("{s}", .{said});
        try testing.expectEqualStrings(run.output, shown);
        try testing.expectEqual(std.process.Child.Term{ .exited = run.code }, term);
        try testing.expectEqual(run.problem.len == 0, said.len == 0);
        try testing.expect(std.mem.find(u8, said, run.problem) != null);
    }
};

/// The program in a terminal of 80 by 24 cells.
const Terminal = struct {
    child: std.process.Child,
    file: std.Io.File,
    /// What it has shown.
    shown: std.ArrayList(u8) = .empty,
    cells: [24][80]u8 = @splat(@splat(' ')),
    row: usize = 0,
    column: usize = 0,

    /// The standard library does not have the one of macOS.
    const set_size: c_uint = if (builtin.os.tag.isDarwin()) 0x80087467 else std.c.T.IOCSWINSZ;

    extern "c" fn posix_openpt(flags: c_int) c_int;
    extern "c" fn grantpt(file: c_int) c_int;
    extern "c" fn unlockpt(file: c_int) c_int;
    extern "c" fn ptsname(file: c_int) ?[*:0]const u8;

    fn start(server: *Process, options: []const Text) !Terminal {
        const io = testing.io;
        var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena_state.deinit();
        const arena = arena_state.allocator();

        const flags: std.c.O = .{ .ACCMODE = .RDWR, .NOCTTY = true };
        const handle = posix_openpt(@bitCast(flags));
        if (handle < 0 or grantpt(handle) != 0 or unlockpt(handle) != 0) return error.NoTerminal;
        const file: std.Io.File = .{ .handle = handle, .flags = .{ .nonblocking = false } };
        errdefer file.close(io);
        const name = std.mem.span(ptsname(handle) orelse return error.NoTerminal);
        const inside = try std.Io.Dir.openFileAbsolute(io, name, .{ .mode = .read_write });
        defer inside.close(io);
        const size: std.posix.winsize = .{ .row = 24, .col = 80, .xpixel = 0, .ypixel = 0 };
        // macOS has no size before the other end is open
        try testing.expectEqual(0, std.c.ioctl(inside.handle, @bitCast(set_size), &size));

        var words: std.ArrayList(Text) = .empty;
        const path = @import("build_options").cli_path;
        try words.append(arena, try std.Io.Dir.cwd().realPathFileAlloc(io, path, arena));
        try words.append(arena, try std.fmt.allocPrint(arena, "--port={d}", .{server.port}));
        try words.appendSlice(arena, options);
        var environ_map: std.process.Environ.Map = .init(arena);
        try environ_map.put("HOME", try server.dir.dir.realPathFileAlloc(io, ".", arena));
        const child = try std.process.spawn(io, .{
            .argv = words.items,
            .environ_map = &environ_map,
            .stdin = .{ .file = inside },
            .stdout = .{ .file = inside },
            .stderr = .{ .file = inside },
        });
        return .{ .child = child, .file = file };
    }

    fn deinit(terminal: *Terminal) void {
        terminal.child.kill(testing.io);
        terminal.file.close(testing.io);
        terminal.shown.deinit(testing.allocator);
    }

    /// Types a line, and waits until there is room for the next one behind the reply. Before that the
    /// keys would go to the terminal, which does not know them all.
    fn run(terminal: *Terminal, keys: Text, reply: Text) !void {
        try terminal.expect(keys, reply);
        try terminal.await(reply, "> ");
    }

    /// Types `keys`, and waits until `text` comes after that.
    fn expect(terminal: *Terminal, keys: Text, text: Text) !void {
        terminal.shown.clearRetainingCapacity();
        try terminal.file.writeStreamingAll(testing.io, keys);
        try terminal.await("", text);
    }

    /// Waits until `text` stands behind `before`, which is there.
    fn await(terminal: *Terminal, before: Text, text: Text) !void {
        errdefer std.debug.print("{s}\n", .{terminal.shown.items});
        const place = std.mem.find(u8, terminal.shown.items, before).? + before.len;
        while (std.mem.find(u8, terminal.shown.items[place..], text) == null) try terminal.receive();
    }

    fn receive(terminal: *Terminal) !void {
        var polled = [_]std.posix.pollfd{.{
            .fd = terminal.file.handle,
            .events = std.posix.POLL.IN,
            .revents = 0,
        }};
        if (try std.posix.poll(&polled, 10_000) == 0) return error.NotShown;
        var part: [1024]u8 = undefined;
        const read = try terminal.file.readStreaming(testing.io, &.{&part});
        try terminal.shown.appendSlice(testing.allocator, part[0..read]);
    }

    /// Types `keys`, and waits until the screen of a program that fills it has all of `texts`.
    fn expectScreen(terminal: *Terminal, keys: Text, texts: []const Text) !void {
        try terminal.file.writeStreamingAll(testing.io, keys);
        errdefer for (&terminal.cells) |*row| std.debug.print("{s}\n", .{row});
        while (true) {
            const cells: []const u8 = @ptrCast(&terminal.cells);
            for (texts) |text| {
                if (std.mem.find(u8, cells, text) == null) break;
            } else return;
            try terminal.receive();
            terminal.draw();
        }
    }

    /// Puts what has come into `cells`. A character has one of them, but only ASCII stays readable.
    fn draw(terminal: *Terminal) void {
        const shown = terminal.shown.items;
        var pos: usize = 0;
        while (pos < shown.len) {
            const byte = shown[pos];
            if (byte != '\x1b') {
                pos += 1;
                if (byte & 0xc0 == 0x80) continue;
                const cell = if (byte < 0x80) byte else '+';
                if (terminal.column < 80) terminal.cells[terminal.row][terminal.column] = cell;
                terminal.column += 1;
                continue;
            }
            const end = std.mem.findAnyPos(u8, shown, pos, "ABCDEFGHJKhlm") orelse break;
            if (shown[end] == 'J') terminal.cells = @splat(@splat(' '));
            if (shown[end] == 'H') {
                var place = std.mem.splitScalar(u8, shown[pos + 2 .. end], ';');
                terminal.row = std.fmt.parseInt(usize, place.first(), 10) catch 1;
                terminal.column = std.fmt.parseInt(usize, place.rest(), 10) catch 1;
                terminal.row -= 1;
                terminal.column -= 1;
            }
            pos = end + 1;
        }
        std.mem.copyForwards(u8, shown, shown[pos..]);
        terminal.shown.shrinkRetainingCapacity(shown.len - pos);
    }

    /// On macOS a program does not end before somebody has read what it has written.
    fn expectEnd(terminal: *Terminal, keys: Text) !void {
        try terminal.file.writeStreamingAll(testing.io, keys);
        while (terminal.receive()) |_| {} else |err| switch (err) {
            // Nobody has the other end any more. Each system says so in its own way.
            error.EndOfStream, error.InputOutput => {},
            else => return err,
        }
        const term = try terminal.child.wait(testing.io);
        try testing.expectEqual(std.process.Child.Term{ .exited = 0 }, term);
    }
};

fn expectRun(server: *Process, run: Run) !void {
    var program: Program = try .start(server, run);
    try program.end();
}

test "zoltraak-cli sends a command and shows the reply" {
    var server: Process = undefined;
    try server.init();
    defer server.deinit();

    try expectRun(&server, .{ .words = &.{ "RPUSH", "l", "a b", "2" }, .output = "2\n" });
    // Behind the command, nothing is an option.
    const range = [_]Text{ "LRANGE", "l", "0", "-1" };
    try expectRun(&server, .{ .words = &range, .output = "a b\n2\n" });
    const cases = [_]struct { Text, Text }{
        .{ "--no-raw", "1) \"a b\"\n2) \"2\"\n" },
        .{ "--csv", "a b,2\n" },
        .{ "--json", "[\"a b\",\"2\"]\n" },
    };
    for (cases) |case| {
        try expectRun(&server, .{ .words = &(.{case[0]} ++ range), .output = case[1] });
    }
    try expectRun(&server, .{ .words = &.{ "HSET", "h", "f", "1" }, .output = "1\n" });
    const all = [_]Text{ "--json", "HGETALL", "h" };
    try expectRun(&server, .{ .words = &all, .output = "{\"f\":\"1\"}\n" });
    const wrong = "ERR wrong number of arguments for 'get' command\n";
    try expectRun(&server, .{ .words = &.{"GET"}, .code = 1, .output = wrong });
    try expectRun(&server, .{ .words = &.{"--nope"}, .code = 1, .problem = "no option --nope" });
}

test "zoltraak-cli runs every line that it reads, however long it is" {
    var server: Process = undefined;
    try server.init();
    defer server.deinit();

    try expectRun(&server, .{
        .input = "SET k \"two words\"\n\nGET k\r\nGET \"k\nLPUSH k 1\nGET k",
        .code = 1,
        .output = "OK\ntwo words\n" ++
            "WRONGTYPE Operation against a key holding the wrong kind of value\ntwo words\n",
        .problem = "a quote has no end",
    });
    // Once, the rest of a long line was the next command, and that of a reply the next reply.
    const value: [300_000]u8 = @splat('v');
    try expectRun(&server, .{
        .input = "SET long " ++ value ++ "\nGET long\nSTRLEN long\nquit\nSTRLEN long\n",
        .output = "OK\n" ++ value ++ "\n300000\n",
    });
    // When the server has ended the connection, the next command goes over a new one.
    try server.run("ACL SETUSER ann on >pw ~* +@all");
    var program: Program = try .start(&server, .{
        .words = &.{ "--user", "ann", "-a", "pw" },
        .input = "SELECT 2\nSET k in2\n",
        .output = "OK\nOK\nin2\n",
    });
    try program.waitFor("OK\nOK\n");
    // Whoever gets the reply to this knows that the connection has ended.
    try server.run("CLIENT KILL USER ann");
    try program.write("GET k\n");
    try program.end();
    try expectRun(&server, .{ .words = &.{ "-n", "2", "GET", "k" }, .output = "in2\n" });
}

test "zoltraak-cli does not run a part of a transaction alone" {
    var server: Process = undefined;
    try server.init();
    defer server.deinit();
    try server.run("ACL SETUSER ann on >pw ~* +@all");
    try server.run("SET k 1");

    var program: Program = try .start(&server, .{
        .words = &.{ "--user", "ann", "-a", "pw" },
        .input = "MULTI\nINCR k\n",
        .code = 1,
        .output = "OK\nQUEUED\n",
        .problem = "the connection has ended",
    });
    try program.waitFor(program.run.output);
    try server.run("CLIENT KILL USER ann");
    try program.write("DEL k\nEXEC\n");
    try program.end();
    // A database that is chosen in one counts when it has run.
    try expectRun(&server, .{
        .input = "GET k\nMULTI\nSELECT 3\nDISCARD\nGET k\nMULTI\nSELECT 3\nEXEC\nGET k\n",
        .output = "1\nOK\nQUEUED\nOK\n1\nOK\nQUEUED\nOK\n\n",
    });
}

test "zoltraak-cli edits lines and keeps them, but not the passwords" {
    var server: Process = undefined;
    try server.init();
    defer server.deinit();

    var terminal: Terminal = try .start(&server, &.{});
    defer terminal.deinit();
    try terminal.expect("", "> ");
    try terminal.run("SET k 1\r", "OK\r\n");
    // The one before, with another value.
    try terminal.run("\x1b[A\x7f22\r", "OK\r\n");
    try terminal.run("AUTH default pw\r", "OK\r\n");
    try terminal.run("STRL\t k\r", "(integer) 2\r\n");
    try terminal.expectEnd("\x04");
    const history = try server.read(".zoltraak_history");
    defer testing.allocator.free(history);
    try testing.expectEqualStrings("SET k 1\nSET k 22\nSTRLEN k\n", history);
}

test "zoltraak-cli --tui shows the keys and what is in them" {
    var server: Process = undefined;
    try server.init();
    defer server.deinit();
    try expectRun(&server, .{
        .input =
        \\RPUSH a-list one two
        \\JSON.SET document $ '{"a":[1,2]}'
        \\SET greeting "hello there"
        \\XADD log 1-1 level info
        \\HSET person name ann
        \\ZADD scores 1.5 bob
        \\SADD tags red
        \\SET "two words" value EX 100
        ,
        .output = "2\nOK\nOK\n1-1\n1\n1\n1\nOK\n",
    });

    var terminal: Terminal = try .start(&server, &.{"--tui"});
    defer terminal.deinit();
    try terminal.expectScreen("", &.{ "8 keys", "a-list", "two words", "list, 2 elements" });
    const steps = [_]struct { Text, []const Text }{
        .{ "j", &.{ "JSON object", "{\"a\":[1,2]}" } },
        .{ "j", &.{ "string, 11 bytes", "hello there" } },
        .{ "j", &.{ "stream, 1 entry", "1-1  level info" } },
        .{ "j", &.{ "hash, 1 field", "name  ann" } },
        .{ "j", &.{ "zset, 1 member", "1.5  bob" } },
        .{ "j", &.{ "set, 1 member", "red" } },
        .{ "j", &.{ "string, 5 bytes, expires in ", "value" } },
        // There is no key below, and the first one is at the other end.
        .{ "j\x1b[H", &.{"list, 2 elements"} },
        .{ "/or", &.{"/or"} },
        .{ "\x1b", &.{"8 keys"} },
        .{ "/r?\x7fee\r", &.{ "1 key with ree", "hello there" } },
        .{ "/*o*o*\r", &.{ "1 key with *o*o*", "two words" } },
    };
    for (steps) |step| try terminal.expectScreen(step[0], step[1]);
    try server.run("FLUSHALL");
    try terminal.expectScreen("r", &.{"0 keys with"});
    try terminal.expectEnd("q");
}

test "zoltraak-cli logs in" {
    var server: Process = undefined;
    try server.init();
    defer server.deinit();
    try server.run("ACL SETUSER ann on >pw ~* +@all");
    try server.run("CONFIG SET requirepass secret");

    const get = [_]Text{ "GET", "k" };
    const who = [_]Text{ "ACL", "WHOAMI" };
    const refused = "NOAUTH Authentication required.\n";
    try expectRun(&server, .{ .words = &get, .code = 1, .output = refused });
    try expectRun(&server, .{ .words = &who, .password = "secret", .output = "default\n" });
    try expectRun(&server, .{ .words = &(.{ "-a", "secret" } ++ who), .output = "default\n" });
    const as_ann = .{ "--user", "ann", "-a", "pw" };
    try expectRun(&server, .{ .words = &(as_ann ++ who), .output = "ann\n" });
    try expectRun(&server, .{
        .words = &(.{ "-a", "wrong" } ++ get),
        .code = 1,
        .problem = "WRONGPASS",
    });
}

test "zoltraak-cli goes to a server through its file" {
    var server: Process = undefined;
    try server.init();
    defer server.deinit();
    try server.stop(.shutdown_nosave);
    const settings = "unixsocket = \"socket\"\nunixsocketperm = \"700\"\n";
    try server.dir.dir.writeFile(testing.io, .{ .sub_path = "settings.toml", .data = settings });
    server.settings_path = "settings.toml";
    try server.start();

    var buffer: [64]u8 = undefined;
    const path = try std.fmt.bufPrint(&buffer, ".zig-cache/tmp/{s}/socket", .{server.dir.sub_path});
    try expectRun(&server, .{ .words = &.{ "-s", path, "SET", "k", "v" }, .output = "OK\n" });
    try expectRun(&server, .{ .words = &.{ "GET", "k" }, .output = "v\n" });
    const nowhere = [_]Text{ "--socket", "none/socket", "PING" };
    const problem = "no connection to none/socket: FileNotFound";
    try expectRun(&server, .{ .words = &nowhere, .code = 1, .problem = problem });

    try server.stop(.shutdown_nosave);
    try server.dir.dir.writeFile(testing.io, .{ .sub_path = "socket", .data = "mine" });
    try server.expectNoStart("unixsocket: there is a file of something else");
}

test "zoltraak-cli ends a server without a complaint" {
    for ([_]Run{
        .{ .words = &.{ "shutdown", "nosave" } },
        .{ .input = "PING\nSHUTDOWN NOSAVE\n", .output = "PONG\n" },
    }) |run| {
        var server: Process = undefined;
        try server.init();
        defer server.deinit();
        try expectRun(&server, run);
    }
}

test "zoltraak-cli says that nobody is there" {
    var server: Process = undefined;
    try server.init();
    defer server.deinit();
    const other = .{ "--port", "1" };
    const problem = "no connection to 127.0.0.1:1:";
    try expectRun(&server, .{ .words = &(other ++ .{"PING"}), .code = 1, .problem = problem });
    try expectRun(&server, .{ .words = &other, .input = "PING\n", .code = 1, .problem = problem });
}
