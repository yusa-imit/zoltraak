//! Libraries of functions, compared with redis-server 7.0.15, and what others get while one runs.

const std = @import("std");
const testing = std.testing;
const answers = @import("answers.zig");
const running_server = @import("running_server.zig");
const stored_data = @import("stored_data.zig");
const zoltraak = @import("zoltraak");

const Allocator = std.mem.Allocator;
const Io = std.Io;
const RespValue = zoltraak.protocol.RespValue;
const Running = running_server.Running;
const exchange = running_server.exchange;
const expect_reply = running_server.expect_reply;
const write_all = running_server.write_all;

/// How often to ask whether a function has run for too long already, once in 5 ms.
const poll_count_max = 2000;

test "the first line of a library names it, and the rest registers functions" {
    try expectAnswers(
        \\FUNCTION LOAD x
        \\> ERR Missing library metadata
        \\FUNCTION LOAD #!lua^name=a
        \\> ERR Invalid library metadata
        \\FUNCTION LOAD #!lua
        \\  x = 1
        \\> ERR Library name was not given
        \\FUNCTION LOAD #!lua^name=a-b
        \\  x = 1
        \\> ERR Library names can only contain letters, numbers, or underscores(_) and must be ...
        \\FUNCTION LOAD #!lua^name=a^name=b
        \\  x = 1
        \\> ERR Invalid metadata value, name argument was given multiple times
        \\FUNCTION LOAD #!lua^name=a^by=me
        \\  x = 1
        \\> ERR Invalid metadata value given: by=me
        \\FUNCTION LOAD #!js^name=a
        \\  x = 1
        \\> ERR Engine 'js' not found
        \\FUNCTION LOAD #!lua^name=a
        \\  x x
        \\> ERR Error compiling function: user_function:2: '=' expected near 'x'
        \\FUNCTION LOAD #!lua^name=a
        \\  local x = 1
        \\> ERR No functions registered
        \\FUNCTION LOAD #!lua^name=a
        \\  x = 1
        \\> ERR Error registering functions: ERR user_function:2: Attempt to modify a readonly table
        \\FUNCTION LOAD #!lua^name=a
        \\  local x = 1
        \\  return nothing
        \\> ERR Error registering functions: ERR user_function:3: Script attempted to access ...
        \\FUNCTION LOAD #!lua^name=a
        \\  redis.call('SET', 'a', 1)
        \\> ERR Error registering functions: ERR user_function:2: Script attempted to access ...
        \\FUNCTION LOAD #!lua^name=a
        \\  while true do end
        \\> ERR Error registering functions: ERR FUNCTION LOAD timeout
        \\FUNCTION LOAD #!lua^name=a
        \\  redis.register_function('f')
        \\> ERR Error registering functions: ERR calling redis.register_function with a single ...
        \\FUNCTION LOAD #!lua^name=a
        \\  redis.register_function('f', 1)
        \\> ERR Error registering functions: ERR second argument to redis.register_function ...
        \\FUNCTION LOAD #!lua^name=a
        \\  redis.register_function('f-g', function() end)
        \\> ERR Error registering functions: ERR Library names can only contain letters, ...
        \\FUNCTION LOAD #!lua^name=a
        \\  redis.register_function('f', function() end)
        \\  redis.register_function('f', function() end)
        \\> ERR Error registering functions: ERR Function already exists in the library
        \\FUNCTION LOAD #!lua^name=a
        \\  redis.register_function({function_name = 'f'})
        \\> ERR Error registering functions: ERR redis.register_function must get a callback ...
        \\FUNCTION LOAD #!lua^name=a
        \\  redis.register_function({callback = function() end})
        \\> ERR Error registering functions: ERR redis.register_function must get a function ...
        \\FUNCTION LOAD #!lua^name=a
        \\  redis.register_function({function_name = 'f', callback = function() end, flags = {'x'}})
        \\> ERR Error registering functions: ERR unknown flag given
        \\FUNCTION LOAD #!lua^name=a
        \\  redis.register_function({function_name = 'f', callback = function() end, x = 1})
        \\> ERR Error registering functions: ERR unknown argument given to redis.register_function
        \\FUNCTION LOAD NEVER #!lua^name=a
        \\> ERR Unknown option given: NEVER
        \\FUNCTION LOAD
        \\> ERR wrong number of arguments for 'function|load' command
        \\FUNCTION LIST
        \\> []
    );
}

test "a library can be replaced, listed and deleted" {
    try expectAnswers(
        \\FUNCTION LOAD #!lua^name=a
        \\  redis.register_function('f', function() return 1 end)
        \\> a
        \\FUNCTION LOAD #!lua^name=a
        \\  x = 1
        \\> ERR Library 'a' already exists
        \\FUNCTION LOAD #!lua^name=b
        \\  redis.register_function('f', function() return 2 end)
        \\> ERR Function f already exists
        \\FUNCTION LOAD REPLACE #!lua^name=a
        \\  redis.register_function('g', function() return 3 end)
        \\> a
        \\FCALL f 0
        \\> ERR Function not found
        \\FCALL g 0
        \\> 3
        \\FUNCTION LOAD REPLACE #!lua^name=a
        \\  x = 1
        \\> ERR Error registering functions: ERR user_function:2: Attempt to modify a readonly table
        \\FCALL g 0
        \\> 3
        \\FUNCTION LOAD #!LUA^NAME=b
        \\  redis.register_function({
        \\    function_name = 'f',
        \\    description = 'text',
        \\    callback = function() return 2 end,
        \\    flags = {'no-writes', 'allow-stale'},
        \\  })
        \\> b
        \\FUNCTION LIST LIBRARYNAME b
        \\> [[library_name b engine LUA functions [[name f description text flags [no-writes ...
        \\FUNCTION LOAD REPLACE #!lua^name=a
        \\  redis.register_function('f', function() end)
        \\> ERR Function f already exists
        \\FUNCTION LIST LIBRARYNAME [ac]
        \\> [[library_name a engine LUA functions [[name g description nil flags []]]]]
        \\FUNCTION LIST LIBRARYNAME
        \\> ERR library name argument was not given
        \\FUNCTION LIST NONE
        \\> ERR Unknown argument NONE
        \\FUNCTION DELETE none
        \\> ERR Library not found
        \\FUNCTION DELETE a
        \\> OK
        \\FCALL g 0
        \\> ERR Function not found
        \\FUNCTION STATS
        \\> [running_script nil engines [LUA [libraries_count 1 functions_count 1]]]
        \\FUNCTION KILL
        \\> NOTBUSY No scripts in execution right now.
        \\FUNCTION NONE
        \\> ERR unknown subcommand 'NONE'. Try FUNCTION HELP.
        \\FUNCTION DELETE
        \\> ERR wrong number of arguments for 'function|delete' command
        \\FUNCTION FLUSH NEVER
        \\> ERR FUNCTION FLUSH only supports SYNC|ASYNC option
        \\FUNCTION FLUSH ASYNC
        \\> OK
        \\FUNCTION LIST
        \\> []
        \\FUNCTION RESTORE x
        \\> ERR DUMP payload version or checksum are wrong
        \\FUNCTION RESTORE x NEVER
        \\> ERR Wrong restore policy given, value should be either FLUSH, APPEND or REPLACE.
    );
}

test "a function runs like a script and keeps its local variables" {
    try expectAnswers(
        \\FUNCTION LOAD #!lua^name=a
        \\  local n = 0
        \\  redis.register_function('count', function() n = n + 1 return n end)
        \\  local function args(keys, args) return {#keys, keys[2], args[1]} end
        \\  redis.register_function('args', args)
        \\> a
        \\FCALL count 0
        \\> 1
        \\FCALL count 0
        \\> 2
        \\FCALL args 2 k1 k2 a b
        \\> [2 k2 a]
        \\FCALL args 3 k1 k2
        \\> ERR Number of keys can't be greater than number of args
        \\FCALL args -1
        \\> ERR Number of keys can't be negative
        \\FCALL args x
        \\> ERR Bad number of keys provided
        \\FCALL args
        \\> ERR wrong number of arguments for 'fcall' command
        \\FCALL none 0
        \\> ERR Function not found
        \\FUNCTION LOAD #!lua^name=b
        \\  redis.register_function('fails', function() error('text') end)
        \\  redis.register_function('calls', function() redis.call('INCR', 'k', 'x') end)
        \\  redis.register_function('sets', function() x = 1 end)
        \\  redis.register_function('keys', function() return KEYS end)
        \\  redis.register_function('later', function() redis.register_function('x', type) end)
        \\  redis.register_function('older', function() return type(redis.replicate_commands) end)
        \\> b
        \\FCALL fails 0
        \\> ERR user_function:2: text
        \\FCALL calls 0
        \\> ERR Wrong number of args calling Redis command from script
        \\FCALL sets 0
        \\> ERR user_function:4: Attempt to modify a readonly table
        \\FCALL keys 0
        \\> ERR user_function:5: Script attempted to access nonexistent global variable 'KEYS'
        \\FCALL later 0
        \\> ERR user_function:6: attempt to call field 'register_function' (a nil value)
        \\FCALL older 0
        \\> nil
        \\FUNCTION LOAD #!lua^name=c
        \\  local function set(keys)
        \\    redis.call('SELECT', 2)
        \\    return redis.call('SET', keys[1], 1)
        \\  end
        \\  redis.register_function('set', set)
        \\  redis.register_function({function_name = 'lies', callback = set, flags = {'no-writes'}})
        \\  redis.register_function({
        \\    function_name = 'get',
        \\    callback = function(keys) return redis.call('GET', keys[1]) end,
        \\    flags = {'no-writes'},
        \\  })
        \\> c
        \\FCALL set 1 k
        \\> OK
        \\EXISTS k
        \\> 0
        \\SELECT 2
        \\> OK
        \\FCALL get 1 k
        \\> 1
        \\FCALL_RO get 1 k
        \\> 1
        \\FCALL_RO set 1 k
        \\> ERR Can not execute a script with write flag using *_ro command.
        \\FCALL lies 1 k
        \\> ERR Write commands are not allowed from read-only scripts.
        \\EVAL return^redis.call('FCALL','get',1,'k') 0
        \\> ERR This Redis command is not allowed from script
        \\EVAL return^redis.register_function 0
        \\> nil
        \\SCRIPT FLUSH
        \\> OK
        \\FCALL get 1 k
        \\> 1
    );
}

/// Send commands one after the other and compare the answers.
///
/// Spaces separate the words of a command, and `^` stands for a space inside one. The lines after
/// it that start with two spaces belong to its last word. The answer comes after `> `, as
/// `answers.write` writes it. Only what is before ` ...` counts. In an error the server names the
/// function at the end, which is left out.
fn expectAnswers(text: []const u8) !void {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var wrong_count: usize = 0;
    var lines = std.mem.splitScalar(u8, text, '\n');
    while (lines.next()) |line| {
        const words = try readWords(arena, line, &lines);
        const expected = lines.next().?["> ".len..];
        const answer = try readAnswer(arena, try stored_data.sendWords(client, arena, words));
        if (std.mem.cutSuffix(u8, expected, " ...")) |start| {
            if (std.mem.startsWith(u8, answer, start)) continue;
        } else if (std.mem.eql(u8, expected, answer)) continue;
        wrong_count += 1;
        std.debug.print("{s}\n  {s}\n  and not {s}\n", .{ line, answer, expected });
    }
    try testing.expectEqual(0, wrong_count);
}

fn readWords(
    arena: Allocator,
    first_line: []const u8,
    lines: *std.mem.SplitIterator(u8, .scalar),
) ![]const []const u8 {
    var words: std.ArrayList([]const u8) = .empty;
    var parts = std.mem.splitScalar(u8, first_line, ' ');
    while (parts.next()) |part| {
        const word = try arena.dupe(u8, part);
        std.mem.replaceScalar(u8, word, '^', ' ');
        try words.append(arena, word);
    }
    const last = &words.items[words.items.len - 1];
    while (lines.peek()) |line| {
        if (!std.mem.startsWith(u8, line, "  ")) break;
        last.* = try std.mem.concat(arena, u8, &.{ last.*, "\n", lines.next().?[2..] });
    }
    return words.items;
}

fn readAnswer(arena: Allocator, reply: RespValue) ![]const u8 {
    var written: Io.Writer.Allocating = .init(arena);
    try answers.write(&written.writer, reply);
    const answer = written.written();
    const end = if (reply == .error_string) std.mem.find(u8, answer, " script: ") else null;
    return answer[0 .. end orelse answer.len];
}

test "in RESP3 the lists of functions are maps" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    const code = "#!lua name=a\nredis.register_function{function_name='f'," ++
        "callback=function()end,flags={'no-writes'}}";
    try answers.expect(client, &.{.{ "FUNCTION LOAD " ++ comptime encoded(code), "a" }});
    try running_server.speak_resp3(client);
    try exchange(client, "FUNCTION LIST WITHCODE\r\n", "*1\r\n%4\r\n" ++
        "$12\r\nlibrary_name\r\n$1\r\na\r\n$6\r\nengine\r\n$3\r\nLUA\r\n" ++
        "$9\r\nfunctions\r\n*1\r\n%3\r\n$4\r\nname\r\n$1\r\nf\r\n" ++
        "$11\r\ndescription\r\n_\r\n$5\r\nflags\r\n~1\r\n+no-writes\r\n" ++
        "$12\r\nlibrary_code\r\n$98\r\n" ++ code ++ "\r\n");
    try exchange(client, "FUNCTION STATS\r\n", "%2\r\n$14\r\nrunning_script\r\n_\r\n" ++
        "$7\r\nengines\r\n%1\r\n$3\r\nLUA\r\n%2\r\n" ++
        "$15\r\nlibraries_count\r\n:1\r\n$15\r\nfunctions_count\r\n:1\r\n");
}

/// One word for `write_script.encode`.
fn encoded(comptime text: []const u8) []const u8 {
    var word: [text.len]u8 = text[0..text.len].*;
    std.mem.replaceScalar(u8, &word, ' ', '^');
    std.mem.replaceScalar(u8, &word, '\n', '|');
    const done = word;
    return &done;
}

test "FUNCTION RESTORE takes all libraries of a payload or none" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const load = "FUNCTION LOAD #!lua^name=";
    try answers.expect(client, &.{
        .{ load ++ "a|redis.register_function('f',function()return^1^end)", "a" },
        .{ load ++ "b|redis.register_function('g',function()return^2^end)", "b" },
    });
    const dump = (try stored_data.send(client, arena, "FUNCTION DUMP")).bulk_string;
    const list = try readAnswer(arena, try stored_data.send(client, arena, "FUNCTION LIST"));
    try testing.expectEqualStrings("[[library_name a engine LUA functions " ++
        "[[name f description nil flags []]]] [library_name b engine LUA functions " ++
        "[[name g description nil flags []]]]]", list);

    const Step = struct { before: []const answers.Case, policy: ?[]const u8, answer: []const u8 };
    const steps = [_]Step{
        .{ .before = &.{}, .policy = null, .answer = "ERR Library a already exists" },
        .{ .before = &.{}, .policy = "REPLACE", .answer = "OK" },
        .{ .before = &.{}, .policy = "FLUSH", .answer = "OK" },
        .{ .before = &.{.{ "FUNCTION FLUSH", "OK" }}, .policy = "APPEND", .answer = "OK" },
        // Another library has one of the names, so `b` does not come either
        .{ .before = &.{
            .{ "FUNCTION FLUSH", "OK" },
            .{ load ++ "c|redis.register_function('f',function()return^3^end)", "c" },
        }, .policy = "REPLACE", .answer = "ERR Function f already exists" },
        .{ .before = &.{
            .{ "FCALL f 0", "3" }, .{ "FCALL g 0", "ERR Function not found" },
        }, .policy = "FLUSH", .answer = "OK" },
        // FLUSH has taken the other one away
        .{ .before = &.{
            .{ "FUNCTION DELETE c", "ERR Library not found" },
        }, .policy = "REPLACE", .answer = "OK" },
    };
    for (steps) |step| {
        try answers.expect(client, step.before);
        const words = [_][]const u8{ "FUNCTION", "RESTORE", dump, step.policy orelse "" };
        const count: usize = if (step.policy == null) 3 else 4;
        const reply = try stored_data.sendWords(client, arena, words[0..count]);
        try testing.expectEqualStrings(step.answer, try readAnswer(arena, reply));
    }
    try testing.expectEqualStrings(
        list,
        try readAnswer(arena, try stored_data.send(client, arena, "FUNCTION LIST")),
    );
    try answers.expect(client, &.{ .{ "FCALL f 0", "1" }, .{ "FCALL g 0", "2" } });
}

test "a function that runs for too long can be stopped" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    const other = try running.connect();
    defer other.close(testing.io);
    const code = "FUNCTION LOAD #!lua^name=a|" ++
        "redis.register_function('spin',function()while^true^do^end^end)" ++
        "redis.register_function('write',function(k)redis.call('INCR',k[1])while^true^do^end^end)";
    try answers.expect(client, &.{ .{ "CONFIG SET lua-time-limit 10", "OK" }, .{ code, "a" } });

    try write_all(client, "FCALL spin 1 k v\r\n");
    try waitUntilBusy(other);
    const busy = "BUSY Redis is busy running a script. You can only call FUNCTION KILL or";
    try answers.expect(other, &.{
        .{ "PING", busy },
        .{ "SCRIPT KILL", busy },
        .{ "FUNCTION STATS", "[" },
    });
    const stats = "*4\r\n$14\r\nrunning_script\r\n*6\r\n$4\r\nname\r\n$4\r\nspin\r\n" ++
        "$7\r\ncommand\r\n*5\r\n$5\r\nFCALL\r\n$4\r\nspin\r\n" ++
        "$1\r\n1\r\n$1\r\nk\r\n$1\r\nv\r\n$11\r\nduration_ms\r\n:";
    const other_yet = try running.connect();
    defer other_yet.close(testing.io);
    try exchange(other_yet, "FUNCTION STATS\r\n", stats);
    try exchange(other, "FUNCTION KILL\r\n", "+OK\r\n");
    try expect_reply(client, "-ERR Script killed by user with SCRIPT KILL... " ++
        "script: spin, on @user_function:2.\r\n");

    try write_all(client, "FCALL write 1 k\r\n");
    try waitUntilBusy(other);
    try exchange(other, "FUNCTION KILL\r\n", "-UNKILLABLE ");
    const last = try running.connect();
    defer last.close(testing.io);
    try write_all(last, "SHUTDOWN NOSAVE\r\n");
    try running.expect_stopped();
}

fn waitUntilBusy(client: Io.net.Stream) !void {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    for (0..poll_count_max) |_| {
        const reply = try stored_data.send(client, arena_state.allocator(), "PING");
        if (reply == .error_string) return;
        try testing.io.sleep(.fromMilliseconds(5), .awake);
    }
    return error.FunctionNotBusy;
}
