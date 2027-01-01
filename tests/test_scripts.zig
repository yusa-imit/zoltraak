//! What scripts do, compared with redis-server 7.0.15, and what others get while one runs.

const std = @import("std");
const testing = std.testing;
const answers = @import("answers.zig");
const running_server = @import("running_server.zig");
const stored_data = @import("stored_data.zig");
const zoltraak = @import("zoltraak");

const Io = std.Io;
const Running = running_server.Running;
const exchange = running_server.exchange;
const expect_reply = running_server.expect_reply;
const write_all = running_server.write_all;

/// How often to ask whether a script has run for too long already, once in 5 ms.
const poll_count_max = 2000;

test "results of a script become replies as in Redis" {
    try expectAnswers(
        \\return 3.99
        \\> 3
        \\return -3.99
        \\> -3
        \\return 1e300
        \\> -9223372036854775808
        \\return 'text'
        \\> text
        \\return true
        \\> 1
        \\return false
        \\> nil
        \\return nil
        \\> nil
        \\return {}
        \\> []
        \\return {1, 2.9, 'x', {3, 'y'}, true, false}
        \\> [1 2 x [3 y] 1 nil]
        \\return {1, nil, 3}
        \\> [1]
        \\return {1, a=2}
        \\> [1]
        \\return {ok='fine'}
        \\> fine
        \\return {err='BAD thing'}
        \\> BAD thing
        \\return {err='no code'}
        \\> no code
        \\return {1, {ok='in'}, {err='ERR in'}}
        \\> [1 in ERR in]
        \\return {double=3.5}
        \\> 3.5
        \\return {map={a=1}}
        \\> [a 1]
        \\return {set={a=true}}
        \\> [a]
        \\return {big_number='12'}
        \\> 12
        \\return {verbatim_string={string='text', format='txt'}}
        \\> text
        \\return function() end
        \\> nil
        \\return KEYS
        \\> [k:1 k:2]
        \\return ARGV
        \\> [a:1 a:2]
        \\return {#KEYS, KEYS[2], #ARGV, ARGV[1]}
        \\> [2 k:2 2 a:1]
        \\return
        \\> nil
        \\local x = 1
        \\> nil
    );
}

test "replies of commands become values as in Redis" {
    try expectAnswers(
        \\return redis.call('SET', 'a', '1')
        \\> OK
        \\return redis.call('SET', 'a', '1').ok
        \\> OK
        \\return type(redis.call('GET', 'none'))
        \\> boolean
        \\return redis.call('GET', 'none') == false
        \\> 1
        \\return type(redis.call('SET', 'a', '2', 'NX'))
        \\> boolean
        \\return redis.call('INCR', 'a') + 1
        \\> 3
        \\return redis.call('GET', 'a') .. '!'
        \\> 2!
        \\return redis.call('MGET', 'a', 'none', 'a')
        \\> [2 nil 2]
        \\return {redis.call('GET', 'none')}
        \\> [nil]
        \\return redis.call('HGETALL', 'none')
        \\> []
        \\redis.call('SADD', 'sorted', 'c', 'a', 'b') return redis.call('SORT', 'sorted', 'BY', 'x')
        \\> [a b c]
        \\return redis.call('SORT', 'sorted', 'BY', 'x', 'DESC')
        \\> [c b a]
        \\return redis.call('RPUSH', KEYS[1], unpack(ARGV))
        \\> 2
        \\return redis.call('LRANGE', KEYS[1], 0, -1)
        \\> [a:1 a:2]
        \\return redis.call('ZADD', 'z', 1.5, 'm')
        \\> 1
        \\return redis.call('ZSCORE', 'z', 'm')
        \\> 1.5
        \\redis.call('SET', 'n', 1.5) return redis.call('GET', 'n')
        \\> 1.5
        \\redis.call('SET', 'n', 10) return redis.call('GET', 'n')
        \\> 10
        \\redis.call('SET', 'n', 2^53) return redis.call('GET', 'n')
        \\> 9007199254740992
        \\redis.setresp(3) return redis.call('HSET', 'h', 'f', 'v')
        \\> 1
        \\redis.setresp(3) return redis.call('HGETALL', 'h').map.f
        \\> v
        \\redis.setresp(3) return redis.call('ZSCORE', 'z', 'm').double * 2
        \\> 3
        \\redis.setresp(3) return type(redis.call('GET', 'none'))
        \\> nil
        \\redis.call('SADD', 's', 'x') redis.setresp(3) return redis.call('SMEMBERS', 's').set.x
        \\> 1
        \\return type(redis.call('GET', 'none'))
        \\> boolean
        \\redis.setresp(4)
        \\> ERR RESP version must be 2 or 3.
    );
}

test "a command that fails ends the script, unless it is called with pcall" {
    try expectAnswers(
        \\return redis.call('INCR', KEYS[1], 'x')
        \\> ERR Wrong number of args calling Redis command from script
        \\return redis.call('nothing')
        \\> ERR Unknown Redis command called from script
        \\return redis.call('GET', {})
        \\> ERR Lua redis lib command arguments must be strings or integers
        \\return redis.call()
        \\> ERR Please specify at least one argument for this redis lib call
        \\redis.call('RPUSH', 'l', 'x') redis.call('INCR', 'l') return 1
        \\> WRONGTYPE Operation against a key holding the wrong kind of value
        \\return redis.call('EXISTS', 'l')
        \\> 1
        \\return redis.pcall('INCR', 'l')
        \\> WRONGTYPE Operation against a key holding the wrong kind of value
        \\return redis.pcall('INCR', 'l').err
        \\> WRONGTYPE Operation against a key holding the wrong kind of value
        \\return redis.pcall('nothing').err
        \\> ERR Unknown Redis command called from script
        \\local good, err = pcall(redis.call, 'INCR', 'l') return {tostring(good), err}
        \\> [false WRONGTYPE Operation against a key holding the wrong kind of value]
        \\local good, err = pcall(error, 'x') return {tostring(good), err}
        \\> [false x]
        \\local _, err = pcall(error, {err='A b'}) return err
        \\> A b
        \\error('text')
        \\> ERR user_script:1: text
        \\error({err='MY error'})
        \\> MY error
        \\local x = nil + 1
        \\> ERR user_script:1: attempt to perform arithmetic on a nil value
        \\return nothing
        \\> ERR user_script:1: Script attempted to access nonexistent global variable 'nothing'
        \\nothing = 1
        \\> ERR user_script:1: Attempt to modify a readonly table
        \\return redis.error_reply('text')
        \\> ERR text
        \\return redis.error_reply('CODE text')
        \\> CODE text
        \\return redis.error_reply('-CODE text')
        \\> CODE text
        \\return redis.status_reply('fine')
        \\> fine
        \\return redis.error_reply(1, 2)
        \\> ERR wrong number or type of arguments
    );
}

test "commands that make no sense in a script are refused" {
    try expectAnswers(
        \\return redis.call('MULTI')
        \\> ERR This Redis command is not allowed from script
        \\return redis.call('SUBSCRIBE', 'x')
        \\> ERR This Redis command is not allowed from script
        \\return redis.call('EVAL', 'return 1', 0)
        \\> ERR This Redis command is not allowed from script
        \\return redis.call('SCRIPT', 'FLUSH')
        \\> ERR This Redis command is not allowed from script
        \\return redis.call('CONFIG', 'GET', 'maxmemory')
        \\> ERR This Redis command is not allowed from script
        \\return redis.call('XREAD', 'BLOCK', 1, 'STREAMS', 'x', '0')
        \\> ERR XREAD command is not allowed with BLOCK option from scripts
        \\return redis.call('XREAD', 'COUNT', 1, 'STREAMS', 'x', '0')
        \\> nil
        \\return redis.call('BLPOP', 'none', 0)
        \\> ERR This Redis command is not allowed from script
        \\return redis.call('AUTH', 'x')
        \\> ERR This Redis command is not allowed from script
    );
}

test "a script cannot change what the next one sees" {
    try expectAnswers(
        \\redis.call = nil
        \\> ERR user_script:1: Attempt to modify a readonly table
        \\redis.extra = 1
        \\> ERR user_script:1: Attempt to modify a readonly table
        \\string.upper = string.lower
        \\> ERR user_script:1: Attempt to modify a readonly table
        \\rawset(redis, 'call', 1)
        \\> ERR Attempt to modify a readonly table
        \\setmetatable(redis, {})
        \\> ERR Attempt to modify a readonly table
        \\getmetatable('').__index = 1
        \\> ERR user_script:1: Attempt to modify a readonly table
        \\_G.x = 1
        \\> ERR user_script:1: Attempt to modify a readonly table
        \\setmetatable(_G, {})
        \\> ERR Attempt to modify a readonly table
        \\table.insert(KEYS, 'x') return #KEYS
        \\> 3
        \\return #KEYS
        \\> 2
        \\table.insert(redis, 'x') table.insert(bit, 'y') return redis[1] .. bit[1]
        \\> xy
        \\return tostring(redis[1]) .. tostring(bit[1])
        \\> nilnil
        \\cjson.encode_number_precision(3) cjson.encode_sparse_array(true, 5, 6) return 1
        \\> 1
        \\return {cjson.encode_number_precision(), select(2, cjson.encode_sparse_array())}
        \\> [14 2 10]
        \\KEYS = {'x'} return KEYS
        \\> ERR user_script:1: Attempt to modify a readonly table
        \\return KEYS
        \\> [k:1 k:2]
        \\rawset(_G, 'x', 1)
        \\> ERR Attempt to modify a readonly table
        \\return type(rawget(_G, 'redis'))
        \\> table
        \\return io
        \\> ERR user_script:1: Script attempted to access nonexistent global variable 'io'
        \\return os
        \\> ERR user_script:1: Script attempted to access nonexistent global variable 'os'
        \\return debug
        \\> ERR user_script:1: Script attempted to access nonexistent global variable 'debug'
        \\return print
        \\> ERR user_script:1: Script attempted to access nonexistent global variable 'print'
        \\return dofile
        \\> ERR user_script:1: Script attempted to access nonexistent global variable 'dofile'
        \\return loadfile
        \\> ERR user_script:1: Script attempted to access nonexistent global variable 'loadfile'
        \\return {type(string.dump), type(load), type(loadstring), type(collectgarbage)}
        \\> [function function function function]
        \\return loadstring('return 1 + 1')()
        \\> 2
        \\return tostring(loadstring('x x'))
        \\> nil
        \\return {_VERSION, redis.LOG_WARNING, redis.REPL_ALL}
        \\> [Lua 5.1 3 3]
        \\return redis.sha1hex('')
        \\> da39a3ee5e6b4b0d3255bfef95601890afd80709
        \\return redis.sha1hex('abc')
        \\> a9993e364706816aba3e25717850c26c9cd0d89d
        \\redis.log(redis.LOG_DEBUG, 'text') return 1
        \\> 1
        \\redis.log('text')
        \\> ERR redis.log() requires two arguments or more.
        \\math.randomseed(7) return {math.random(1000), math.random(5, 9), math.random(1000)}
        \\> [267 8 266]
    );
}

test "cjson reads and writes as in Redis" {
    try expectAnswers(
        \\return cjson.encode({1, 2, nil, 4})
        \\> [1,2,null,4]
        \\return cjson.encode({a={b={1, {}}}})
        \\> {"a":{"b":[1,{}]}}
        \\cjson.encode({[1]=1, [11]=1})
        \\> ERR user_script:1: Cannot serialise table: excessively sparse array
        \\return cjson.encode({[1.5]=true})
        \\> {"1.5":true}
        \\return cjson.encode(1e15)
        \\> 1e+15
        \\return cjson.encode(1/3)
        \\> 0.33333333333333
        \\return cjson.encode('\0\31"/\\\127')
        \\> "\u0000\u001f\"\/\\\u007f"
        \\return cjson.encode({cjson.null})
        \\> [null]
        \\cjson.encode(1/0)
        \\> ERR user_script:1: Cannot serialise number: must not be NaN or Inf
        \\cjson.encode(type)
        \\> ERR user_script:1: Cannot serialise function: type not supported
        \\cjson.encode(1, 2)
        \\> ERR user_script:1: bad argument #1 to 'encode' (expected 1 argument)
        \\return cjson.decode('[1, [2, "x"], true, false]')
        \\> [1 [2 x] 1 nil]
        \\return cjson.decode('{"a": {"b": ["deep"]}}').a.b
        \\> [deep]
        \\return cjson.decode('[null]')[1] == cjson.null
        \\> 1
        \\return cjson.decode('"\\u20ac\\ud83d\\ude00\\n"') == '\226\130\172\240\159\152\128\n'
        \\> 1
        \\cjson.decode('[1,]')
        \\> ERR user_script:1: Expected value but found T_ARR_END at character 4
        \\cjson.decode('{a:1}')
        \\> ERR user_script:1: Expected object key string but found invalid token at character 2
        \\cjson.decode('[1] x')
        \\> ERR user_script:1: Expected the end but found invalid token at character 5
        \\cjson.decode('"abc')
        \\> ERR user_script:1: Expected value but found unexpected end of string at character 5
        \\cjson.decode('')
        \\> ERR user_script:1: Expected value but found T_END at character 1
        \\cjson.decode(('['):rep(1001))
        \\> ERR user_script:1: Found too many nested data structures (1001) at character 1001
        \\cjson.encode_number_precision(3) return cjson.encode(1/3)
        \\> 0.333
        \\cjson.encode_max_depth(2) cjson.encode({{{}}})
        \\> ERR user_script:1: Cannot serialise, excessive nesting (3)
        \\cjson.encode_invalid_numbers(true) return cjson.encode(1/0)
        \\> inf
        \\return cjson.encode_sparse_array(true, 1, 2)
        \\> 1
    );
}

test "cmsgpack, struct and bit read and write as in Redis" {
    try expectAnswers(
        \\return cmsgpack.unpack(cmsgpack.pack({1, -1, 1.5, 'x', true, {2}}))
        \\> [1 -1 1 x 1 [2]]
        \\return redis.sha1hex(cmsgpack.pack(0, 128, 65536, 2^32, 2^53, 0.1, true, false, nil))
        \\> 6161945a27203cc8e4077f3cb08b4ab1a2fc2e19
        \\return redis.sha1hex(cmsgpack.pack(-1, -33, -129, -2^15 - 1, -2^31 - 1, -2^53, -0.5))
        \\> 94f9770aacca4e82b7c928c73613551db6e76a79
        \\return redis.sha1hex(cmsgpack.pack(('a'):rep(40), ('b'):rep(300), {1, {2}}, {x='y'}, {}))
        \\> 171432db54bb6fcb86e11918eec04e914cb40cf4
        \\cmsgpack.pack()
        \\> ERR user_script:1: bad argument #0 to 'pack' (MessagePack pack needs input.)
        \\cmsgpack.unpack('\147\1')
        \\> ERR user_script:1: Missing bytes in input.
        \\cmsgpack.unpack('\193')
        \\> ERR user_script:1: Bad data format in input.
        \\return {cmsgpack.unpack('\1\2\3')}
        \\> [1 2 3]
        \\return {cmsgpack.unpack_one('\1\2\3', 1)}
        \\> [2 2]
        \\return {cmsgpack.unpack_limit('\1\2\3', 1, 1)}
        \\> [2 2]
        \\return {struct.unpack('>Hi4<i2s', struct.pack('>Hi4<i2s', 65535, -7, 258, 'x'))}
        \\> [65535 -7 258 x 11]
        \\return struct.pack('>I2', 16706)
        \\> AB
        \\return struct.pack('!4bi', 1, 2) == '\1\0\0\0\2\0\0\0'
        \\> 1
        \\return {struct.unpack('Bc0', '\3abcd')}
        \\> [abc 5]
        \\return {struct.size('>i4d'), struct.size('!8bd')}
        \\> [12 16]
        \\struct.pack('i33', 1)
        \\> ERR user_script:1: integral size 33 is larger than limit of 32
        \\struct.pack('c3', 'ab')
        \\> ERR user_script:1: bad argument #3 to 'pack' (string too short)
        \\struct.unpack('i4', 'abc')
        \\> ERR user_script:1: bad argument #2 to 'unpack' (data string too short)
        \\struct.pack('y', 1)
        \\> ERR user_script:1: bad argument #1 to 'pack' (invalid format option 'y')
        \\return {bit.band(255, 15), bit.bor(1, 6), bit.bxor(5, 1), bit.bnot(0)}
        \\> [15 7 4 -1]
        \\return {bit.lshift(1, 4), bit.rshift(-1, 28), bit.arshift(-16, 2), bit.rol(1, 31)}
        \\> [16 15 -4 -2147483648]
        \\return {bit.tohex(255), bit.bswap(1), bit.tobit(2^32 + 5)}
        \\> [000000ff 16777216 5]
    );
}

/// Run scripts one after the other, each with the keys `k:1` and `k:2` and the arguments `a:1`
/// and `a:2`. After each comes a line with `> ` and the answer, as `answers.write` writes it. In
/// an error the server names the script at the end, which is left out.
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
    while (lines.next()) |script| {
        const expected = lines.next().?["> ".len..];
        const words = [_][]const u8{ "EVAL", script, "2", "k:1", "k:2", "a:1", "a:2" };
        const reply = try stored_data.sendWords(client, arena, &words);
        var written: Io.Writer.Allocating = .init(arena);
        try answers.write(&written.writer, reply);
        var answer: []const u8 = written.written();
        if (reply == .failure) {
            answer = answer[0 .. std.mem.find(u8, answer, " script: ") orelse answer.len];
        }
        if (std.mem.eql(u8, expected, answer)) continue;
        wrong_count += 1;
        std.debug.print("{s}\n  {s}\n  and not {s}\n", .{ script, answer, expected });
    }
    try testing.expectEqual(0, wrong_count);
}

test "what scripts leave behind is freed, also if they have stopped that" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    // Each time 50 KB and more
    const request = "EVAL \"collectgarbage('stop') for i = 1, 1000 do local t = {i} end " ++
        "return collectgarbage('count') < 20000 and 1 or 0\" 0\r\n";
    for (0..1000) |_| try exchange(client, request, ":1\r\n");
}

test "scripts are kept by their digest" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    const one = "e0e1f9fabfc9d4800c877a703b823ac0578ff8db";
    const fails = "ERR Error compiling script (new function): user_script:1: ";
    try answers.expect(client, &.{
        .{ "EVALSHA " ++ one ++ " 0", "NOSCRIPT No matching script. Please use EVAL." },
        .{ "EVAL return^1 0", "1" },
        .{ "EVALSHA " ++ one ++ " 0", "1" },
        .{ "EVALSHA E0E1F9FABFC9D4800C877A703B823AC0578FF8DB 0", "1" },
        .{ "EVALSHA_RO " ++ one ++ " 0", "1" },
        .{ "SCRIPT EXISTS " ++ one ++ " none", "[1 0]" },
        .{ "SCRIPT FLUSH", "OK" },
        .{ "SCRIPT EXISTS " ++ one, "[0]" },
        .{ "SCRIPT LOAD return^1", one },
        .{ "SCRIPT EXISTS " ++ one, "[1]" },
        .{ "SCRIPT FLUSH SYNC", "OK" },
        .{ "SCRIPT FLUSH ASYNC", "OK" },
        .{ "SCRIPT FLUSH NEVER", "ERR SCRIPT FLUSH only support SYNC|ASYNC option" },
        .{ "SCRIPT LOAD x^x", fails },
        .{ "EVAL x^x 0", fails },
        .{ "EVAL return^1", "ERR wrong number of arguments for 'eval' command" },
        .{ "EVAL return^1 x", "ERR value is not an integer or out of range" },
        .{ "EVAL return^1 -1", "ERR Number of keys can't be negative" },
        .{ "EVAL return^1 2 k", "ERR Number of keys can't be greater than number of args" },
        .{ "SCRIPT KILL", "NOTBUSY No scripts in execution right now." },
        .{ "SCRIPT KILL now", "ERR wrong number of arguments for 'script|kill' command" },
        .{ "SCRIPT LOAD", "ERR wrong number of arguments for 'script|load' command" },
        .{ "SCRIPT NONE", "ERR unknown subcommand 'NONE'. Try SCRIPT HELP." },
        .{ "SCRIPT DEBUG NO", "OK" },
    });
}

test "a script changes nothing if it says so or is called that way" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    const refused = "ERR Write commands are not allowed from read-only scripts.";
    try answers.expect(client, &.{
        .{ "EVAL_RO return^redis.call('GET','a') 0", "nil" },
        .{ "EVAL_RO return^redis.call('SET','a',1) 0", refused },
        .{ "EVAL_RO return^redis.pcall('SET','a',1) 0", refused },
        .{ "EVAL_RO return^redis.call('PUBLISH','a',1) 0", refused },
        .{ "EVAL #!lua^flags=no-writes|return^redis.call('SET','a',1) 0", refused },
        .{ "EVAL #!lua^flags=no-writes,allow-stale|return^redis.call('GET','a') 0", "nil" },
        .{ "EVAL #!lua|return^redis.call('SET','a',1) 0", "OK" },
        .{
            "EVAL_RO #!lua|return^1 0",
            "ERR Can not execute a script with write flag using *_ro command.",
        },
        .{ "EVAL #!lua^flags=none|return^1 0", "ERR Unexpected flag in script shebang: none" },
        .{ "EVAL #!lua^none=1|return^1 0", "ERR Unknown lua shebang option: none=1" },
        .{ "EVAL #!python|return^1 0", "ERR Unexpected engine in script shebang: #!python" },
        .{ "EVAL #!lua 0", "ERR Invalid script shebang" },
        // The first line counts in messages
        .{ "EVAL #!lua|error('text') 0", "ERR user_script:2: text script: " },
    });
}

test "a script selects a database for itself alone" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    const set = "redis.call('SET',KEYS[1],ARGV[1])";
    try answers.expect(client, &.{
        .{ "SELECT 2", "OK" },
        .{ "EVAL " ++ set ++ "redis.call('SELECT',5)" ++ set ++ " 1 k v", "nil" },
        .{ "EVAL redis.call('SELECT',9)redis.call('INCR',KEYS[1])redis.call('nothing') 1 n", "ERR" },
        .{ "MULTI", "OK" },
        .{ "EVAL redis.call('SELECT',7)" ++ set ++ " 1 k v", "QUEUED" },
        .{ "SET after v", "QUEUED" },
        .{ "EXEC", "[nil OK]" },
        .{ "KEYS *", "[" },
        .{ "MGET k after", "[v v]" },
        .{ "DBSIZE", "2" },
        .{ "SELECT 5", "OK" },
        .{ "KEYS *", "[k]" },
        .{ "SELECT 7", "OK" },
        .{ "KEYS *", "[k]" },
        .{ "SELECT 9", "OK" },
        .{ "GET n", "1" },
        .{ "SELECT 0", "OK" },
        .{ "DBSIZE", "0" },
    });
}

test "a client with RESP3 gets results that RESP2 does not have" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try running_server.speak_resp3(client);
    const cases = [_][2][]const u8{
        .{ "return {map={a=1}}", "%1\r\n$1\r\na\r\n:1\r\n" },
        .{ "return {set={a=true}}", "~1\r\n$1\r\na\r\n" },
        .{ "return {double=1.5}", ",1.5\r\n" },
        .{ "return {big_number='123'}", "(123\r\n" },
        .{ "return {verbatim_string={string='ab',format='txt'}}", "=6\r\ntxt:ab\r\n" },
        .{ "return nil", "_\r\n" },
        // As in RESP2, unless the script has said that it knows more
        .{ "return true", ":1\r\n" },
        .{ "redis.setresp(3) return true", "#t\r\n" },
        .{ "return redis.call('HSET','h','f',1)", ":1\r\n" },
        .{ "return redis.call('HGETALL','h')", "*2\r\n$1\r\nf\r\n$1\r\n1\r\n" },
        .{ "redis.setresp(3) return redis.call('HGETALL','h')", "%1\r\n$1\r\nf\r\n$1\r\n1\r\n" },
    };
    for (cases) |case| {
        const script, const reply = case;
        errdefer std.debug.print("{s}\n", .{script});
        var buffer: [256]u8 = undefined;
        try exchange(client, try std.fmt.bufPrint(&buffer, "EVAL \"{s}\" 0\r\n", .{script}), reply);
    }
}

test "a script that runs for too long can be stopped" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    const other = try running.connect();
    defer other.close(testing.io);
    try exchange(other, "CONFIG SET lua-time-limit 10\r\nMULTI\r\n", "+OK\r\n+OK\r\n");
    try exchange(other, "SET queued 1\r\n", "+QUEUED\r\n");

    const busy = "BUSY Redis is busy running a script. " ++
        "You can only call SCRIPT KILL or SHUTDOWN NOSAVE.\r\n";
    const scripts = [_][]const u8{
        "while true do end",
        "while true do redis.call('GET', 'x') end",
        // It cannot catch its end
        "while true do pcall(function() while true do end end) end",
        "while true do xpcall(function() while true do end end, function() return 1 end) end",
        "local function f() while true do end end while true do xpcall(f, f) end",
        "local f = coroutine.wrap(function() while true do end end) while true do pcall(f) end",
        "while true do pcall(redis.call, 'nothing') end",
    };
    for (scripts, 0..) |script, i| {
        errdefer std.debug.print("{s}\n", .{script});
        var buffer: [256]u8 = undefined;
        try write_all(client, try std.fmt.bufPrint(&buffer, "EVAL \"{s}\" 0\r\n", .{script}));
        const late = try connectWhileBusy(&running);
        defer late.close(testing.io);
        try exchange(late, "GET x\r\nPING\r\n", "-" ++ busy ++ "-" ++ busy);
        const refusal = "-EXECABORT Transaction discarded because of: " ++ busy;
        if (i == 0) try exchange(other, "EXEC\r\n", refusal);
        try exchange(late, "SCRIPT KILL\r\n", "+OK\r\n");
        const end = "-ERR Script killed by user with SCRIPT KILL... script: ";
        try expect_reply(client, end);
        try readLine(client);
        try exchange(client, "EXISTS queued\r\n", ":0\r\n");
    }
}

/// A new client that has seen that a script runs for too long.
fn connectWhileBusy(running: *Running) !Io.net.Stream {
    const client = try running.connect();
    errdefer client.close(testing.io);
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    for (0..poll_count_max) |_| {
        const reply = try stored_data.send(client, arena_state.allocator(), "PING");
        if (reply == .failure) return client;
        try testing.io.sleep(.fromMilliseconds(5), .awake);
    }
    return error.ScriptNotBusy;
}

fn readLine(client: Io.net.Stream) !void {
    var buffer: [256]u8 = undefined;
    var reader = client.reader(testing.io, &buffer);
    _ = try reader.interface.takeDelimiterInclusive('\n');
}

test "a script that has changed something ends by itself or with the server" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    const waiting = try running.connect();
    defer waiting.close(testing.io);
    try exchange(client, "CONFIG SET lua-time-limit 10\r\n", "+OK\r\n");
    try write_all(waiting, "BLPOP list 0\r\n");
    const write = "redis.call('RPUSH', 'list', 'a', 'b') ";
    try write_all(client, "EVAL \"" ++ write ++ "while true do end\" 0\r\n");
    const other = try connectWhileBusy(&running);
    defer other.close(testing.io);
    try exchange(other, "SCRIPT KILL\r\n", "-UNKILLABLE Sorry the script already executed ");
    try readLine(other);
    try exchange(other, "SHUTDOWN\r\n", "-BUSY Redis is busy running a script. ");
    try readLine(other);
    try write_all(other, "SHUTDOWN NOSAVE\r\n");
    try running.expect_stopped();
}
