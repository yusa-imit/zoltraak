//! The commands for keys of any type, with what Redis answers.

const std = @import("std");
const testing = std.testing;
const answers = @import("answers.zig");
const running_server = @import("running_server.zig");
const stored_data = @import("stored_data.zig");

const Running = running_server.Running;

const wrong_type = "WRONGTYPE Operation against a key holding the wrong kind of value";
const same_object = "ERR source and destination objects are the same";
const no_integer = "ERR value is not an integer or out of range";
const no_database = "ERR DB index is out of range";

fn expectAnswers(cases: []const answers.Case) !void {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try answers.expect(client, cases);
}

test "keys are found, counted and removed" {
    try expectAnswers(&.{
        .{ "MSET s 1 t 2 empty ", "OK" },
        .{ "RPUSH l a b", "2" },
        .{ "SADD set a", "1" },
        .{ "HSET h f 1", "1" },
        .{ "ZADD z 1 a", "1" },
        .{ "XADD x 1-1 a b", "1-1" },
        .{ "PFADD p a", "1" },
        .{ "TYPE s", "string" },
        .{ "TYPE l", "list" },
        .{ "TYPE set", "set" },
        .{ "TYPE h", "hash" },
        .{ "TYPE z", "zset" },
        .{ "TYPE x", "stream" },
        .{ "TYPE p", "string" },
        .{ "TYPE none", "none" },
        .{ "EXISTS s l s none empty", "4" },
        .{ "TOUCH s l s none", "3" },
        .{ "DBSIZE", "9" },
        .{ "DEL s s none l", "2" },
        .{ "UNLINK set none h z set", "3" },
        .{ "UNLINK none", "0" },
        .{ "DEL none", "0" },
        .{ "DBSIZE", "4" },
        .{ "FLUSHDB now", "ERR syntax error" },
        .{ "FLUSHDB SYNC ASYNC", "ERR syntax error" },
        .{ "FLUSHALL SYNC", "OK" },
        .{ "DBSIZE", "0" },
        .{ "RANDOMKEY", "nil" },
        .{ "SET only 1", "OK" },
        .{ "RANDOMKEY", "only" },
        .{ "FLUSHDB async", "OK" },
        .{ "EXISTS only", "0" },
        .{ "DEL", "ERR wrong number of arguments for 'del' command" },
    });
}

test "KEYS finds what a pattern stands for" {
    try expectAnswers(&.{
        .{ "KEYS *", "[]" },
        .{ "SET hello 1", "OK" },
        .{ "KEYS h?llo", "[hello]" },
        .{ "KEYS h*o", "[hello]" },
        .{ "KEYS *l*l*", "[hello]" },
        .{ "KEYS *l*l*l*", "[]" },
        .{ "KEYS h[ae]llo", "[hello]" },
        .{ "KEYS h[a-f]llo", "[hello]" },
        .{ "KEYS h[f-a]llo", "[hello]" },
        .{ "KEYS hell", "[]" },
        .{ "KEYS hello?", "[]" },
        .{ "KEYS Hello", "[]" },
        .{ "KEYS hello**", "[hello]" },
        .{ "KEYS h[e", "[]" },
        .{ "KEYS hell[o", "[hello]" },
        .{ "RENAME hello h*llo", "OK" },
        .{ "KEYS h\\*llo", "[h*llo]" },
        .{ "KEYS h\\ello", "[]" },
        .{ "KEYS h[*]llo", "[h*llo]" },
        .{ "KEYS a b", "ERR wrong number of arguments for 'keys' command" },
    });
}

test "a key gets another name with its value and its expiry" {
    try expectAnswers(&.{
        .{ "RENAME none a", "ERR no such key" },
        .{ "RENAMENX none a", "ERR no such key" },
        .{ "RENAME none none", "ERR no such key" },
        .{ "RPUSH l a b", "2" },
        .{ "EXPIRE l 100", "1" },
        .{ "SET s 1 EX 500", "OK" },
        .{ "RENAME l l", "OK" },
        .{ "RENAMENX l l", "0" },
        .{ "RENAMENX l s", "0" },
        .{ "RENAME l s", "OK" },
        .{ "LRANGE s 0 -1", "[a b]" },
        .{ "TTL s", "100" },
        .{ "EXISTS l", "0" },
        .{ "RENAMENX s l", "1" },
        .{ "SET s 1 EX 500", "OK" },
        .{ "PERSIST l", "1" },
        .{ "RENAME l s", "OK" },
        .{ "TTL s", "-1" },
        .{ "DBSIZE", "1" },
    });
}

test "a key goes to another database" {
    try expectAnswers(&.{
        .{ "HSET h a 1 b 2", "2" },
        .{ "EXPIRE h 100", "1" },
        .{ "MOVE h 0", same_object },
        .{ "MOVE h 16", no_database },
        .{ "MOVE h -1", no_database },
        .{ "MOVE h 9223372036854775807", "ERR value is out of range, value must between -2" },
        .{ "MOVE h one", no_integer },
        .{ "MOVE none 1", "0" },
        .{ "MOVE h 1", "1" },
        .{ "EXISTS h", "0" },
        .{ "SET h 1", "OK" },
        .{ "MOVE h 1", "0" },
        .{ "GET h", "1" },
        .{ "SELECT 1", "OK" },
        .{ "HGET h b", "2" },
        .{ "TTL h", "100" },
        .{ "DBSIZE", "1" },
        .{ "FLUSHDB", "OK" },
        .{ "DBSIZE", "0" },
        .{ "SET t 1", "OK" },
        .{ "SELECT 0", "OK" },
        .{ "GET h", "1" },
        .{ "FLUSHALL", "OK" },
        .{ "DBSIZE", "0" },
        .{ "SELECT 1", "OK" },
        .{ "DBSIZE", "0" },
    });
}

test "a copy is on its own" {
    try expectAnswers(&.{
        .{ "COPY none a", "0" },
        .{ "COPY none none", same_object },
        .{ "RPUSH l a b", "2" },
        .{ "EXPIRE l 100", "1" },
        .{ "COPY l l", same_object },
        .{ "COPY l l DB 0", same_object },
        .{ "COPY l m", "1" },
        .{ "TTL m", "100" },
        .{ "RPUSH m c", "3" },
        .{ "LRANGE l 0 -1", "[a b]" },
        .{ "COPY l m", "0" },
        .{ "LLEN m", "3" },
        .{ "COPY l m REPLACE", "1" },
        .{ "LLEN m", "2" },
        .{ "COPY l l DB 1", "1" },
        .{ "COPY l l DB 1", "0" },
        .{ "COPY l l REPLACE DB 1", "1" },
        .{ "COPY l n DB 16", no_database },
        .{ "COPY l n DB x", no_integer },
        .{ "COPY l n DB", "ERR syntax error" },
        .{ "COPY l n OVER", "ERR syntax error" },
        .{ "SELECT 1", "OK" },
        .{ "LRANGE l 0 -1", "[a b]" },
        .{ "TTL l", "100" },
        .{ "XADD x 1-1 a b", "1-1" },
        .{ "XADD x 2-1 c d", "2-1" },
        .{ "XGROUP CREATE x g 0", "OK" },
        .{ "XREADGROUP GROUP g reader COUNT 1 STREAMS x >", "[[x [[1-1 [a b]]]]]" },
        .{ "COPY x y", "1" },
        .{ "XPENDING y g", "[1 1-1 1-1 [[reader 1]]]" },
        .{ "XREADGROUP GROUP g other STREAMS y >", "[[y [[2-1 [c d]]]]]" },
        .{ "XPENDING x g", "[1 1-1 1-1 [[reader 1]]]" },
        .{ "XADD y 2-1 e f", "ERR The ID specified in XADD is equal or smaller" },
    });
}

test "a key expires at the time that it was given" {
    try expectAnswers(&.{
        .{ "TTL none", "-2" },
        .{ "PTTL none", "-2" },
        .{ "EXPIRETIME none", "-2" },
        .{ "PEXPIRETIME none", "-2" },
        .{ "EXPIRE none 100", "0" },
        .{ "PERSIST none", "0" },
        .{ "SET s 1", "OK" },
        .{ "TTL s", "-1" },
        .{ "PEXPIRETIME s", "-1" },
        .{ "PERSIST s", "0" },
        .{ "EXPIRE s 100", "1" },
        .{ "TTL s", "100" },
        .{ "PEXPIRE s 1600", "1" },
        .{ "TTL s", "2" },
        .{ "EXPIREAT s 33177117420", "1" },
        .{ "EXPIRETIME s", "33177117420" },
        .{ "PEXPIRETIME s", "33177117420000" },
        .{ "PEXPIREAT s 33177117420499", "1" },
        .{ "EXPIRETIME s", "33177117420" },
        .{ "PEXPIREAT s 33177117420500", "1" },
        .{ "EXPIRETIME s", "33177117421" },
        .{ "PERSIST s", "1" },
        .{ "TTL s", "-1" },
        .{ "EXPIRE s 0", "1" },
        .{ "EXISTS s", "0" },
        .{ "SET s 1", "OK" },
        .{ "PEXPIREAT s 1", "1" },
        .{ "EXISTS s", "0" },
        .{ "SET s 1", "OK" },
        .{ "EXPIRE s -1", "1" },
        .{ "EXISTS s", "0" },
        .{ "SET s 1", "OK" },
        .{ "EXPIRE s x", no_integer },
        .{ "EXPIRE s 9223372036854775807", "ERR invalid expire time in 'expire' command" },
        .{ "PEXPIRE s 9223372036854775807", "ERR invalid expire time in 'pexpire' command" },
        .{ "EXPIREAT s 9223372036854775807", "ERR invalid expire time in 'expireat' command" },
        .{ "PEXPIREAT s 9223372036854775807", "1" },
        .{ "PEXPIRETIME s", "9223372036854775807" },
    });
}

test "a new expiry may depend on the old one" {
    try expectAnswers(&.{
        .{ "SET s 1", "OK" },
        .{ "EXPIRE s 100 XX", "0" },
        .{ "EXPIRE s 100 GT", "0" },
        .{ "EXPIRE s 100 NX", "1" },
        .{ "EXPIRE s 200 NX", "0" },
        .{ "EXPIRE s 50 GT", "0" },
        .{ "EXPIRE s 200 LT", "0" },
        .{ "EXPIRE s 200 XX GT", "1" },
        .{ "TTL s", "200" },
        .{ "EXPIRE s 50 LT XX", "1" },
        .{ "TTL s", "50" },
        .{ "PERSIST s", "1" },
        .{ "EXPIRE s 50 LT XX", "0" },
        .{ "EXPIRE s 50 LT", "1" },
        .{ "EXPIRE s 0 GT", "0" },
        .{ "EXPIRE s 0 LT", "1" },
        .{ "EXISTS s", "0" },
        .{ "EXPIRE none x XX NX", "ERR NX and XX, GT or LT options at the same time are not" },
        .{ "EXPIRE none 1 NX GT", "ERR NX and XX, GT or LT options at the same time are not" },
        .{ "EXPIRE none 1 GT LT", "ERR GT and LT options at the same time are not compatible" },
        .{ "EXPIRE none 1 SOON", "ERR Unsupported option SOON" },
        .{ "EXPIRE none", "ERR wrong number of arguments for 'expire' command" },
    });
}

test "OBJECT tells how a value is kept" {
    try expectAnswers(&.{
        .{ "OBJECT ENCODING none", "nil" },
        .{ "SET s 12", "OK" },
        .{ "OBJECT ENCODING s", "int" },
        .{ "SET s 012", "OK" },
        .{ "object encoding s", "embstr" },
        .{ "SET s 123456789012345678901234567890123456789012345", "OK" },
        .{ "OBJECT ENCODING s", "raw" },
        .{ "SADD set 1 2", "2" },
        .{ "OBJECT ENCODING set", "intset" },
        .{ "HSET h a b", "1" },
        .{ "OBJECT ENCODING h", "listpack" },
        .{ "ZADD z 1 a", "1" },
        .{ "OBJECT ENCODING z", "listpack" },
        .{ "CONFIG SET hash-max-listpack-value 3", "OK" },
        .{ "HSET h abcd e", "1" },
        .{ "OBJECT ENCODING h", "hashtable" },
        .{ "CONFIG SET zset-max-listpack-entries 1", "OK" },
        .{ "ZADD z 2 b", "1" },
        .{ "OBJECT ENCODING z", "skiplist" },
        .{ "OBJECT REFCOUNT s", "1" },
        .{ "OBJECT REFCOUNT none", "nil" },
        .{ "OBJECT IDLETIME s", "0" },
        .{ "OBJECT IDLETIME none", "nil" },
        .{ "OBJECT FREQ none", "nil" },
        .{ "OBJECT FREQ s", "ERR An LFU maxmemory policy is not selected" },
        .{ "CONFIG SET maxmemory-policy allkeys-lfu", "OK" },
        .{ "OBJECT IDLETIME s", "ERR An LFU maxmemory policy is selected" },
        .{ "OBJECT ENCODING", "ERR wrong number of arguments for 'object|encoding' command" },
        .{ "OBJECT SIZE s", "ERR unknown subcommand 'SIZE'. Try OBJECT HELP." },
    });
}

test "a list is one listpack up to the size in the settings" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    try running.allowDebug();
    const client = try running.connect();
    defer client.close(testing.io);
    // As Redis does since version 7.2
    const word: [100]u8 = @splat('a');
    try answers.expect(client, &.{
        .{ "RPUSH l a b c", "3" },
        .{ "OBJECT ENCODING l", "listpack" },
        .{ "CONFIG SET list-max-listpack-size 2", "OK" },
        .{ "OBJECT ENCODING l", "quicklist" },
        .{ "CONFIG SET list-max-listpack-size 3", "OK" },
        .{ "OBJECT ENCODING l", "listpack" },
        // 4 KiB, and 8 of them
        .{ "CONFIG SET list-max-listpack-size -1", "OK" },
        .{ "RPUSH l " ++ word, "4" },
        .{ "OBJECT ENCODING l", "listpack" },
    });
    for (0..40) |index| {
        const count = try std.fmt.allocPrint(testing.allocator, "{d}", .{index + 5});
        defer testing.allocator.free(count);
        try answers.expect(client, &.{.{ "RPUSH l " ++ word, count }});
    }
    try answers.expect(client, &.{
        .{ "OBJECT ENCODING l", "quicklist" },
        .{ "CONFIG SET list-max-listpack-size -2", "OK" },
        .{ "OBJECT ENCODING l", "listpack" },
        .{ "DEBUG QUICKLIST-PACKED-THRESHOLD 99", "OK" },
        .{ "OBJECT ENCODING l", "quicklist" },
        // The names of these settings in older versions
        .{ "HSET h a 1 b 2", "2" },
        .{ "CONFIG SET hash-max-ziplist-entries 1", "OK" },
        .{ "OBJECT ENCODING h", "hashtable" },
        .{ "ZADD z 1 a 2 b", "2" },
        .{ "CONFIG SET zset-max-ziplist-entries 1", "OK" },
        .{ "OBJECT ENCODING z", "skiplist" },
    });
}

test "RESTORE checks its words before it takes a value" {
    try expectAnswers(&.{
        .{ "SET s 1", "OK" },
        .{ "RESTORE s 0 x", "BUSYKEY Target key name already exists." },
        .{ "RESTORE s x x", "BUSYKEY Target key name already exists." },
        .{ "RESTORE a x x", no_integer },
        .{ "RESTORE a -1 x", "ERR Invalid TTL value, must be >= 0" },
        .{ "RESTORE a 0 x", "ERR DUMP payload version or checksum are wrong" },
        .{ "RESTORE a 0 x OVER", "ERR syntax error" },
        .{ "RESTORE a 0 x IDLETIME -1", "ERR Invalid IDLETIME value, must be >= 0" },
        .{ "RESTORE a 0 x FREQ 256", "ERR Invalid FREQ value, must be >= 0 and <= 255" },
        .{ "RESTORE a 0 x FREQ x", no_integer },
        .{ "RESTORE a 0 x FREQ", "ERR syntax error" },
        .{ "DUMP none", "nil" },
        .{ "GET s", "1" },
        .{ "EXISTS a", "0" },
    });
}
