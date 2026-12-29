//! The commands for bits in strings, with what Redis answers.

const std = @import("std");
const testing = std.testing;
const answers = @import("answers.zig");
const running_server = @import("running_server.zig");

const Running = running_server.Running;

const bad_offset = "ERR bit offset is not an integer or out of range";
const syntax_error = "ERR syntax error";
const wrong_type = "WRONGTYPE Operation against a key holding the wrong kind of value";

fn expectAnswers(cases: []const answers.Case) !void {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try answers.expect(client, cases);
}

test "single bits" {
    try expectAnswers(&.{
        .{ "SETBIT k 7 1", "0" },
        .{ "SETBIT k 7 1", "1" },
        .{ "SETBIT k 1 1", "0" },
        .{ "GET k", "A" },
        .{ "SETBIT k 23 0", "0" },
        .{ "STRLEN k", "3" },
        .{ "GETBIT k 1", "1" },
        .{ "GETBIT k 2", "0" },
        .{ "GETBIT k 100", "0" },
        .{ "GETBIT none 0", "0" },
        .{ "GETBIT k -1", bad_offset },
        .{ "GETBIT k 4294967295", "0" },
        .{ "GETBIT k 4294967296", bad_offset },
        .{ "SETBIT k 4294967296 1", bad_offset },
        .{ "SETBIT k 0 2", "ERR bit is not an integer or out of range" },
        .{ "RPUSH l a", "1" },
        .{ "SETBIT l 0 1", wrong_type },
        .{ "GETBIT l 0", wrong_type },
    });
}

test "BITCOUNT and BITPOS look at a range of bytes or bits" {
    try expectAnswers(&.{
        .{ "SET k foobar", "OK" },
        .{ "BITCOUNT k", "26" },
        .{ "BITCOUNT k 0 0", "4" },
        .{ "BITCOUNT k 1 1 BYTE", "6" },
        .{ "BITCOUNT k 5 30 BIT", "17" },
        .{ "BITCOUNT k -2 -1", "7" },
        .{ "BITCOUNT k 3 2", "0" },
        .{ "BITCOUNT k -99 -100", "0" },
        .{ "BITCOUNT k -1 -2 x", "0" },
        .{ "BITCOUNT k 1 x x", "ERR value is not an integer or out of range" },
        .{ "BITCOUNT k x 1 BIT x", "ERR syntax error" },
        .{ "BITCOUNT none", "0" },
        .{ "BITCOUNT k 0", syntax_error },
        .{ "BITCOUNT k 0 1 WORD", syntax_error },
        .{ "BITPOS k 1", "1" },
        .{ "BITPOS k 0", "0" },
        .{ "BITPOS k 1 2 -1 BIT", "2" },
        .{ "BITPOS k 1 -1 -3", "-1" },
        .{ "BITPOS k 1 x 1 BIT x", syntax_error },
        .{ "SETBIT ones 0 1", "0" },
        .{ "BITFIELD ones SET u16 0 65535", "[32768]" },
        // All bits are 0 behind the end, unless the command says where to stop
        .{ "BITPOS ones 0", "16" },
        .{ "BITPOS ones 0 1", "16" },
        .{ "BITPOS ones 0 0 -1", "-1" },
        .{ "BITPOS ones 0 5", "-1" },
        .{ "BITPOS none 0", "0" },
        .{ "BITPOS none 1", "-1" },
        .{ "BITPOS k 2", "ERR The bit argument must be 1 or 0." },
        .{ "RPUSH l a", "1" },
        .{ "BITCOUNT l", wrong_type },
        .{ "BITPOS l 1", wrong_type },
    });
}

test "BITOP goes on with zeros where a string is shorter" {
    try expectAnswers(&.{
        .{ "MSET a abc b AB", "OK" },
        .{ "BITOP AND d a b", "3" },
        .{ "BITFIELD d GET u24 0", "[4276736]" },
        .{ "BITOP OR d a b", "3" },
        .{ "GET d", "abc" },
        .{ "BITOP XOR d a b none", "3" },
        .{ "GET d", "  c" },
        .{ "BITOP NOT d a", "3" },
        .{ "BITOP NOT d d", "3" },
        .{ "GET d", "abc" },
        .{ "BITOP NOT d a b", "ERR BITOP NOT must be called with a single source key." },
        .{ "BITOP NAND d a b", syntax_error },
        .{ "RPUSH l a", "1" },
        .{ "BITOP OR d a l", wrong_type },
        .{ "GET d", "abc" },
        // Nothing to store
        .{ "BITOP OR d none", "0" },
        .{ "EXISTS d", "0" },
        .{ "EXPIRE a 100", "1" },
        .{ "BITOP OR a b", "2" },
        .{ "TTL a", "-1" },
    });
}

test "BITFIELD reads and writes numbers of any width" {
    const bad_type = "ERR Invalid bitfield type. Use something like i16 u8.";
    try expectAnswers(&.{
        .{ "BITFIELD k SET u8 0 200 GET i8 0 GET u4 0", "[0 -56 12]" },
        .{ "BITFIELD k INCRBY u8 0 100", "[44]" },
        .{ "BITFIELD k OVERFLOW SAT INCRBY u8 0 250 INCRBY u8 0 -300", "[255 0]" },
        .{ "BITFIELD k OVERFLOW FAIL INCRBY u8 0 -1 OVERFLOW WRAP INCRBY u8 0 -1", "[nil 255]" },
        .{ "BITFIELD k SET i8 #1 100 INCRBY i8 #1 100 GET u8 8", "[0 -56 200]" },
        .{ "BITFIELD k OVERFLOW SAT INCRBY i8 #1 -100", "[-128]" },
        .{ "BITFIELD k OVERFLOW FAIL SET i4 0 8 SET u4 0 -1 SET u4 0 1", "[nil nil 15]" },
        .{ "BITFIELD k SET i64 0 -9223372036854775808 INCRBY i64 0 -1", "[" },
        .{ "GETBIT k 63", "1" },
        .{ "BITFIELD k GET i64 0 GET u63 1", "[9223372036854775807 9223372036854775807]" },
        .{ "BITFIELD k GET u8 1000", "[0]" },
        .{ "STRLEN k", "8" },
        .{ "BITFIELD k", "[]" },
        .{ "BITFIELD_RO k GET u1 0 GET u2 0", "[0 1]" },
        .{ "BITFIELD_RO k SET u1 0 1", "ERR BITFIELD_RO only supports the GET subcommand" },
        .{ "BITFIELD none GET u8 0", "[0]" },
        .{ "EXISTS none", "0" },
        .{ "BITFIELD k GET u64 0", bad_type },
        .{ "BITFIELD k GET i65 0", bad_type },
        .{ "BITFIELD k GET u0 0", bad_type },
        .{ "BITFIELD k GET x8 0", bad_type },
        .{ "BITFIELD k GET u8 -1", bad_offset },
        .{ "BITFIELD k GET u8 #536870912", bad_offset },
        .{ "BITFIELD k SET u8 0 x", "ERR value is not an integer or out of range" },
        .{ "BITFIELD k OVERFLOW LESS SET u8 0 1", "ERR Invalid OVERFLOW type specified" },
        .{ "BITFIELD k SET u8 0", syntax_error },
        .{ "RPUSH l a", "1" },
        .{ "BITFIELD l GET u8 0", wrong_type },
        .{ "BITFIELD l SET u8 0 1", wrong_type },
    });
}
