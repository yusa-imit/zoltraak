//! What a server answers, byte for byte, and that nothing of it stays in memory.

const std = @import("std");
const testing = std.testing;
const running_server = @import("running_server.zig");

const Running = running_server.Running;
const exchange = running_server.exchange;
const write_all = running_server.write_all;

test "a command that hands out what it removes keeps no copy of it" {
    // The server uses the testing allocator, which finds what is left
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try exchange(client, "RPUSH l a b c d e f g\r\n", ":7\r\n");
    try exchange(client, "LPOP l\r\nLPOP l 2\r\n", "$1\r\na\r\n*2\r\n$1\r\nb\r\n$1\r\nc\r\n");
    try exchange(client, "RPOP l\r\nRPOP l 2\r\n", "$1\r\ng\r\n*2\r\n$1\r\nf\r\n$1\r\ne\r\n");
    try exchange(client, "BLPOP l 1\r\nEXISTS l\r\n", "*2\r\n$1\r\nl\r\n$1\r\nd\r\n:0\r\n");
    try exchange(client, "SET s v\r\nGETEX s\r\nGETDEL s\r\n", "+OK\r\n$1\r\nv\r\n$1\r\nv\r\n");
    const eval = "EVAL 'return 1' 0\r\n";
    try exchange(client, eval ++ eval, ":1\r\n:1\r\n");

    // The score came from memory that was free again
    try exchange(client, "ZADD z 1.5 one 2 two\r\n", ":2\r\n");
    try exchange(client, "BZPOPMIN z 1\r\n", "*3\r\n$1\r\nz\r\n$3\r\none\r\n$3\r\n1.5\r\n");
    try exchange(client, "BZPOPMAX z 1\r\n", "*3\r\n$1\r\nz\r\n$3\r\ntwo\r\n$1\r\n2\r\n");
}

test "a client that speaks RESP3 gets its null" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try exchange(client, "GET none\r\n", "$-1\r\n");

    // The reply to HELLO is long and not what this is about
    try write_all(client, "HELLO 3\r\nPING ready\r\n");
    var buffer: [256]u8 = undefined;
    var reader = client.reader(testing.io, &buffer);
    while (!std.mem.eql(u8, try reader.interface.takeDelimiterInclusive('\n'), "ready\r\n")) {}
    try exchange(client, "GET none\r\n", "_\r\n");
    try exchange(client, "SET k v\r\nMGET k none\r\n", "+OK\r\n*2\r\n$1\r\nv\r\n_\r\n");
    try exchange(client, "MULTI\r\nGET none\r\nEXEC\r\n", "+OK\r\n+QUEUED\r\n*1\r\n_\r\n");
}
