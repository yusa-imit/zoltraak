//! What a server says about its commands, and about words that are none.

const std = @import("std");
const testing = std.testing;
const answers = @import("answers.zig");
const running_server = @import("running_server.zig");
const stored_data = @import("stored_data.zig");

const Running = running_server.Running;
const exchange = running_server.exchange;

fn expectAnswers(cases: []const answers.Case) !void {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try answers.expect(client, cases);
}

test "a command that cannot run says why" {
    try expectAnswers(&.{
        .{ "NOPE", "ERR unknown command 'NOPE', with args beginning with: " },
        .{ "nope a b", "ERR unknown command 'nope', with args beginning with: 'a' 'b' " },
        .{ "GET", "ERR wrong number of arguments for 'get' command" },
        .{ "GET a b", "ERR wrong number of arguments for 'get' command" },
        .{ "lpush l", "ERR wrong number of arguments for 'lpush' command" },
        .{ "MSET a", "ERR wrong number of arguments for 'mset' command" },
        // Only a server of a group answers for a Sentinel
        .{ "SENTINEL MASTERS", "ERR unknown command 'SENTINEL', with args beginning with: 'MASTERS' " },
        .{ "sentinel", "ERR unknown command 'sentinel', with args beginning with: " },
    });
}

test "a block with a command that cannot run is not executed" {
    const refused = "EXECABORT Transaction discarded because of previous errors.";
    try expectAnswers(&.{
        .{ "MULTI", "OK" },
        .{ "SET k v", "QUEUED" },
        .{ "NOPE", "ERR unknown command" },
        .{ "EXEC", refused },
        .{ "EXISTS k", "0" },
        .{ "MULTI", "OK" },
        .{ "GET", "ERR wrong number of arguments for 'get' command" },
        .{ "SET k v", "QUEUED" },
        .{ "EXEC", refused },
        .{ "EXISTS k", "0" },
        // The next block starts anew
        .{ "MULTI", "OK" },
        .{ "SET k v", "QUEUED" },
        .{ "EXEC", "[OK]" },
        // A command that fails when it runs does not undo the others
        .{ "MULTI", "OK" },
        .{ "LPUSH k a", "QUEUED" },
        .{ "SET k w", "QUEUED" },
        .{ "EXEC", "[" },
        .{ "GET k", "w" },
    });
}

test "COMMAND knows the keys of a command" {
    const no_keys = "ERR The command has no key arguments";
    try expectAnswers(&.{
        .{ "COMMAND GETKEYS SET k v", "[k]" },
        .{ "COMMAND GETKEYS MSET a 1 b 2", "[a b]" },
        .{ "COMMAND GETKEYS LMPOP 2 a b LEFT", "[a b]" },
        .{ "COMMAND GETKEYS ZUNIONSTORE d 2 a b", "[d a b]" },
        .{ "COMMAND GETKEYS SORT k STORE d", "[k d]" },
        .{ "COMMAND GETKEYS XREAD STREAMS a b 0 0", "[a b]" },
        .{ "COMMAND GETKEYS PING x", no_keys },
        .{ "COMMAND GETKEYS NOPE k", "ERR Invalid command specified" },
        .{ "COMMAND GETKEYS SET k", "ERR Invalid number of arguments specified for command" },
        .{ "COMMAND GETKEYSANDFLAGS LMOVE a b LEFT LEFT", "[[a [RW access delete]] [b [RW insert]]]" },
        .{ "COMMAND INFO nope", "[nil]" },
    });
}

test "a server without a cluster does not pretend to change one, and is all of it for clients" {
    const refusal = "ERR This instance has cluster support disabled";
    try expectAnswers(&.{
        .{ "CLUSTER MEET 127.0.0.1 7001", refusal },
        .{ "CLUSTER ADDSLOTS 1", refusal },
        .{ "cluster delslotsrange 1 2", refusal },
        .{ "CLUSTER RESET", refusal },
        .{ "CLUSTER FAILOVER FORCE", refusal },
        .{ "CLUSTER MEET 127.0.0.1", "ERR wrong number of arguments for 'cluster|meet' command" },
        .{ "CLUSTER KEYSLOT k", refusal },
        .{ "CLUSTER HELP", refusal },
        .{ "READONLY", "OK" },
        .{ "READWRITE", "OK" },
        .{ "ASKING", "OK" },
        .{ "CLUSTER LINKS", "[]" },
        .{ "CLUSTER REPLICAS nobody", "ERR Unknown node nobody" },
        .{ "CLUSTER INFO", "cluster_enabled:0\r\ncluster_state:ok\r\ncluster_slots_assigned:16384\r\n" },
    });
}

test "a server without a cluster has every slot, at the address where the client has found it" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const port = running.port;
    const id = (try stored_data.send(client, arena, "CLUSTER MYID")).bulk_string;
    try testing.expectEqual(40, id.len);
    const expected = [_][2][]const u8{
        .{ "CLUSTER SLOTS", try std.fmt.allocPrint(arena, "[[0 16383 [127.0.0.1 {d} {s} []]]]", .{
            port, id,
        }) },
        .{ "CLUSTER NODES", try std.fmt.allocPrint(arena, "{s} 127.0.0.1:{d}@{d} myself,master - " ++
            "0 0 1 connected 0-16383\n", .{ id, port, std.math.add(u16, port, 10_000) catch 0 }) },
        .{ "CLUSTER SHARDS", try std.fmt.allocPrint(arena, "[[slots [0 16383] nodes [[id {s} port " ++
            "{d} ip 127.0.0.1 endpoint 127.0.0.1 role master replication-offset 0 health " ++
            "online]]]]", .{ id, port }) },
        .{ try std.mem.concat(arena, u8, &.{ "CLUSTER REPLICAS ", id }), "[]" },
    };
    for (expected) |case| {
        var text: std.Io.Writer.Allocating = .init(arena);
        try answers.write(&text.writer, try stored_data.send(client, arena, case[0]));
        try testing.expectEqualStrings(case[1], text.written());
    }
    const shard = (try stored_data.send(client, arena, "CLUSTER MYSHARDID")).bulk_string;
    try testing.expectEqual(40, shard.len);
    try testing.expect(!std.mem.eql(u8, id, shard));
}

test "COMMAND LIST has subcommands too, and says what is wrong with a filter" {
    try expectAnswers(&.{
        .{ "COMMAND LIST FILTERBY PATTERN xread*", "[xread xreadgroup]" },
        .{ "COMMAND LIST FILTERBY PATTERN scr*", "[script script|debug script|exists " ++
            "script|flush script|help script|kill script|load]" },
        .{ "COMMAND LIST FILTERBY PATTERN CONFIG?G*", "[config|get]" },
        .{ "command list filterby pattern [a-c]onfig?g*", "[config|get]" },
        .{ "COMMAND LIST FILTERBY ACLCAT nope", "[]" },
        .{ "COMMAND LIST FILTERBY MODULE none", "[]" },
        .{ "COMMAND LIST FILTERBY NOPE none", "ERR syntax error" },
        .{ "COMMAND LIST FILTERBY PATTERN", "ERR syntax error" },
        .{ "COMMAND LIST FILTERBY PATTERN a b", "ERR syntax error" },
        .{ "COMMAND LIST FILTERBY", "ERR syntax error" },
        .{ "COMMAND LIST x", "ERR syntax error" },
    });
}

test "COMMAND INFO marks sets for a client that speaks RESP3" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    const start = "*1\r\n*10\r\n$3\r\nget\r\n:2\r\n";
    const keys = ":1\r\n:1\r\n:1\r\n";
    const flags = "2\r\n+readonly\r\n+fast\r\n";
    const categories = "3\r\n+@read\r\n+@string\r\n+@fast\r\n";
    const empty = "*0\r\n*0\r\n*0\r\n";
    const old = start ++ "*" ++ flags ++ keys ++ "*" ++ categories ++ empty;
    try exchange(client, "COMMAND INFO get\r\n", old);
    try running_server.speak_resp3(client);
    const new = start ++ "~" ++ flags ++ keys ++ "~" ++ categories ++ empty;
    try exchange(client, "COMMAND INFO get\r\n", new);
}

test "the README lists the commands of the server" {
    var names: std.StringArrayHashMapUnmanaged(void) = .empty;
    defer names.deinit(testing.allocator);
    defer for (names.keys()) |name| testing.allocator.free(name);
    try readCommands(&names);
    try testing.expect(names.count() > 300);

    const readme = @embedFile("readme");
    const start = std.mem.find(u8, readme, "\n## Commands\n").? + 1;
    const end = std.mem.findPos(u8, readme, start, "\n## ").?;
    var parts = std.mem.splitScalar(u8, readme[start..end], '`');
    while (parts.next()) |_| {
        const listed = parts.next() orelse break;
        var buffer: [32]u8 = undefined;
        const name = names.fetchSwapRemove(std.ascii.lowerString(&buffer, listed)) orelse {
            std.log.err("no command, or listed twice: {s}", .{listed});
            return error.TestUnexpectedResult;
        };
        testing.allocator.free(name.key);
    }
    for (names.keys()) |name| std.log.err("not in the README: {s}", .{name});
    try testing.expectEqual(0, names.count());
}

/// The names that COMMAND LIST gives. The caller frees them.
fn readCommands(names: *std.StringArrayHashMapUnmanaged(void)) !void {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try running_server.write_all(client, "COMMAND LIST\r\nPING ready\r\n");
    var buffer: [256]u8 = undefined;
    var reader = client.reader(testing.io, &buffer);
    while (true) {
        const line = try reader.interface.takeDelimiterInclusive('\n');
        const name = std.mem.trimEnd(u8, line, "\r\n");
        if (std.mem.eql(u8, name, "ready")) return;
        if (name[0] == '*' or name[0] == '$') continue;
        if (std.mem.findScalar(u8, name, '|') != null) continue; // A subcommand
        const copy = try testing.allocator.dupe(u8, name);
        errdefer testing.allocator.free(copy);
        try names.put(testing.allocator, copy, {});
    }
}
