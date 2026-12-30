//! Slots that move from one group of a cluster to another one (`src/cluster/migration.zig`), with
//! what clients see of it. What happens when servers die meanwhile is for `cluster_failures.zig`.

const std = @import("std");
const testing = std.testing;
const running_group = @import("running_group.zig");
const running_server = @import("running_server.zig");
const zoltraak = @import("zoltraak");

const Io = std.Io;
const RunningGroup = running_group.RunningGroup;
const ask = running_group.ask;
const exchange = running_server.exchange;
const expectSoon = running_group.expectSoon;
const expect_reply = running_server.expect_reply;
const write_all = running_server.write_all;

const gpa = testing.allocator;
const io = testing.io;

/// Two groups of a cluster, and a client of the server that leads each. The first group begins
/// with all slots.
const Pair = struct {
    groups: [2]RunningGroup,
    clients: [2]Io.net.Stream,
    ports: [2]u16,
    ids: [2][40]u8,

    fn start(self: *Pair, count: usize) !void {
        try self.groups[0].startInCluster(count);
        errdefer self.groups[0].deinit();
        try self.groups[1].startInCluster(count);
        errdefer self.groups[1].deinit();
        for (&self.groups, 0..) |*group, index| {
            const leading = try group.leader();
            self.ports[index] = leading.port;
            self.clients[index] = try leading.connect();
            self.ids[index] = try self.idOf(index);
        }
        try expectSoon(self.clients[0], "CLUSTER ADDSLOTSRANGE 0 16383\r\n", "+OK\r\n");
        var buffer: [64]u8 = undefined;
        const meet = try std.fmt.bufPrint(&buffer, "CLUSTER MEET 127.0.0.1 {d}\r\n", .{
            self.ports[1],
        });
        try exchange(self.clients[0], meet, "+OK\r\n");
    }

    fn deinit(self: *Pair) void {
        for (self.clients) |client| client.close(io);
        for (&self.groups) |*group| group.deinit();
    }

    fn idOf(self: *Pair, index: usize) ![40]u8 {
        var buffer: [128]u8 = undefined;
        for (0..running_group.poll_count_max) |_| {
            const reply = try ask(self.clients[index], "CLUSTER MYID\r\n", &buffer);
            if (std.mem.startsWith(u8, reply, "$40\r\n")) return reply[5..][0..40].*;
            try io.sleep(.fromMilliseconds(1), .awake);
        }
        return error.NeverSo;
    }

    /// Ask the first group, or the second one, to give these slots to the other.
    fn move(self: *Pair, from: usize, slots: []const u8) !void {
        var buffer: [256]u8 = undefined;
        const request = "CLUSTER MIGRATESLOTS SLOTSRANGE {s} NODE {s}\r\n";
        try exchange(
            self.clients[from],
            try std.fmt.bufPrint(&buffer, request, .{ slots, self.ids[1 - from] }),
            "+OK\r\n",
        );
    }

    fn awaitState(self: *Pair, from: usize, state: []const u8) !void {
        try expectSoonIn(self.clients[from], "CLUSTER GETSLOTMIGRATIONS\r\n", state);
    }

    /// Send a command to a group that has the slot of its key no more.
    fn expectMoved(self: *Pair, from: usize, request: []const u8, slot: u16) !void {
        var buffer: [64]u8 = undefined;
        const reply = "-MOVED {d} 127.0.0.1:{d}\r\n";
        try exchange(self.clients[from], request, try std.fmt.bufPrint(&buffer, reply, .{
            slot, self.ports[1 - from],
        }));
    }
};

const success = "$7\r\nsuccess\r\n";

fn expectSoonIn(client: Io.net.Stream, request: []const u8, part: []const u8) !void {
    var buffer: [4096]u8 = undefined;
    for (0..running_group.poll_count_max) |_| {
        if (std.mem.find(u8, try ask(client, request, &buffer), part) != null) return;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    std.debug.print("the last reply was {s}\n", .{try ask(client, request, &buffer)});
    return error.NeverSo;
}

test "moves: keys of every kind go with their slot" {
    var pair: Pair = undefined;
    try pair.start(1);
    defer pair.deinit();
    const from, const to = pair.clients;
    const long: [700_000]u8 = comptime @splat('v');
    try exchange(from, "SET {foo}s 1 EX 1000\r\nRPUSH {foo}l a b c\r\nHSET {foo}h a 1 b 2\r\n" ++
        "HEXPIRE {foo}h 1000 FIELDS 1 a\r\nSADD {foo}i 1 2 3\r\nZADD {foo}z 1.5 a\r\n" ++
        "XADD {foo}x 1-1 a b\r\nXGROUP CREATE {foo}x g 0\r\nPFADD {foo}p a b\r\n" ++
        "JSON.SET {foo}j $ [1,2]\r\nBF.ADD {foo}b a\r\nSET bar stays\r\n", "+OK\r\n:3\r\n:2\r\n" ++
        "*1\r\n:1\r\n:3\r\n:1\r\n$3\r\n1-1\r\n+OK\r\n:1\r\n+OK\r\n:1\r\n+OK\r\n");
    const set_long = "*3\r\n$3\r\nSET\r\n$9\r\n{foo}long\r\n$700000\r\n" ++ long ++ "\r\n";
    try exchange(from, set_long, "+OK\r\n");
    try exchange(from, "PEXPIREAT {foo}long 9999999999999\r\n", ":1\r\n");

    try pair.move(0, "12182 12182");
    try pair.awaitState(0, success);
    try pair.expectMoved(0, "GET foo\r\n", 12182);
    try exchange(from, "GET bar\r\n", "$5\r\nstays\r\n");
    try exchange(to, "GET {foo}s\r\nTTL {foo}s\r\n", "$1\r\n1\r\n:1000\r\n");
    try exchange(to, "LRANGE {foo}l 0 -1\r\nHTTL {foo}h FIELDS 2 a b\r\n", "*3\r\n$1\r\na\r\n" ++
        "$1\r\nb\r\n$1\r\nc\r\n*2\r\n:1000\r\n:-1\r\n");
    try exchange(to, "SCARD {foo}i\r\nZSCORE {foo}z a\r\nXLEN {foo}x\r\nPFCOUNT {foo}p\r\n" ++
        "JSON.GET {foo}j\r\nBF.EXISTS {foo}b a\r\n", ":3\r\n$3\r\n1.5\r\n:1\r\n:2\r\n" ++
        "$5\r\n[1,2]\r\n:1\r\n");
    try exchange(to, "XREADGROUP GROUP g c COUNT 1 STREAMS {foo}x >\r\n", "*1\r\n*2\r\n");
    try running_server.run_unread(to, "PING");
    try exchange(to, "PEXPIRETIME {foo}long\r\nGET {foo}long\r\n", ":9999999999999\r\n" ++
        "$700000\r\n" ++ long ++ "\r\n");
    try pair.expectMoved(1, "GET bar\r\n", 5061);
    // What the first group had is gone after a while
    try expectSoon(from, "DBSIZE\r\n", ":1\r\n");
}

test "moves: no change is lost while slots move, there and back" {
    var pair: Pair = undefined;
    try pair.start(1);
    defer pair.deinit();
    {
        var requests: Io.Writer.Allocating = .init(gpa);
        defer requests.deinit();
        for (0..20_000) |number| try requests.writer.print("SET k{d} 0\r\n", .{number});
        try write_all(pair.clients[0], requests.written());
        for (0..20_000) |_| try expect_reply(pair.clients[0], "+OK\r\n");
    }
    var writers: [4]Writer = undefined;
    var tasks: Io.Group = .init;
    defer tasks.cancel(io);
    var is_over: std.atomic.Value(bool) = .init(false);
    for (&writers, 0..) |*writer, number| {
        writer.* = .{ .pair = &pair, .number = number, .is_over = &is_over };
        try tasks.concurrent(io, Writer.run, .{writer});
    }
    for (0..3) |round| {
        try pair.move(round % 2, "4000 14000");
        try pair.awaitState(round % 2, success);
    }
    is_over.store(true, .monotonic);
    try tasks.await(io);
    var moved_count: u32 = 0;
    for (&writers) |*writer| {
        if (writer.failure) |err| return err;
        try testing.expect(writer.count > 0);
        moved_count += writer.moved_count;
    }
    try testing.expect(moved_count > 0);
    // No key is twice there
    var total: usize = 0;
    var buffer: [32]u8 = undefined;
    for (0..running_group.poll_count_max) |_| {
        total = 0;
        for (pair.clients) |client| {
            const reply = try ask(client, "DBSIZE\r\n", &buffer);
            total += try std.fmt.parseInt(usize, reply[1 .. reply.len - 2], 10);
        }
        if (total == 20_000) return;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    std.debug.print("there are {d} keys\n", .{total});
    return error.NeverSo;
}

/// A client that adds one to keys, and knows what each of them has to be.
const Writer = struct {
    pair: *Pair,
    number: usize,
    is_over: *std.atomic.Value(bool),
    count: u32 = 0,
    moved_count: u32 = 0,
    failure: ?anyerror = null,

    fn run(self: *Writer) Io.Cancelable!void {
        self.work() catch |err| {
            if (err == error.Canceled) return error.Canceled;
            self.failure = err;
        };
    }

    fn work(self: *Writer) !void {
        var clients: [2]Io.net.Stream = undefined;
        for (&clients, &self.pair.groups) |*client, *group| client.* = try group.servers[0].connect();
        defer for (clients) |client| client.close(io);
        const places = try gpa.alloc(u32, 5000);
        defer gpa.free(places);
        @memset(places, 0);
        var random_source: std.Random.DefaultPrng = .init(self.number);
        var asked: usize = 0;
        while (!self.is_over.load(.monotonic)) {
            const place = random_source.random().uintLessThan(usize, places.len);
            var request_buffer: [64]u8 = undefined;
            const request = try std.fmt.bufPrint(&request_buffer, "INCR k{d}\r\n", .{
                4 * place + self.number,
            });
            var buffer: [128]u8 = undefined;
            const reply = try self.askEither(&clients, &asked, request, &buffer);
            places[place] += 1;
            self.count += 1;
            const expected = try std.fmt.bufPrint(&request_buffer, ":{d}\r\n", .{places[place]});
            try testing.expectEqualStrings(expected, reply);
        }
        // That is also there in the end
        for (places, 0..) |count, place| {
            var request_buffer: [64]u8 = undefined;
            const key = 4 * place + self.number;
            const request = try std.fmt.bufPrint(&request_buffer, "INCRBY k{d} 0\r\n", .{key});
            var buffer: [128]u8 = undefined;
            const reply = try self.askEither(&clients, &asked, request, &buffer);
            const expected = try std.fmt.bufPrint(&request_buffer, ":{d}\r\n", .{count});
            try testing.expectEqualStrings(expected, reply);
        }
    }

    /// Ask the server that has answered last, or where it says that the key is.
    fn askEither(
        self: *Writer,
        clients: *const [2]Io.net.Stream,
        asked: *usize,
        request: []const u8,
        buffer: []u8,
    ) ![]const u8 {
        while (true) {
            const reply = try ask(clients[asked.*], request, buffer);
            if (!std.mem.startsWith(u8, reply, "-MOVED")) return reply;
            self.moved_count += 1;
            asked.* = 1 - asked.*;
        }
    }
};

test "moves: who waits for a key or listens to a shard channel learns that it has moved" {
    var pair: Pair = undefined;
    try pair.start(1);
    defer pair.deinit();
    const waiting = try pair.groups[0].servers[0].connect();
    defer waiting.close(io);
    const listening = try pair.groups[0].servers[0].connect();
    defer listening.close(io);
    try write_all(waiting, "BLPOP foo 0\r\n");
    try exchange(listening, "SSUBSCRIBE foo bar{x}\r\n", "-CROSSSLOT");
    try running_server.run_unread(listening, "PING");
    try exchange(listening, "SSUBSCRIBE foo\r\n", "*3\r\n$10\r\nssubscribe\r\n$3\r\nfoo\r\n:1\r\n");
    try pair.move(0, "12182 12182");
    var buffer: [64]u8 = undefined;
    const moved = try std.fmt.bufPrint(&buffer, "-MOVED 12182 127.0.0.1:{d}\r\n", .{pair.ports[1]});
    try expect_reply(waiting, moved);
    try expect_reply(listening, "*3\r\n$12\r\nsunsubscribe\r\n$3\r\nfoo\r\n:0\r\n");
    try pair.awaitState(0, success);
}

test "moves: three servers each, and the others have it too" {
    var pair: Pair = undefined;
    try pair.start(3);
    defer pair.deinit();
    try exchange(pair.clients[0], "MSET {foo}1 a {foo}2 b\r\n", "+OK\r\n");
    try pair.move(0, "8192 16383");
    try pair.awaitState(0, success);
    try exchange(pair.clients[1], "MGET {foo}1 {foo}2\r\n", "*2\r\n$1\r\na\r\n$1\r\nb\r\n");
    for (&pair.groups, [_][]const u8{ "", "$1\r\na\r\n" }) |*group, reply| {
        const other = try (try group.follower()).connect();
        defer other.close(io);
        try exchange(other, "READONLY\r\n", "+OK\r\n");
        if (reply.len > 0) {
            try expectSoon(other, "GET {foo}1\r\n", reply);
        } else {
            var buffer: [64]u8 = undefined;
            const moved = "-MOVED 12182 127.0.0.1:{d}\r\n";
            try expectSoon(other, "GET foo\r\n", try std.fmt.bufPrint(&buffer, moved, .{
                pair.ports[1],
            }));
            try expectSoon(other, "DBSIZE\r\n", ":0\r\n");
        }
    }
}

test "moves: what cannot move says why, and a move can be cancelled" {
    var pair: Pair = undefined;
    try pair.start(1);
    defer pair.deinit();
    const from, const to = pair.clients;
    var buffer: [256]u8 = undefined;
    const request = "CLUSTER MIGRATESLOTS SLOTSRANGE 0 10 NODE {s}\r\n";
    const other = try std.fmt.bufPrint(&buffer, request, .{pair.ids[1]});
    try expectSoon(to, other, "-ERR This group does not have all of these slots\r\n");
    const own = try std.fmt.bufPrint(&buffer, request, .{pair.ids[0]});
    try exchange(from, own, "-ERR That node is in this group, which has the slots already\r\n");
    try exchange(from, "CLUSTER MIGRATESLOTS SLOTSRANGE 0 10 NODE abc\r\n", "-ERR Unknown node " ++
        "abc\r\n");
    try exchange(from, "CLUSTER MIGRATESLOTS SLOTSRANGE 10 0 NODE abc\r\n", "-ERR start slot " ++
        "number 10 is greater than end slot number 0\r\n");
    try exchange(from, "CLUSTER GETSLOTMIGRATIONS\r\n", "*0\r\n");
    // Nobody answers there
    pair.groups[1].stopOne(0);
    try exchange(from, "SET {foo}1 a\r\n", "+OK\r\n");
    try pair.move(0, "8192 16383");
    try exchange(from, "CLUSTER MIGRATESLOTS SLOTSRANGE 0 10 NODE abc\r\n", "-ERR Unknown node " ++
        "abc\r\n");
    const again = try std.fmt.bufPrint(&buffer, request, .{pair.ids[1]});
    try exchange(from, again, "-ERR Slots are on their way already. CLUSTER GETSLOTMIGRATIONS " ++
        "says how far that is\r\n");
    try exchange(from, "CLUSTER CANCELSLOTMIGRATIONS\r\n", "+OK\r\n");
    try pair.awaitState(0, "$9\r\ncancelled\r\n");
    try exchange(from, "GET {foo}1\r\n", "$1\r\na\r\n");
}

/// A group of a cluster to which another one sends slots that is not there: the test says what that
/// one would say. `foo` is in slot 12182.
const Target = struct {
    group: RunningGroup,
    client: Io.net.Stream,
    own: [40]u8,

    const cluster_id = "00000000000000000000000000000000000000aa";
    const source = "0123456789abcdef0123456789abcdef01234567";
    const refused = "-ERR This group does not take these slots any more\r\n";

    fn start(self: *Target) !void {
        try self.group.startInCluster(1);
        errdefer self.group.deinit();
        self.client = try (try self.group.leader()).connect();
        var buffer: [128]u8 = undefined;
        try expectSoonIn(self.client, "CLUSTER MYSHARDID\r\n", "$40\r\n");
        self.own = (try ask(self.client, "CLUSTER MYSHARDID\r\n", &buffer))[5..][0..40].*;
        try self.hear(3, source, 1, "0-16383");
    }

    fn deinit(self: *Target) void {
        self.client.close(io);
        self.group.deinit();
    }

    fn facts(buffer: []u8, term: u64, owner: []const u8, epoch: u32, slots: []const u8) ![]u8 {
        return std.fmt.bufPrint(buffer, "cluster {s}\ngroup {s} 1 {d} 1 1 1=127.0.0.1:1@2\n" ++
            "slots {s} {d} {s}\n", .{ cluster_id, source, term, owner, epoch, slots });
    }

    /// Learn from the other group who has which slots.
    fn hear(self: *Target, term: u64, owner: []const u8, epoch: u32, slots: []const u8) !void {
        var buffer: [512]u8 = undefined;
        const text = try facts(&buffer, term, owner, epoch, slots);
        try self.send(&.{ "CLUSTER", "FACTS", "x", text });
        try running_server.run_unread(self.client, "PING");
    }

    fn send(self: *Target, words: []const []const u8) !void {
        var request: Io.Writer.Allocating = .init(gpa);
        defer request.deinit();
        try request.writer.print("*{d}\r\n", .{words.len});
        for (words) |word| try request.writer.print("${d}\r\n{s}\r\n", .{ word.len, word });
        try write_all(self.client, request.written());
    }

    fn expectBegin(self: *Target, term: u64, count: []const u8, reply: []const u8) !void {
        try self.sendBegin(term, count, &self.own);
        try expect_reply(self.client, reply);
    }

    fn sendBegin(self: *Target, term: u64, count: []const u8, to: []const u8) !void {
        var buffer: [512]u8 = undefined;
        var term_buffer: [20]u8 = undefined;
        const term_text = try std.fmt.bufPrint(&term_buffer, "{d}", .{term});
        const known = try facts(&buffer, term, source, 1, "0-16383");
        try self.send(&.{
            "CLUSTER", "IMPORT", "BEGIN", source, term_text, count, to, "12182", known,
        });
    }

    fn expectImport(
        self: *Target,
        step: []const u8,
        number: [2][]const u8,
        words: []const []const u8,
        reply: []const u8,
    ) !void {
        const start_words = [_][]const u8{
            "CLUSTER", "IMPORT", step, source, number[0], number[1],
        };
        const all = try std.mem.concat(gpa, []const u8, &.{ &start_words, words });
        defer gpa.free(all);
        try self.send(all);
        try expect_reply(self.client, reply);
    }
};

test "imports: nobody sees them until the slots are here, and FLUSHALL is not about them" {
    var target: Target = undefined;
    try target.start();
    defer target.deinit();
    const client = target.client;
    const value = try dumpOf(client);
    try expectBeginSoon(&target, 3, "1");
    try target.expectImport("KEYS", .{ "3", "1" }, &.{ "foo", "0", value.slice() }, "+OK\r\n");
    try exchange(client, "DBSIZE\r\nKEYS *\r\nGET foo\r\n", ":0\r\n*0\r\n-MOVED 12182 127.0.0.1:1\r\n");
    try exchange(client, "FLUSHALL\r\nFLUSHALL ASYNC\r\n", "+OK\r\n+OK\r\n");
    try exchange(client, "MULTI\r\nFLUSHALL\r\nEXEC\r\n", "+OK\r\n+QUEUED\r\n*1\r\n+OK\r\n");
    // They are in the log and in snapshots
    client.close(io);
    target.group.stopOne(0);
    try target.group.startOne(0, 1);
    target.client = try (try target.group.leader()).connect();
    try target.hear(3, &target.own, 2, "12182");
    try exchange(target.client, "GET foo\r\nDBSIZE\r\n", "$1\r\na\r\n:1\r\n");
    try target.expectImport("KEYS", .{ "3", "1" }, &.{ "foo", "0", "" }, Target.refused);
}

test "imports: what an old leader still sends is refused, and what it has sent is dropped" {
    var target: Target = undefined;
    try target.start();
    defer target.deinit();
    const value = try dumpOf(target.client);
    const words = [_][]const u8{ "{foo}1", "0", value.slice() };
    try target.expectImport("KEYS", .{ "3", "1" }, &words, Target.refused);
    // The slots would go to nobody then
    try target.sendBegin(3, "1", Target.source);
    try expect_reply(target.client, "-ERR The group with that ID is not here any more\r\n");
    try expectBeginSoon(&target, 3, "1");
    try target.expectImport("KEYS", .{ "3", "1" }, &words, "+OK\r\n");
    // It begins again, and the first try may still be on the way
    try target.expectBegin(3, "2", "+OK\r\n");
    try target.expectImport("KEYS", .{ "3", "1" }, &words, Target.refused);
    try target.expectBegin(3, "2", "-ERR These slots have begun to come again since\r\n");
    try target.expectImport("KEYS", .{ "3", "2" }, &.{ "{foo}2", "0", value.slice() }, "+OK\r\n");
    // Another server leads there, and has the slots still
    try target.hear(4, Target.source, 1, "0-16383");
    try target.expectImport("KEYS", .{ "3", "2" }, &words, Target.refused);
    try target.expectBegin(3, "3", "-ERR That server does not lead the group that has these " ++
        "slots\r\n");
    try target.expectBegin(4, "1", "+OK\r\n");
    try target.expectImport("KEYS", .{ "4", "1" }, &.{ "{foo}3", "0", value.slice() }, "+OK\r\n");
    try target.hear(4, &target.own, 2, "12182");
    try exchange(target.client, "EXISTS {foo}1 {foo}2 {foo}3\r\n", ":1\r\n");
    try exchange(target.client, "EXISTS {foo}3\r\n", ":1\r\n");
}

test "imports: a long value comes in parts, and what makes no sense is refused" {
    var target: Target = undefined;
    try target.start();
    defer target.deinit();
    const value = try dumpOf(target.client);
    const number = [_][]const u8{ "3", "1" };
    try expectBeginSoon(&target, 3, "1");
    const bytes = value.slice();
    const no_part = "-ERR The part before that is not here\r\n";
    try target.expectImport("PART", number, &.{ "foo", "4", bytes[4..] }, no_part);
    try target.expectImport("PART", number, &.{ "foo", "0", bytes[0..4] }, "+OK\r\n");
    try target.expectImport("PART", number, &.{ "foo", "5", bytes[5..] }, no_part);
    const invalid = "-ERR That is no value which this version knows\r\n";
    try target.expectImport("WHOLE", number, &.{ "foo", "0" }, invalid);
    try target.expectImport("PART", number, &.{ "foo", "4", bytes[4..] }, "+OK\r\n");
    try target.expectImport("WHOLE", number, &.{ "foo", "9999999999999" }, "+OK\r\n");
    try target.expectImport("KEYS", number, &.{ "{foo}2", "0", bytes }, "+OK\r\n");
    try target.expectImport("KEYS", number, &.{ "{foo}2", "0", "" }, "+OK\r\n");
    try target.expectImport("KEYS", number, &.{ "foo", "0", "abc" }, invalid);
    const other_slot = "-ERR That key is in another slot\r\n";
    try target.expectImport("KEYS", number, &.{ "bar", "0", bytes }, other_slot);
    try target.hear(3, &target.own, 2, "12182");
    try exchange(target.client, "GET foo\r\nPEXPIRETIME foo\r\nEXISTS {foo}2\r\n", "$1\r\na\r\n" ++
        ":9999999999999\r\n:0\r\n");
}

test "imports: they end when the other group says so" {
    var target: Target = undefined;
    try target.start();
    defer target.deinit();
    const value = try dumpOf(target.client);
    try expectBeginSoon(&target, 3, "1");
    const words = [_][]const u8{ "foo", "0", value.slice() };
    try target.expectImport("KEYS", .{ "3", "1" }, &words, "+OK\r\n");
    try target.expectImport("END", .{ "3", "1" }, &.{}, "+OK\r\n");
    try target.expectImport("END", .{ "3", "1" }, &.{}, "+OK\r\n");
    try target.expectImport("KEYS", .{ "3", "1" }, &words, Target.refused);
    try exchange(target.client, "CLUSTER GETSLOTMIGRATIONS\r\n", "*0\r\n");
}

const Dump = struct {
    bytes: [64]u8,
    len: usize,

    fn slice(self: *const Dump) []const u8 {
        return self.bytes[0..self.len];
    }
};

/// What DUMP gives for the string `a`. A server that is in no cluster says it.
fn dumpOf(_: Io.net.Stream) !Dump {
    var server: running_server.Running = undefined;
    try server.start();
    defer server.deinit();
    const client = try server.connect();
    defer client.close(io);
    try exchange(client, "SET a a\r\n", "+OK\r\n");
    var buffer: [128]u8 = undefined;
    const reply = try ask(client, "DUMP a\r\n", &buffer);
    const start = std.mem.findScalar(u8, reply, '\n').? + 1;
    var dump: Dump = .{ .bytes = undefined, .len = reply.len - start - 2 };
    @memcpy(dump.bytes[0..dump.len], reply[start..][0..dump.len]);
    return dump;
}

/// The group first has to look whether it has keys of its own there.
fn expectBeginSoon(target: *Target, term: u64, count: []const u8) !void {
    for (0..running_group.poll_count_max) |_| {
        try target.sendBegin(term, count, &target.own);
        var buffer: [256]u8 = undefined;
        if (std.mem.startsWith(u8, try ask(target.client, "", &buffer), "+OK")) return;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    return error.NeverSo;
}
