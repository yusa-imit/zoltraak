//! Snapshots: what `Persistence` writes for the databases of a server, it reads back unchanged. A
//! `DataCopy` is one that is taken while others go on.

const builtin = @import("builtin");
const std = @import("std");
const session = @import("session.zig");
const zoltraak = @import("zoltraak");

const memory = zoltraak.storage;
const DataCopy = zoltraak.data_copy.DataCopy;
const Persistence = zoltraak.persistence.Persistence;
const Record = zoltraak.producers.Producers.Record;
const ServerState = zoltraak.server_state.ServerState;
const Storage = memory.Storage;
const StreamId = zoltraak.stream_id.StreamId;

/// The one database of a test as a server would have it.
fn one(storage: *Storage) []Storage {
    return @as(*[1]Storage, storage);
}

test "persistence: a file brings back every kind of value, and no key that has expired" {
    const gpa = std.testing.allocator;
    var arena_state: std.heap.ArenaAllocator = .init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(arena, ".zig-cache/tmp/{s}/dump.rdb", .{&tmp.sub_path});

    var saved: session.Session = undefined;
    try saved.init(gpa);
    defer saved.deinit();
    for ([_][]const u8{
        "SET text world",         "SET stays value PX 60000",    "RPUSH list a b c",
        "HSET hash name Alice",   "SADD set x y z",              "SADD numbers 1 2 3",
        "ZADD sorted 1 a 2 b",    "XADD stream 1-1 field value", "PFADD registers a b",
        "JSON.SET json $ [1,{}]",
    }) |line| _ = try saved.execute(arena, try session.wordsOf(arena, line));
    try saved.storage.putText("gone", "value", 1);
    try Persistence.save(one(saved.storage), path, gpa);

    var loaded: session.Session = undefined;
    try loaded.init(gpa);
    defer loaded.deinit();
    try std.testing.expectEqual(10, try Persistence.load(one(loaded.storage), path, gpa));
    for ([_][2][]const u8{
        .{ "GET text", "$5\r\nworld\r\n" },
        .{ "LRANGE list 0 -1", "*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n" },
        .{ "HGET hash name", "$5\r\nAlice\r\n" },
        .{ "SMISMEMBER set x y z a", "*4\r\n:1\r\n:1\r\n:1\r\n:0\r\n" },
        .{ "SMISMEMBER numbers 1 2 3 4", "*4\r\n:1\r\n:1\r\n:1\r\n:0\r\n" },
        .{ "ZSCORE sorted b", "$1\r\n2\r\n" },
        .{ "XLEN stream", ":1\r\n" },
        .{ "PFCOUNT registers", ":2\r\n" },
        .{ "JSON.GET json", "$6\r\n[1,{}]\r\n" },
        .{ "TTL text", ":-1\r\n" },
        .{ "TTL stays", ":60\r\n" },
        .{ "EXISTS gone", ":0\r\n" },
    }) |step| {
        const reply = try loaded.execute(arena, try session.wordsOf(arena, step[0]));
        try std.testing.expectEqualStrings(step[1], reply);
    }
}

test "persistence: a file that is not there has no keys" {
    const gpa = std.testing.allocator;
    const storage = try Storage.init(gpa, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();
    try std.testing.expectEqual(0, try Persistence.load(one(storage), "not/there.rdb", gpa));
}

/// Two databases of a server, built where they stay.
const Pair = struct {
    server: *ServerState,
    databases: [2]Storage,

    fn init(self: *Pair) !void {
        const gpa = std.testing.allocator;
        self.server = try ServerState.create(gpa, std.testing.io, 6379, "127.0.0.1");
        errdefer self.server.destroy();
        try self.databases[0].initInPlace(self.server, 0);
        errdefer self.databases[0].deinitInPlace();
        try self.databases[1].initInPlace(self.server, 1);
    }

    fn deinit(self: *Pair) void {
        for (&self.databases) |*database| database.deinitInPlace();
        self.server.destroy();
    }
};

test "persistence: a snapshot keeps field expiries, consumer groups and idempotent producers" {
    const gpa = std.testing.allocator;
    var saved: Pair = undefined;
    try saved.init();
    defer saved.deinit();
    const storage = &saved.databases[1];
    const later = storage.nowMs() + 60_000;
    try session.fill(storage, &.{"HSET hash field 1"});
    const fields = storage.data.getPtr("hash").?.as(.hash).?;
    try std.testing.expect(try fields.expire(storage.allocator, "field", later, 0));
    const id: StreamId = .{ .ms = 5, .seq = 1 };
    const filled = try storage.findOrMake("stream", .stream);
    try filled.add(storage.allocator, id, &.{ "name", "value" });
    const record: Record = .{ .message = "i", .entry_id = id, .added_at_ms = 1 };
    try filled.producers.remember(storage.allocator, "p", record);
    const reader = blk: {
        const group = try filled.addGroup(storage.allocator, "group", .min);
        group.advance(filled, id, 1);
        break :blk try group.addConsumer(storage.allocator, "reader", 2);
    };
    try filled.groups.get("group").?.assign(
        storage.allocator,
        id,
        .{ .consumer = reader, .delivered_at_ms = 3, .delivery_count = 4 },
    );

    // Every map holds one entry at most, so equal contents make equal bytes
    const bytes = try Persistence.saveToBytes(&saved.databases, gpa);
    defer gpa.free(bytes);
    var loaded: Pair = undefined;
    try loaded.init();
    defer loaded.deinit();
    const count = try Persistence.loadFromBytes(&loaded.databases, bytes);
    try std.testing.expectEqual(@as(usize, 2), count);
    const bytes_again = try Persistence.saveToBytes(&loaded.databases, gpa);
    defer gpa.free(bytes_again);
    try std.testing.expectEqualSlices(u8, bytes, bytes_again);

    try std.testing.expectEqual(@as(usize, 0), loaded.databases[0].data.count());
    const data = &loaded.databases[1].data;
    const field = data.getPtr("hash").?.as(.hash).?.get("field", 0).?;
    try std.testing.expectEqual(later, field.expires_at.?);
    const stream = data.getPtr("stream").?.as(.stream).?;
    const group = stream.groups.get("group").?;
    const pending = group.pending.get(id).?;
    try std.testing.expectEqualStrings("reader", pending.consumer.name);
    try std.testing.expectEqual(4, pending.delivery_count);
    try std.testing.expectEqual(1, pending.consumer.pending_count);
    try std.testing.expectEqual(1, group.read_count.?);
    try std.testing.expectEqual(id, stream.producers.all.get("p").?.entries.get("i").?);
}

test "persistence: a snapshot of version 1 still loads" {
    // SET k v, HSET h f 1, XADD x 1-1 f v, XADD x 2-1 f v, XDEL x 2-1, SAVE in v0.2.14
    const text = "5a4f4c545241414b01fe000500010000007802000000000000000000000000000000" ++
        "00000000000000000102000000000000000100000000000000010000000100000000000000010000" ++
        "000000000002000000010000006601000000760000010000006b0100000076030001000000680100" ++
        "000001000000660100000031fff5c7b15f";
    var bytes: [text.len / 2]u8 = undefined;
    _ = try std.fmt.hexToBytes(&bytes, text);

    const gpa = std.testing.allocator;
    const storage = try Storage.init(gpa, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();
    const count = try Persistence.loadFromBytes(one(storage), &bytes);
    try std.testing.expectEqual(@as(usize, 3), count);
    try std.testing.expectEqualStrings("v", (try session.textOf(storage, "k")).?);
    const fields = (try storage.find("h", .hash)).?;
    try std.testing.expectEqualStrings("1", fields.get("f", 0).?.data);
    const stream = storage.data.getPtr("x").?.as(.stream).?;
    try std.testing.expectEqual(1, stream.entries.count());
    try std.testing.expectEqual(2, stream.added_count);
    try std.testing.expectEqual(StreamId{ .ms = 2, .seq = 1 }, stream.last_id);
}

test "persistence: entries of a stream that are out of order in a snapshot of version 1" {
    // XSETID could go back, so that an entry came before an older one
    const gpa = std.testing.allocator;
    var bytes: std.ArrayList(u8) = .empty;
    defer bytes.deinit(gpa);
    try bytes.appendSlice(gpa, "ZOLTRAAK\x01\xfe\x00\x05\x00\x01\x00\x00\x00x");
    const ids = [_]u64{ 3, 1, 2 };
    // Three were added, none deleted, and the last ID is 2-7
    for ([_]u64{ ids.len, 0, 0 }) |number| try appendInt(&bytes, gpa, number);
    try bytes.append(gpa, 1);
    for ([_]u64{ 2, 7 }) |number| try appendInt(&bytes, gpa, number);
    try appendInt(&bytes, gpa, @as(u32, ids.len));
    for (ids) |ms| {
        for ([_]u64{ ms, 0 }) |number| try appendInt(&bytes, gpa, number);
        try appendInt(&bytes, gpa, @as(u32, 2));
        for ([_][]const u8{ "f", "value" }) |word| {
            try appendInt(&bytes, gpa, @as(u32, @intCast(word.len)));
            try bytes.appendSlice(gpa, word);
        }
    }
    // And something behind it
    try bytes.appendSlice(gpa, "\x00\x00\x01\x00\x00\x00k\x01\x00\x00\x00v\xff");
    try appendInt(&bytes, gpa, std.hash.Crc32.hash(bytes.items));

    const storage = try Storage.init(gpa, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();
    try std.testing.expectEqual(2, try Persistence.loadFromBytes(one(storage), bytes.items));
    try std.testing.expectEqualStrings("v", (try session.textOf(storage, "k")).?);
    const stream = storage.data.getPtr("x").?.as(.stream).?;
    var entries = stream.entries.all();
    for (1..4) |ms| try std.testing.expectEqual(ms, entries.next().?.id.ms);
    try std.testing.expectEqual(null, entries.next());
    try std.testing.expectEqual(StreamId{ .ms = 3, .seq = 0 }, stream.last_id);
}

fn appendInt(bytes: *std.ArrayList(u8), gpa: std.mem.Allocator, number: anytype) !void {
    try bytes.appendSlice(gpa, std.mem.asBytes(&std.mem.nativeToLittle(@TypeOf(number), number)));
}

test "persistence: a snapshot that ends early is rejected" {
    const gpa = std.testing.allocator;
    const storage = try Storage.init(gpa, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();
    try session.fill(storage, &.{"RPUSH list a b"});
    const bytes = try Persistence.saveToBytes(one(storage), gpa);
    defer gpa.free(bytes);

    // Cut the payload anywhere and make the checksum match, so that only the reader can object
    const cut = try gpa.dupe(u8, bytes);
    defer gpa.free(cut);
    const end = bytes.len - 5;
    for ("ZOLTRAAK".len + 2..end) |len| {
        @memcpy(cut[0..len], bytes[0..len]); // The last round has put its checksum there
        std.mem.writeInt(u32, cut[len..][0..4], std.hash.Crc32.hash(cut[0..len]), .little);
        const result = Persistence.loadFromBytes(one(storage), cut[0 .. len + 4]);
        try std.testing.expectError(error.InvalidRdbFile, result);
    }
}

test "persistence: without memory for all of a snapshot, nothing of it stays behind" {
    const gpa = std.testing.allocator;
    const storage = try Storage.init(gpa, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();
    try session.fill(storage, &.{
        "SET text value",      "RPUSH list a b",    "SADD numbers 1 2",    "SADD names a b",
        "ZADD scores 1 a 2 b", "HSET hash a 1 b 2", "XADD stream 5-1 a 1", "JSON.SET json $ {\"a\":[1]}",
    });
    const bytes = try Persistence.saveToBytes(one(storage), gpa);
    defer gpa.free(bytes);

    const Trial = struct {
        fn run(failing: std.mem.Allocator, snapshot: []const u8) !void {
            const loaded = try Storage.init(failing, std.testing.io, 6379, "127.0.0.1");
            defer loaded.deinit();
            const count = try Persistence.loadFromBytes(one(loaded), snapshot);
            try std.testing.expectEqual(8, count);
        }
    };
    try std.testing.checkAllAllocationFailures(gpa, Trial.run, .{bytes});
}

/// Some megabytes, which no pipe takes at once, and some values that need memory to be written.
fn fill(storage: *Storage) !void {
    const long: [10_000]u8 = @splat('v');
    var name: [16]u8 = undefined;
    for (0..300) |number| {
        try storage.putText(try std.fmt.bufPrint(&name, "key:{d}", .{number}), &long, null);
    }
    try session.fill(storage, &.{ "RPUSH list a b c", "JSON.SET json $ {\"a\":[1,2.5,\"text\"]}" });
}

fn readAll(copy: *DataCopy, bytes: *std.ArrayList(u8)) !void {
    const gpa = std.testing.allocator;
    var part: [70_000]u8 = undefined;
    while (true) {
        const len = try copy.read(&part);
        if (len == 0) break;
        try bytes.appendSlice(gpa, part[0..len]);
    }
    try std.testing.expectEqual(bytes.items.len, copy.len);
    try std.testing.expectEqual(0, try copy.read(&part));
}

test "persistence: a copy has the data as it was when it was taken" {
    const gpa = std.testing.allocator;
    const io = std.testing.io;
    const storage = try Storage.init(gpa, io, 6379, "127.0.0.1");
    defer storage.deinit();
    try fill(storage);
    const expected = try Persistence.saveToBytes(one(storage), gpa);
    defer gpa.free(expected);

    var copies = [_]DataCopy{ try .take(one(storage), .snapshot), try .takeBytes(one(storage), .snapshot) };
    defer for (&copies) |*copy| copy.deinit();
    try std.testing.expectEqual(zoltraak.data_copy.can_fork, copies[0].source == .child);
    try storage.putText("key:1", "other", null);
    try storage.putText("new", "value", null);
    for ([_][]const u8{ "key:2", "list", "json" }) |key| storage.removeKey(key);
    for (&copies) |*copy| {
        var bytes: std.ArrayList(u8) = .empty;
        defer bytes.deinit(gpa);
        try readAll(copy, &bytes);
        try std.testing.expect(std.mem.eql(u8, expected, bytes.items));
    }
}

test "persistence: the child that copies has no file of the server, and ends with the copy" {
    if (builtin.os.tag != .linux) return error.SkipZigTest;
    const io = std.testing.io;
    const storage = try Storage.init(std.testing.allocator, io, 6379, "127.0.0.1");
    defer storage.deinit();
    try fill(storage);
    const other = try std.Io.Dir.cwd().openFile(io, "/dev/null", .{});
    defer other.close(io);

    var copy: DataCopy = try .take(one(storage), .snapshot);
    const pid = copy.source.child.pid;
    {
        defer copy.deinit();
        var part: [1000]u8 = undefined;
        // It has closed them before it writes
        try std.testing.expectEqual(part.len, try copy.read(&part));
        var name: [32]u8 = undefined;
        const path = try std.fmt.bufPrint(&name, "/proc/{d}/fd", .{pid});
        const files = try std.Io.Dir.cwd().openDir(io, path, .{ .iterate = true });
        defer files.close(io);
        var it = files.iterate();
        while (try it.next(io)) |file| {
            try std.testing.expect(try std.fmt.parseInt(u32, file.name, 10) <= 3);
        }
    }
    try std.testing.expectEqual(std.c.E.SRCH, std.c.errno(std.c.kill(pid, @fromBackingInt(0))));
}

test "persistence: a copy whose child has gone is an error" {
    if (!zoltraak.data_copy.can_fork) return error.SkipZigTest;
    const io = std.testing.io;
    const storage = try Storage.init(std.testing.allocator, io, 6379, "127.0.0.1");
    defer storage.deinit();
    try fill(storage);

    var copy: DataCopy = try .take(one(storage), .snapshot);
    defer copy.deinit();
    _ = std.c.kill(copy.source.child.pid, .KILL);
    var part: [70_000]u8 = undefined;
    const result = while (true) {
        const len = copy.read(&part) catch |err| break err;
        if (len == 0) break error.TestCopyIsWhole;
    };
    try std.testing.expectEqual(error.CopyFailed, result);
}
