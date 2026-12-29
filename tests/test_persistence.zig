//! Snapshots: what `Persistence` writes for the databases of a server, it reads back unchanged. A
//! `DataCopy` is one that is taken while others go on.

const builtin = @import("builtin");
const std = @import("std");
const zoltraak = @import("zoltraak");

const memory = zoltraak.storage;
const DataCopy = zoltraak.data_copy.DataCopy;
const Persistence = zoltraak.persistence.Persistence;
const Record = zoltraak.producers.Producers.Record;
const ServerState = zoltraak.server_state.ServerState;
const Storage = memory.Storage;
const StreamId = zoltraak.stream_id.StreamId;
const Value = memory.Value;

/// The one database of a test as a server would have it.
fn one(storage: *Storage) []Storage {
    return @as(*[1]Storage, storage);
}

test "persistence: save and load strings" {
    const allocator = std.testing.allocator;

    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    try storage.set("hello", "world", null);
    try storage.set("foo", "bar", null);

    const tmp_path = "/tmp/zoltraak_test_rdb.rdb";
    try Persistence.save(one(storage), tmp_path, allocator);

    const storage2 = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage2.deinit();

    const count = try Persistence.load(one(storage2), tmp_path, allocator);
    try std.testing.expectEqual(@as(usize, 2), count);
    try std.testing.expectEqualStrings("world", storage2.get("hello").?);
    try std.testing.expectEqualStrings("bar", storage2.get("foo").?);

    std.Io.Dir.cwd().deleteFile(std.testing.io, tmp_path) catch {};
}

test "persistence: save and load with expiration" {
    const allocator = std.testing.allocator;

    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    // Key with future expiration
    const future_exp = Storage.getCurrentTimestamp(std.testing.io) + 60000; // 60s from now
    try storage.set("expiring", "value", future_exp);

    // Key already expired (should be skipped on save)
    const past_exp = Storage.getCurrentTimestamp(std.testing.io) - 1000;
    try storage.set("expired", "gone", past_exp);

    const tmp_path = "/tmp/zoltraak_test_rdb_exp.rdb";
    try Persistence.save(one(storage), tmp_path, allocator);

    const storage2 = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage2.deinit();

    const count = try Persistence.load(one(storage2), tmp_path, allocator);
    try std.testing.expectEqual(@as(usize, 1), count);
    try std.testing.expectEqualStrings("value", storage2.get("expiring").?);
    try std.testing.expect(storage2.get("expired") == null);

    std.Io.Dir.cwd().deleteFile(std.testing.io, tmp_path) catch {};
}

test "persistence: load nonexistent file returns 0" {
    const allocator = std.testing.allocator;

    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const count = try Persistence.load(one(storage), "/tmp/does_not_exist_zoltraak.rdb", allocator);
    try std.testing.expectEqual(@as(usize, 0), count);
}

test "persistence: save and load list" {
    const allocator = std.testing.allocator;

    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const elems = [_][]const u8{ "a", "b", "c" };
    _ = try storage.rpush("mylist", &elems, null);

    const tmp_path = "/tmp/zoltraak_test_rdb_list.rdb";
    try Persistence.save(one(storage), tmp_path, allocator);

    const storage2 = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage2.deinit();

    const count = try Persistence.load(one(storage2), tmp_path, allocator);
    try std.testing.expectEqual(@as(usize, 1), count);
    try std.testing.expectEqual(@as(usize, 3), storage2.llen("mylist").?);

    std.Io.Dir.cwd().deleteFile(std.testing.io, tmp_path) catch {};
}

test "persistence: save and load hash" {
    const allocator = std.testing.allocator;

    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    var fields = [_][]const u8{"name"};
    var values = [_][]const u8{"Alice"};
    _ = try storage.hset("user:1", &fields, &values, null);

    const tmp_path = "/tmp/zoltraak_test_rdb_hash.rdb";
    try Persistence.save(one(storage), tmp_path, allocator);

    const storage2 = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage2.deinit();

    const count = try Persistence.load(one(storage2), tmp_path, allocator);
    try std.testing.expectEqual(@as(usize, 1), count);
    const loaded_val = storage2.hget("user:1", "name");
    try std.testing.expect(loaded_val != null);
    try std.testing.expectEqualStrings("Alice", loaded_val.?);

    std.Io.Dir.cwd().deleteFile(std.testing.io, tmp_path) catch {};
}

test "persistence: save and load set" {
    const allocator = std.testing.allocator;

    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    var members = [_][]const u8{ "x", "y", "z" };
    _ = try storage.sadd("myset", &members, null);

    const tmp_path = "/tmp/zoltraak_test_rdb_set.rdb";
    try Persistence.save(one(storage), tmp_path, allocator);

    const storage2 = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage2.deinit();

    const count = try Persistence.load(one(storage2), tmp_path, allocator);
    try std.testing.expectEqual(@as(usize, 1), count);
    try std.testing.expectEqual(@as(usize, 3), storage2.scard("myset").?);

    std.Io.Dir.cwd().deleteFile(std.testing.io, tmp_path) catch {};
}

test "persistence: save and load sorted set" {
    const allocator = std.testing.allocator;

    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    var scores = [_]f64{ 1.0, 2.0, 3.0 };
    var members = [_][]const u8{ "one", "two", "three" };
    try storage.zadd("myzset", &scores, &members, null);

    const tmp_path = "/tmp/zoltraak_test_rdb_zset.rdb";
    try Persistence.save(one(storage), tmp_path, allocator);

    const storage2 = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage2.deinit();

    const count = try Persistence.load(one(storage2), tmp_path, allocator);
    try std.testing.expectEqual(@as(usize, 1), count);
    try std.testing.expectEqual(@as(usize, 3), storage2.zcard("myzset").?);
    try std.testing.expect(storage2.zscore("myzset", "two") != null);
    try std.testing.expectEqual(@as(f64, 2.0), storage2.zscore("myzset", "two").?);

    std.Io.Dir.cwd().deleteFile(std.testing.io, tmp_path) catch {};
}

test "persistence: save and load bloom filter" {
    const allocator = std.testing.allocator;

    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    var bf = try memory.BloomFilterValue.init(allocator, 0.01, 100, 2, false);
    _ = try bf.add("hello");
    _ = try bf.add("world");
    const key_copy = try allocator.dupe(u8, "myfilter");
    try storage.data.put(key_copy, Value{ .bloom = bf });

    const tmp_path = "/tmp/zoltraak_test_rdb_bloom.rdb";
    try Persistence.save(one(storage), tmp_path, allocator);

    const storage2 = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage2.deinit();

    const count = try Persistence.load(one(storage2), tmp_path, allocator);
    try std.testing.expectEqual(@as(usize, 1), count);

    const loaded = storage2.data.get("myfilter").?;
    try std.testing.expect(loaded.bloom.exists("hello"));
    try std.testing.expect(loaded.bloom.exists("world"));
    try std.testing.expect(!loaded.bloom.exists("nope"));
    try std.testing.expectEqual(@as(u64, 2), loaded.bloom.total_items_added);

    std.Io.Dir.cwd().deleteFile(std.testing.io, tmp_path) catch {};
}

test "persistence: save and load cuckoo filter" {
    const allocator = std.testing.allocator;

    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    var cf = try memory.CuckooFilterValue.init(allocator, 100, 4, 500, 2);
    try cf.add("hello");
    const key_copy = try allocator.dupe(u8, "mycuckoo");
    try storage.data.put(key_copy, Value{ .cuckoo = cf });

    const tmp_path = "/tmp/zoltraak_test_rdb_cuckoo.rdb";
    try Persistence.save(one(storage), tmp_path, allocator);

    const storage2 = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage2.deinit();

    const count = try Persistence.load(one(storage2), tmp_path, allocator);
    try std.testing.expectEqual(@as(usize, 1), count);

    const loaded = storage2.data.get("mycuckoo").?;
    try std.testing.expect(loaded.cuckoo.exists("hello"));
    try std.testing.expect(!loaded.cuckoo.exists("nope"));

    std.Io.Dir.cwd().deleteFile(std.testing.io, tmp_path) catch {};
}

test "persistence: save and load count-min sketch" {
    const allocator = std.testing.allocator;

    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    var cms = try memory.CountMinSketchValue.initByDim(allocator, 100, 5);
    _ = try cms.incrBy("apple", 7);
    const key_copy = try allocator.dupe(u8, "mycms");
    try storage.data.put(key_copy, Value{ .count_min_sketch = cms });

    const tmp_path = "/tmp/zoltraak_test_rdb_cms.rdb";
    try Persistence.save(one(storage), tmp_path, allocator);

    const storage2 = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage2.deinit();

    const count = try Persistence.load(one(storage2), tmp_path, allocator);
    try std.testing.expectEqual(@as(usize, 1), count);

    const loaded = storage2.data.get("mycms").?;
    try std.testing.expectEqual(@as(u64, 7), loaded.count_min_sketch.query("apple"));
    try std.testing.expectEqual(@as(u32, 100), loaded.count_min_sketch.width);
    try std.testing.expectEqual(@as(u32, 5), loaded.count_min_sketch.depth);

    std.Io.Dir.cwd().deleteFile(std.testing.io, tmp_path) catch {};
}

test "persistence: save and load top-k" {
    const allocator = std.testing.allocator;

    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    var tk = try memory.TopKValue.init(allocator, 3, 8, 7, 0.9);
    _ = try tk.add("apple");
    _ = try tk.add("apple");
    _ = try tk.add("banana");
    const key_copy = try allocator.dupe(u8, "mytopk");
    try storage.data.put(key_copy, Value{ .top_k = tk });

    const tmp_path = "/tmp/zoltraak_test_rdb_topk.rdb";
    try Persistence.save(one(storage), tmp_path, allocator);

    const storage2 = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage2.deinit();

    const count = try Persistence.load(one(storage2), tmp_path, allocator);
    try std.testing.expectEqual(@as(usize, 1), count);

    const loaded = storage2.data.get("mytopk").?;
    try std.testing.expectEqual(@as(usize, 2), loaded.top_k.heap.items.len);
    try std.testing.expectEqual(@as(u32, 3), loaded.top_k.k);

    std.Io.Dir.cwd().deleteFile(std.testing.io, tmp_path) catch {};
}

test "persistence: save and load t-digest" {
    const allocator = std.testing.allocator;

    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    var td = try memory.TDigestValue.init(allocator, 100);
    try td.add(1.0);
    try td.add(2.0);
    try td.add(3.0);
    const key_copy = try allocator.dupe(u8, "mytdigest");
    try storage.data.put(key_copy, Value{ .t_digest = td });

    const tmp_path = "/tmp/zoltraak_test_rdb_tdigest.rdb";
    try Persistence.save(one(storage), tmp_path, allocator);

    const storage2 = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage2.deinit();

    const count = try Persistence.load(one(storage2), tmp_path, allocator);
    try std.testing.expectEqual(@as(usize, 1), count);

    const loaded = storage2.data.get("mytdigest").?;
    try std.testing.expectEqual(@as(usize, 3), loaded.t_digest.centroids.items.len);
    try std.testing.expectEqual(@as(u64, 3), loaded.t_digest.total_count);
    try std.testing.expectEqual(@as(f64, 1.0), loaded.t_digest.min);
    try std.testing.expectEqual(@as(f64, 3.0), loaded.t_digest.max);

    std.Io.Dir.cwd().deleteFile(std.testing.io, tmp_path) catch {};
}

test "persistence: probabilistic type alongside other keys doesn't poison whole-file load" {
    // Regression test: before this fix, load()'s switch had no case for
    // probabilistic type bytes and fell through to `error.InvalidRdbFile`,
    // which meant a single bloom/cuckoo/CMS/Top-K/T-Digest key anywhere in the
    // RDB file caused the ENTIRE database load to fail, not just that key.
    const allocator = std.testing.allocator;

    const storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    try storage.set("plain_key", "plain_value", null);

    var bf = try memory.BloomFilterValue.init(allocator, 0.01, 10, 2, false);
    _ = try bf.add("x");
    const bloom_key = try allocator.dupe(u8, "bf_key");
    try storage.data.put(bloom_key, Value{ .bloom = bf });

    var td = try memory.TDigestValue.init(allocator, 100);
    try td.add(42.0);
    const tdigest_key = try allocator.dupe(u8, "td_key");
    try storage.data.put(tdigest_key, Value{ .t_digest = td });

    const tmp_path = "/tmp/zoltraak_test_rdb_mixed_probabilistic.rdb";
    try Persistence.save(one(storage), tmp_path, allocator);

    const storage2 = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage2.deinit();

    const count = try Persistence.load(one(storage2), tmp_path, allocator);
    try std.testing.expectEqual(@as(usize, 3), count);
    try std.testing.expectEqualStrings("plain_value", storage2.get("plain_key").?);
    try std.testing.expect(storage2.data.get("bf_key").?.bloom.exists("x"));
    try std.testing.expectEqual(@as(usize, 1), storage2.data.get("td_key").?.t_digest.centroids.items.len);

    std.Io.Dir.cwd().deleteFile(std.testing.io, tmp_path) catch {};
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
    const later = Storage.getCurrentTimestamp(std.testing.io) + 60_000;
    _ = try storage.hset("hash", &.{"field"}, &.{"1"}, null);
    try std.testing.expect(storage.data.getPtr("hash").?.hash.data.expire("field", later, 0));
    const id: StreamId = .{ .ms = 5, .seq = 1 };
    const filled = &(try storage.makeStream("stream")).data;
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

    try std.testing.expectEqual(@as(usize, 0), loaded.databases[0].dbSize());
    const data = &loaded.databases[1].data;
    const field = data.getPtr("hash").?.hash.data.get("field", 0).?;
    try std.testing.expectEqual(later, field.expires_at.?);
    const stream = &data.getPtr("stream").?.stream.data;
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
    try std.testing.expectEqualStrings("v", storage.get("k").?);
    try std.testing.expectEqualStrings("1", storage.hget("h", "f").?);
    const stream = &storage.data.getPtr("x").?.stream.data;
    try std.testing.expectEqual(1, stream.entries.count());
    try std.testing.expectEqual(2, stream.added_count);
    try std.testing.expectEqual(StreamId{ .ms = 2, .seq = 1 }, stream.last_id);
}

test "persistence: a snapshot that ends early is rejected" {
    const gpa = std.testing.allocator;
    const storage = try Storage.init(gpa, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();
    _ = try storage.rpush("list", &.{ "a", "b" }, null);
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

/// Some megabytes, which no pipe takes at once, and some values that need memory to be written.
fn fill(storage: *Storage) !void {
    const long: [10_000]u8 = @splat('v');
    var name: [16]u8 = undefined;
    for (0..300) |number| {
        try storage.set(try std.fmt.bufPrint(&name, "key:{d}", .{number}), &long, null);
    }
    _ = try storage.rpush("list", &.{ "a", "b", "c" }, null);
    const gpa = std.testing.allocator;
    const text = "{\"a\":[1,2.5,\"text\"]}";
    const root: zoltraak.json_value.Value = try .parse(gpa, text);
    const json: Value = .{ .json = .{ .root = root, .expires_at = null } };
    try storage.data.put(try gpa.dupe(u8, "json"), json);
    var filter = try memory.BloomFilterValue.init(gpa, 0.01, 100, 2, false);
    _ = try filter.add("item");
    try storage.data.put(try gpa.dupe(u8, "filter"), .{ .bloom = filter });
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
    try storage.set("key:1", "other", null);
    try storage.set("new", "value", null);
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
