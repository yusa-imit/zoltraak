//! Command memory lives in an arena that the connection loop resets after every command, so
//! whatever a command stores has to be copied into the allocator of the database first.
//!
//! The test runs commands the way the connection loop does and then searches everything that the
//! server keeps for an address inside the arena or the read buffer. A stale address there is a
//! use after free waiting for the next command, whether or not a later command trips over it.

const std = @import("std");
const testing = std.testing;
const zoltraak = @import("zoltraak");

const Allocator = std.mem.Allocator;
const Storage = zoltraak.storage.Storage;

/// Commands that store something, each with the steps before it that lead to a different path:
/// the key is new, the key exists, the field exists. One command per line, words separated by one
/// space; inside a word `^` stands for a space, `|` for a newline and `@` for the ID of the other
/// node of the cluster. A line that starts with `!` has to be answered with an error.
const script =
    \\# Record every command in the slow log and the latency monitor
    \\CONFIG SET slowlog-log-slower-than 0
    \\CONFIG SET latency-monitor-threshold 1
    \\# Strings and keys
    \\SET s:1 value
    \\SET s:1 other
    \\SET s:1 value KEEPTTL
    \\SETNX s:2 value
    \\SETEX s:3 100 value
    \\PSETEX s:4 100000 value
    \\GETSET s:1 value
    \\APPEND s:1 more
    \\APPEND s:5 new
    \\SETRANGE s:1 2 xx
    \\SETRANGE s:6 2 xx
    \\SETBIT s:7 9 1
    \\SETBIT s:7 80 1
    \\BITFIELD s:7 SET u8 0 200
    \\BITFIELD s:8 INCRBY i5 100 1
    \\BITOP OR s:9 s:7 s:8
    \\INCR n:1
    \\INCR n:1
    \\INCRBY n:1 5
    \\DECRBY n:2 5
    \\INCRBYFLOAT n:3 1.5
    \\INCRBYFLOAT n:3 1.5
    \\MSET m:1 a m:2 b
    \\MSET m:1 c m:3 d
    \\MSETNX m:4 a m:5 b
    \\GETEX m:1 EX 100
    \\EXPIRE m:2 100
    \\PERSIST m:2
    \\RENAME m:3 m:6
    \\RENAMENX m:6 m:7
    \\COPY m:1 m:8
    \\COPY m:1 m:8 REPLACE
    \\GETDEL m:8
    \\SORT l:none STORE sort:0
    \\PFADD h:1 a b
    \\PFADD h:1 c
    \\PFADD h:2 d
    \\PFMERGE h:3 h:1 h:2
    \\PFMERGE h:3 h:1
    \\# Lists
    \\RPUSH l:1 3 1 2
    \\RPUSH l:1 4
    \\LPUSH l:1 5
    \\LPUSH l:2 a
    \\LPUSHX l:2 b
    \\RPUSHX l:2 c
    \\LINSERT l:2 BEFORE a x
    \\LINSERT l:2 AFTER a y
    \\LSET l:2 0 z
    \\LMOVE l:2 l:3 LEFT RIGHT
    \\LMOVE l:2 l:3 RIGHT LEFT
    \\RPOPLPUSH l:2 l:4
    \\LTRIM l:1 0 3
    \\SORT l:1 STORE sort:1
    \\SORT l:1 STORE sort:1
    \\BLMOVE l:1 l:4 LEFT RIGHT 0
    \\BRPOPLPUSH l:1 l:4 0
    \\LREM l:4 1 a
    \\LMPOP 1 l:4 LEFT
    \\RPUSH l:5 a b c
    \\LPOP l:5
    \\RPOP l:5
    \\# Sets
    \\SADD t:1 1 2 3
    \\SADD t:1 4
    \\SADD t:1 word
    \\SADD t:2 word other
    \\SMOVE t:2 t:1 other
    \\SMOVE t:2 t:3 word
    \\SUNIONSTORE t:4 t:1 t:3
    \\SINTERSTORE t:5 t:1 t:3
    \\SDIFFSTORE t:6 t:1 t:3
    \\SUNIONSTORE t:4 t:1 t:3
    \\SREM t:4 1
    \\SPOP t:4
    \\# Hashes
    \\HSET f:1 a 1 b 2
    \\HSET f:1 a 3 c 4
    \\HMSET f:1 d 5
    \\HSETNX f:1 e 6
    \\HSETNX f:2 e 6
    \\HINCRBY f:1 a 1
    \\HINCRBY f:1 new 1
    \\HINCRBY f:3 new 1
    \\HINCRBYFLOAT f:1 a 1.5
    \\HINCRBYFLOAT f:1 float 1.5
    \\HINCRBYFLOAT f:4 float 1.5
    \\HSETEX f:1 EX 100 FIELDS 1 a 9
    \\HSETEX f:5 EX 100 FIELDS 1 a 9
    \\HEXPIRE f:1 100 FIELDS 1 a
    \\HPERSIST f:1 FIELDS 1 a
    \\HGETEX f:1 EX 100 FIELDS 1 b
    \\HGETDEL f:1 FIELDS 1 b
    \\# Sorted sets
    \\ZADD z:1 1 a 2 b 3 c
    \\ZADD z:1 4 a 5 d
    \\ZADD z:1 XX CH 6 a
    \\ZINCRBY z:1 1 a
    \\ZINCRBY z:1 1 e
    \\ZINCRBY z:2 1 a
    \\ZADD z:2 INCR 1 a
    \\ZADD z:2 INCR 1 b
    \\ZUNIONSTORE z:3 2 z:1 z:2
    \\ZINTERSTORE z:4 2 z:1 z:2
    \\ZDIFFSTORE z:5 2 z:1 z:2
    \\ZRANGESTORE z:6 z:1 0 -1
    \\ZUNIONSTORE z:3 2 z:1 z:2 WEIGHTS 2 3
    \\ZREM z:3 a
    \\ZPOPMIN z:3
    \\ZMPOP 1 z:3 MAX
    \\GEOADD g:1 13.36 38.11 Palermo 15.08 37.50 Catania
    \\GEOADD g:1 12.5 41.9 Roma
    \\GEOSEARCHSTORE g:2 g:1 FROMLONLAT 15 37 BYRADIUS 200 km ASC
    \\GEORADIUS g:1 15 37 200 km STORE g:3
    \\# Streams
    \\XADD x:1 1-1 name one
    \\XADD x:1 2-1 name two
    \\XADD x:1 MAXLEN 10 3-1 name three
    \\XADD x:1 4-* name four
    \\XGROUP CREATE x:1 group 0
    \\XGROUP CREATE x:2 group $ MKSTREAM
    \\XGROUP CREATECONSUMER x:1 group idle
    \\XREADGROUP GROUP group reader COUNT 1 STREAMS x:1 >
    \\XREADGROUP GROUP group reader COUNT 1 STREAMS x:1 >
    \\XCLAIM x:1 group other 0 1-1
    \\XAUTOCLAIM x:1 group third 0 0
    \\XACK x:1 group 1-1
    \\XGROUP SETID x:1 group 0-0
    \\XSETID x:1 9-1
    \\XDEL x:1 2-1
    \\XTRIM x:1 MAXLEN 2
    \\XADD x:3 IDMP producer id-1 * name one
    \\XADD x:3 IDMP producer id-1 * name one
    \\XADD x:3 IDMPAUTO other * name two
    \\XCFGSET x:3 IDMP-MAXSIZE 10
    \\# JSON
    \\JSON.SET j:1 $ {"list":[1],"text":"a","n":1,"on":true,"o":{"x":1}}
    \\JSON.ARRAPPEND j:1 $.list 2 "three" {"k":"v"}
    \\JSON.ARRINSERT j:1 $.list 1 "in" [1,"a"]
    \\JSON.ARRTRIM j:1 $.list 0 3
    \\JSON.ARRPOP j:1 $.list
    \\JSON.STRAPPEND j:1 $.text "more"
    \\JSON.NUMINCRBY j:1 $.n 2
    \\JSON.NUMMULTBY j:1 $.n 2
    \\JSON.TOGGLE j:1 $.on
    \\JSON.MERGE j:1 $ {"merged":{"a":"b"},"text":"c","o":{"x":"y","z":["q"]}}
    \\JSON.MERGE j:2 $ {"merged":"new"}
    \\JSON.MSET j:3 $ {"a":"b"} j:1 $ {"list":[1,2],"o":{"x":1}}
    \\JSON.CLEAR j:1 $.o
    \\JSON.DEL j:1 $.list
    \\# Vector sets
    \\VADD v:1 VALUES 2 1.0 0.5 one
    \\VADD v:1 VALUES 2 0.5 1.0 two
    \\VADD v:1 VALUES 2 0.1 0.2 one
    \\VADD v:1 VALUES 2 0.3 0.3 three SETATTR {"a":1}
    \\VSETATTR v:1 one {"b":2}
    \\VSETATTR v:1 one {"b":3}
    \\VREM v:1 two
    \\# Probabilistic types
    \\BF.RESERVE b:1 0.01 100
    \\BF.ADD b:1 a
    \\BF.ADD b:2 a
    \\BF.MADD b:3 a b
    \\BF.MADD b:3 c
    \\BF.INSERT b:4 ITEMS a b
    \\CF.RESERVE c:1 100
    \\CF.ADD c:1 a
    \\CF.ADD c:2 a
    \\CF.ADDNX c:3 a
    \\CF.INSERT c:4 ITEMS a b
    \\CF.INSERTNX c:5 ITEMS a
    \\CMS.INITBYDIM cms:1 100 5
    \\CMS.INITBYPROB cms:2 0.01 0.01
    \\CMS.INCRBY cms:1 a 5 b 3
    \\CMS.INITBYDIM cms:3 100 5
    \\CMS.MERGE cms:3 cms:1
    \\TOPK.RESERVE k:1 3
    \\TOPK.ADD k:1 a b c d
    \\TOPK.INCRBY k:1 e 10
    \\TOPK.INCRBY k:2 e 10
    \\TDIGEST.CREATE d:1
    \\TDIGEST.ADD d:1 1 2 3
    \\TDIGEST.CREATE d:2
    \\TDIGEST.MERGE d:2 1 d:1 OVERRIDE
    \\TDIGEST.MERGE d:3 1 d:1
    \\TDIGEST.RESET d:1
    \\# Time series
    \\TS.CREATE ts:1 LABELS area north kind temp
    \\TS.ADD ts:1 1000 1.5
    \\TS.ADD ts:2 1000 1.5 LABELS area south
    \\TS.ALTER ts:1 LABELS area west
    \\TS.CREATE ts:3
    \\TS.CREATERULE ts:1 ts:3 AGGREGATION avg 1000
    \\TS.ADD ts:1 5000 2.5
    \\TS.MADD ts:1 6000 1 ts:2 6000 2
    \\TS.INCRBY ts:4 1 LABELS a b
    \\TS.DECRBY ts:4 1
    \\TS.DELETERULE ts:1 ts:3
    \\# Search
    \\FT.CREATE idx ON HASH PREFIX 1 doc: SCHEMA title TEXT SORTABLE tag TAG AS label
    \\HSET doc:1 title hello tag red
    \\FT.ALTER idx SCHEMA ADD body TEXT
    \\FT.ALIASADD alias idx
    \\FT.CREATE idx2 ON HASH SCHEMA title TEXT
    \\FT.ALIASUPDATE alias idx2
    \\FT.ALIASDEL alias
    \\FT.SYNUPDATE idx 1 boy child
    \\FT.SYNUPDATE idx 1 girl
    \\FT.DICTADD dict one two
    \\FT.DICTADD dict three
    \\FT.DICTDEL dict one
    \\FT.SUGADD sug hello 1
    \\FT.SUGADD sug help 2 PAYLOAD data
    \\FT.SUGADD sug hello 3 PAYLOAD other
    \\FT.SUGDEL sug help
    \\FT.CONFIG SET TIMEOUT 100
    \\FT.SEARCH idx *
    \\FT.DROPINDEX idx2
    \\# Functions and scripts
    \\FUNCTION LOAD #!lua^name=lib1|redis.register_function('fn1',function(keys,args)return(1)end)
    \\FUNCTION LOAD REPLACE #!lua^name=lib1|redis.register_function('fn2',function(keys,args)return(2)end)
    \\FUNCTION LOAD REPLACE #!lua^name=lib2|redis.register_function('fn3',function(keys,args)return(3)end)
    \\FCALL fn2 0
    \\FUNCTION DELETE lib1
    \\SCRIPT LOAD return(1)
    \\EVAL return(redis.call('SET',KEYS[1],ARGV[1])) 1 lua:1 value
    \\# Connection and server state
    \\CLIENT SETNAME worker
    \\CLIENT SETINFO LIB-NAME lib
    \\CLIENT TRACKING ON BCAST PREFIX s:
    \\GET s:1
    \\CLIENT TRACKING OFF
    \\CLIENT NO-EVICT ON
    \\CONFIG SET maxmemory-policy allkeys-lru
    \\CONFIG SET requirepass secret
    \\AUTH secret
    \\CONFIG SET requirepass other
    \\AUTH other
    \\CONFIG SET notify-keyspace-events KEA
    \\SET s:1 notified
    \\ACL SETUSER alice on >secret ~s:* +get +set
    \\ACL SETUSER alice ~t:* -set
    \\ACL SETUSER alice +ping +ping -ping -@all +get +select +acl +auth
    \\AUTH alice secret
    \\!GET s:1
    \\AUTH default other
    \\ACL DELUSER alice
    \\SLOWLOG RESET
    \\SENTINEL MONITOR main 127.0.0.1 7777 1
    \\SENTINEL SET main quorum 2
    \\SENTINEL REMOVE main
    \\HOTKEYS START METRICS 1 CPU
    \\SET s:1 hot
    \\HOTKEYS STOP
    \\# Cluster
    \\CLUSTER MEET 127.0.0.1 7001
    \\CLUSTER DELSLOTS 1 2
    \\CLUSTER ADDSLOTS 1 2
    \\CLUSTER SETSLOT 1 MIGRATING @
    \\CLUSTER SETSLOT 1 STABLE
    \\CLUSTER MIGRATION IMPORT 1 2
    \\CLUSTER MIGRATION CANCEL ALL
    \\CLUSTER FORGET @
    \\CLUSTER MEET 127.0.0.1 7001
    \\CLUSTER REPLICATE @
    \\CLUSTER FAILOVER FORCE
    \\# Transactions and pub/sub
    \\PUBLISH news nobody
    \\WATCH s:1
    \\MULTI
    \\SET s:1 queued
    \\HINCRBY f:9 a 1
    \\EXEC
    \\HINCRBY f:9 a 1
    \\SUBSCRIBE news
    \\PSUBSCRIBE n*
    \\SSUBSCRIBE shard
    \\UNSUBSCRIBE news
    \\PUNSUBSCRIBE n*
    \\SUNSUBSCRIBE shard
    \\# Whole databases
    \\SELECT 0
    \\DEBUG POPULATE 3 generated 10
    \\FLUSHDB
    \\CLUSTER RESET SOFT
;

test "no command keeps an address inside the memory of its connection" {
    const gpa = testing.allocator;
    const read_buffer = try gpa.alloc(u8, 4096);
    defer gpa.free(read_buffer);

    // Not the testing allocator: some commands leak, which this test is not about
    var session: Session = undefined;
    try session.init(std.heap.smp_allocator);
    defer session.deinit();

    var failure_count: u32 = 0;
    var lines = std.mem.tokenizeScalar(u8, script, '\n');
    while (lines.next()) |text| {
        if (text[0] == '#') continue;
        const error_expected = text[0] == '!';
        const line = if (error_expected) text[1..] else text;
        // An arena of its own per command, so that a stale address is found where it was stored
        var temporary: TrackingAllocator = .{ .child = gpa };
        defer temporary.deinit();
        var arena = std.heap.ArenaAllocator.init(temporary.allocator());
        defer arena.deinit();

        // Cluster mode would reject the keys of other commands that hash to different slots
        session.storage.cluster.enabled = std.mem.startsWith(u8, line, "CLUSTER ");
        const request = try encode(read_buffer, line, session.other_node_id());
        const reply = try session.execute(arena.allocator(), request);
        if (std.mem.startsWith(u8, reply, "-") != error_expected) {
            std.debug.print("unexpected reply to `{s}`: {s}", .{ line, reply });
            failure_count += 1;
        }

        var search: Search = .{
            .gpa = gpa,
            .arena = &arena,
            .arena_blocks = &temporary,
            .read_buffer = read_buffer,
        };
        defer search.deinit();
        try search.walk(&session);
        if (search.found_count > 0) {
            std.debug.print("`{s}` kept {d} addresses of its connection, first in {s}\n", .{
                line, search.found_count, search.found_path[0..search.found_path_len],
            });
            failure_count += 1;
            // Freeing what the arena owns would crash, so stop at the first one
            break;
        }
    }
    try testing.expectEqual(@as(u32, 0), failure_count);
}

test "a rejected JSON.MSET frees only the documents it has parsed" {
    var session: Session = undefined;
    try session.init(testing.allocator);
    defer session.deinit();
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();

    const request = "*7\r\n$9\r\nJSON.MSET\r\n$1\r\na\r\n$1\r\n$\r\n$1\r\n1\r\n" ++
        "$1\r\nb\r\n$3\r\n$.x\r\n$1\r\n2\r\n";
    const reply = try session.execute(arena.allocator(), request);
    try testing.expectEqualStrings("-ERR new objects must be created at the root\r\n", reply);
    try testing.expectEqual(@as(usize, 0), session.storage.data.count());
}

/// The server state that outlives a command.
const Session = struct {
    storage: *Storage,
    pubsub: zoltraak.pubsub.PubSub,
    tx: zoltraak.transactions_commands.TxState,
    registry: zoltraak.ClientRegistry,
    scripts: zoltraak.scripting_storage.ScriptStore,
    client_id: u64,

    fn init(self: *Session, allocator: Allocator) !void {
        self.* = .{
            .storage = try Storage.init(allocator, testing.io, 6379, "127.0.0.1"),
            .pubsub = .init(allocator),
            .tx = .init(allocator),
            .registry = .init(allocator, testing.io),
            .scripts = .init(allocator),
            .client_id = 0,
        };
        self.client_id = try self.registry.registerClient("127.0.0.1:9999", 10, "127.0.0.1:6379");
        self.storage.pubsub_state = &self.pubsub;
        self.storage.sentinel.enabled = true;
    }

    fn deinit(self: *Session) void {
        self.scripts.deinit();
        self.registry.deinit();
        self.tx.deinit();
        self.pubsub.deinit();
        self.storage.deinit();
    }

    fn other_node_id(self: *Session) []const u8 {
        var nodes = self.storage.cluster.nodes.valueIterator();
        while (nodes.next()) |node| {
            if (node.* != self.storage.cluster.myself) return &node.*.id;
        }
        return "";
    }

    fn execute(self: *Session, arena: Allocator, request: []const u8) ![]const u8 {
        var parser = zoltraak.protocol.Parser.init(arena);
        const databases: []Storage = @as([*]Storage, @ptrCast(self.storage))[0..1];
        return zoltraak.commands.executeCommand(
            arena,
            self.storage,
            try parser.parse(request),
            null,
            &self.pubsub,
            1,
            &self.tx,
            null,
            6379,
            null,
            null,
            &self.registry,
            self.client_id,
            &self.scripts,
            null,
            databases,
            1,
        );
    }
};

/// Encode the words of `line` as a RESP array in `buffer`.
fn encode(buffer: []u8, line: []const u8, node_id: []const u8) ![]const u8 {
    var writer = std.Io.Writer.fixed(buffer);
    try writer.print("*{d}\r\n", .{std.mem.countScalar(u8, line, ' ') + 1});
    var words = std.mem.splitScalar(u8, line, ' ');
    while (words.next()) |word| {
        const is_node = std.mem.eql(u8, word, "@");
        try writer.print("${d}\r\n", .{if (is_node) node_id.len else word.len});
        if (is_node) try writer.writeAll(node_id) else for (word) |byte| {
            try writer.writeByte(switch (byte) {
                '^' => ' ',
                '|' => '\n',
                else => byte,
            });
        }
        try writer.writeAll("\r\n");
    }
    return writer.buffered();
}

/// Follows every pointer from a value, by type, and counts those that lead into the memory of
/// the connection. Untyped pointers are compared but not followed.
const Search = struct {
    gpa: Allocator,
    arena: *std.heap.ArenaAllocator,
    arena_blocks: *TrackingAllocator,
    read_buffer: []const u8,
    /// Structs already followed: address and type, since a struct and its first field share one.
    visited: std.AutoHashMapUnmanaged(struct { usize, [*:0]const u8 }, void) = .empty,
    found_count: u32 = 0,
    path: [512]u8 = undefined,
    path_len: usize = 0,
    found_path: [512]u8 = undefined,
    found_path_len: usize = 0,

    fn deinit(self: *Search) void {
        self.visited.deinit(self.gpa);
    }

    fn check(self: *Search, address: usize) void {
        const in_buffer = address -% @intFromPtr(self.read_buffer.ptr) < self.read_buffer.len;
        const is_arena = address == @intFromPtr(self.arena);
        if (!in_buffer and !is_arena and !self.arena_blocks.contains(address)) return;
        if (self.found_count == 0) {
            @memcpy(self.found_path[0..self.path_len], self.path[0..self.path_len]);
            self.found_path_len = self.path_len;
        }
        self.found_count += 1;
    }

    fn walk_field(self: *Search, name: []const u8, field: anytype) anyerror!void {
        const path_len = self.path_len;
        defer self.path_len = path_len;
        const added = std.fmt.bufPrint(self.path[path_len..], ".{s}", .{name}) catch "";
        self.path_len += added.len;
        try self.walk(field);
    }

    /// `ptr` is a pointer to the value to follow.
    fn walk(self: *Search, ptr: anytype) anyerror!void {
        const T = @typeInfo(@TypeOf(ptr)).pointer.child;
        if (comptime !holds_pointer(T)) return;
        if (T == Allocator) return self.check(@intFromPtr(ptr.ptr));
        switch (@typeInfo(T)) {
            .optional => if (ptr.*) |*payload| try self.walk(payload),
            .array => for (ptr) |*element| try self.walk(element),
            .pointer => |info| switch (info.size) {
                .slice => {
                    if (ptr.len == 0) return;
                    self.check(@intFromPtr(ptr.ptr));
                    if (comptime holds_pointer(info.child)) {
                        for (ptr.*) |*element| try self.walk(element);
                    }
                },
                .one => {
                    if (@typeInfo(info.child) == .@"fn") return;
                    self.check(@intFromPtr(ptr.*));
                    if (@typeInfo(info.child) == .@"opaque" or info.child == anyopaque) return;
                    const key = .{ @intFromPtr(ptr.*), @typeName(info.child).ptr };
                    if ((try self.visited.getOrPut(self.gpa, key)).found_existing) return;
                    try self.walk(ptr.*);
                },
                .many, .c => self.check(@intFromPtr(ptr.*)),
            },
            .@"union" => |info| {
                if (info.tag_type == null) @compileError("untagged union in " ++ @typeName(T));
                switch (ptr.*) {
                    inline else => |*payload, tag| try self.walk_field(@tagName(tag), payload),
                }
            },
            .@"struct" => try self.walk_struct(T, ptr),
            else => {},
        }
    }

    fn walk_struct(self: *Search, comptime T: type, ptr: anytype) anyerror!void {
        if (T == zoltraak.storage.Value.SetValue) {
            return switch (ptr.encoding) {
                inline else => |tag| self.walk(&@field(ptr.data, @tagName(tag))),
            };
        }
        if (@hasDecl(T, "KV") and @hasDecl(T, "Iterator")) {
            if (@hasField(T, "allocator")) self.check(@intFromPtr(ptr.allocator.ptr));
            var entries = ptr.iterator();
            while (entries.next()) |entry| {
                try self.walk_field("key", entry.key_ptr);
                try self.walk_field("value", entry.value_ptr);
            }
            return;
        }
        if (@hasField(T, "items") and @hasField(T, "capacity")) {
            if (ptr.capacity == 0) return;
            self.check(@intFromPtr(ptr.items.ptr));
            for (ptr.items) |*item| try self.walk(item);
            return;
        }
        inline for (@typeInfo(T).@"struct".field_names) |name| {
            try self.walk_field(name, &@field(ptr, name));
        }
    }

    /// Whether a value of type `T` itself contains a pointer. Does not look behind pointers.
    fn holds_pointer(comptime T: type) bool {
        return switch (@typeInfo(T)) {
            .pointer => true,
            .optional => |info| holds_pointer(info.child),
            .array => |info| info.len > 0 and holds_pointer(info.child),
            .@"struct" => |info| for (info.field_types) |Field| {
                if (holds_pointer(Field)) break true;
            } else false,
            .@"union" => |info| for (info.field_types) |Field| {
                if (holds_pointer(Field)) break true;
            } else false,
            else => false,
        };
    }
};

/// Knows the address and size of every live allocation.
const TrackingAllocator = struct {
    child: Allocator,
    blocks: std.AutoArrayHashMapUnmanaged([*]u8, usize) = .empty,

    fn deinit(self: *TrackingAllocator) void {
        std.debug.assert(self.blocks.count() == 0);
        self.blocks.deinit(self.child);
    }

    fn allocator(self: *TrackingAllocator) Allocator {
        return .{ .ptr = self, .vtable = &.{
            .alloc = alloc,
            .resize = Allocator.noResize,
            .remap = Allocator.noRemap,
            .free = free,
        } };
    }

    fn contains(self: *const TrackingAllocator, address: usize) bool {
        for (self.blocks.keys(), self.blocks.values()) |block, len| {
            if (address -% @intFromPtr(block) < len) return true;
        }
        return false;
    }

    fn alloc(ptr: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
        const self: *TrackingAllocator = @ptrCast(@alignCast(ptr));
        self.blocks.ensureUnusedCapacity(self.child, 1) catch return null;
        const block = self.child.rawAlloc(len, alignment, ra) orelse return null;
        self.blocks.putAssumeCapacityNoClobber(block, len);
        return block;
    }

    fn free(ptr: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ra: usize) void {
        const self: *TrackingAllocator = @ptrCast(@alignCast(ptr));
        std.debug.assert(self.blocks.swapRemove(memory.ptr));
        self.child.rawFree(memory, alignment, ra);
    }
};
