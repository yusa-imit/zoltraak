//! The commands of the server and what is known of each of them.
//!
//! What Redis 7.0 has too says the same as there. A line is the name, how many words the command
//! has with its name (a negative number is the least), the places of the first and of the last key
//! and the step between two, and then the flags and the categories. A negative place is counted
//! from the end. Where the places are more than that, all three are 0 or only say the first key,
//! and `command_keys.zig` knows them.
//!
//! A command like CONFIG only stands for its subcommands, which have lines of their own.

const std = @import("std");

pub const Command = struct {
    name: []const u8,
    /// The same in upper case.
    name_upper: []const u8,
    /// The number of words with the name, or if it is negative, the least number.
    arity: i32,
    first_key: i32,
    last_key: i32,
    step: i32,
    flags: []const []const u8,
    /// The same, see `bitOf`.
    flag_bits: u32 = 0,
    /// Each with the `@` in front.
    categories: []const []const u8,
    /// Their names have the one of this command and a `|` in front, like `config|get`.
    subcommands: []const Command = &.{},
    /// Every command and every subcommand has its own, below `numbers_count`.
    number: u16,

    pub fn hasFlag(self: *const Command, comptime name: []const u8) bool {
        const bit = comptime bitOf(name);
        return self.flag_bits & bit != 0;
    }

    pub fn isIn(self: *const Command, category: []const u8) bool {
        for (self.categories) |candidate| {
            if (std.ascii.eqlIgnoreCase(candidate, category)) return true;
        }
        return false;
    }

    /// Whether the command may wait, for data or for replicas.
    pub fn mayWait(self: *const Command) bool {
        return self.hasFlag("blocking") or std.mem.startsWith(u8, self.name, "wait");
    }

    /// Whether a command can have that many words, its name included.
    pub fn takes(self: *const Command, words_count: usize) bool {
        if (self.arity >= 0) return words_count == self.arity;
        return words_count >= -self.arity;
    }
};

const flag_names = [_][]const u8{
    "write",    "readonly",          "denyoom",     "admin",    "pubsub",       "noscript",
    "blocking", "loading",           "stale",       "fast",     "skip_monitor", "skip_slowlog",
    "no_auth",  "no_mandatory_keys", "movablekeys", "no_multi", "allow_busy",   "no_async_loading",
};

fn bitOf(comptime flag: []const u8) u32 {
    for (flag_names, 0..) |name, place| if (std.mem.eql(u8, name, flag)) return 1 << place;
    @compileError("no command has the flag " ++ flag);
}

/// Every command with the flag `fast` is in the category `@fast`, and the others are in `@slow`.
/// The flag `no_mandatory_keys` brings `movablekeys` with it.
const lines =
    \\# String
    \\ping -1 0 0 0 fast @connection
    \\set -3 1 1 1 write denyoom @write @string
    \\get 2 1 1 1 readonly fast @read @string
    \\mget -2 1 -1 1 readonly fast @read @string
    \\mset -3 1 -1 2 write denyoom @write @string
    \\msetnx -3 1 -1 2 write denyoom @write @string
    \\append 3 1 1 1 write denyoom fast @write @string
    \\incr 2 1 1 1 write denyoom fast @write @string
    \\decr 2 1 1 1 write denyoom fast @write @string
    \\incrby 3 1 1 1 write denyoom fast @write @string
    \\decrby 3 1 1 1 write denyoom fast @write @string
    \\incrbyfloat 3 1 1 1 write denyoom fast @write @string
    \\setnx 3 1 1 1 write denyoom fast @write @string
    \\setex 4 1 1 1 write denyoom @write @string
    \\psetex 4 1 1 1 write denyoom @write @string
    \\getset 3 1 1 1 write denyoom fast @write @string
    \\getdel 2 1 1 1 write fast @write @string
    \\getex -2 1 1 1 write fast @write @string
    \\strlen 2 1 1 1 readonly fast @read @string
    \\del -2 1 -1 1 write @keyspace @write
    \\unlink -2 1 -1 1 write fast @keyspace @write
    \\exists -2 1 -1 1 readonly fast @keyspace @read
    \\getrange 4 1 1 1 readonly @read @string
    \\setrange 4 1 1 1 write denyoom @write @string
    \\
    \\# Bit operations
    \\setbit 4 1 1 1 write denyoom @write @bitmap
    \\getbit 3 1 1 1 readonly fast @read @bitmap
    \\bitcount -2 1 1 1 readonly @read @bitmap
    \\bitop -4 2 -1 1 write denyoom @write @bitmap
    \\bitpos -3 1 1 1 readonly @read @bitmap
    \\bitfield -2 1 1 1 write denyoom @write @bitmap
    \\bitfield_ro -2 1 1 1 readonly fast @read @bitmap
    \\
    \\# List
    \\lpush -3 1 1 1 write denyoom fast @write @list
    \\rpush -3 1 1 1 write denyoom fast @write @list
    \\lpop -2 1 1 1 write fast @write @list
    \\rpop -2 1 1 1 write fast @write @list
    \\lrange 4 1 1 1 readonly @read @list
    \\llen 2 1 1 1 readonly fast @read @list
    \\lindex 3 1 1 1 readonly @read @list
    \\lset 4 1 1 1 write denyoom @write @list
    \\ltrim 4 1 1 1 write @write @list
    \\lrem 4 1 1 1 write @write @list
    \\lpushx -3 1 1 1 write denyoom fast @write @list
    \\rpushx -3 1 1 1 write denyoom fast @write @list
    \\linsert 5 1 1 1 write denyoom @write @list
    \\lpos -3 1 1 1 readonly @read @list
    \\lmove 5 1 2 1 write denyoom @write @list
    \\rpoplpush 3 1 2 1 write denyoom @write @list
    \\blpop -3 1 -2 1 write noscript blocking @write @list @blocking
    \\brpop -3 1 -2 1 write noscript blocking @write @list @blocking
    \\blmove 6 1 2 1 write denyoom noscript blocking @write @list @blocking
    \\
    \\# Set
    \\sadd -3 1 1 1 write denyoom fast @write @set
    \\srem -3 1 1 1 write fast @write @set
    \\sismember 3 1 1 1 readonly fast @read @set
    \\smismember -3 1 1 1 readonly fast @read @set
    \\smembers 2 1 1 1 readonly @read @set
    \\scard 2 1 1 1 readonly fast @read @set
    \\spop -2 1 1 1 write fast @write @set
    \\srandmember -2 1 1 1 readonly @read @set
    \\smove 4 1 2 1 write fast @write @set
    \\sintercard -3 0 0 0 readonly movablekeys @read @set
    \\sunion -2 1 -1 1 readonly @read @set
    \\sinter -2 1 -1 1 readonly @read @set
    \\sdiff -2 1 -1 1 readonly @read @set
    \\sunionstore -3 1 -1 1 write denyoom @write @set
    \\sinterstore -3 1 -1 1 write denyoom @write @set
    \\sdiffstore -3 1 -1 1 write denyoom @write @set
    \\sscan -3 1 1 1 readonly @read @set
    \\
    \\# Hash
    \\hset -4 1 1 1 write denyoom fast @write @hash
    \\hget 3 1 1 1 readonly fast @read @hash
    \\hdel -3 1 1 1 write fast @write @hash
    \\hgetall 2 1 1 1 readonly @read @hash
    \\hkeys 2 1 1 1 readonly @read @hash
    \\hvals 2 1 1 1 readonly @read @hash
    \\hexists 3 1 1 1 readonly fast @read @hash
    \\hlen 2 1 1 1 readonly fast @read @hash
    \\hmget -3 1 1 1 readonly fast @read @hash
    \\hincrby 4 1 1 1 write denyoom fast @write @hash
    \\hincrbyfloat 4 1 1 1 write denyoom fast @write @hash
    \\hsetnx 4 1 1 1 write denyoom fast @write @hash
    \\hscan -3 1 1 1 readonly @read @hash
    \\
    \\# Sorted set
    \\zadd -4 1 1 1 write denyoom fast @write @sortedset
    \\zrem -3 1 1 1 write fast @write @sortedset
    \\zrange -4 1 1 1 readonly @read @sortedset
    \\zrevrange -4 1 1 1 readonly @read @sortedset
    \\zrangebyscore -4 1 1 1 readonly @read @sortedset
    \\zrevrangebyscore -4 1 1 1 readonly @read @sortedset
    \\zscore 3 1 1 1 readonly fast @read @sortedset
    \\zmscore -3 1 1 1 readonly fast @read @sortedset
    \\zcard 2 1 1 1 readonly fast @read @sortedset
    \\zrank -3 1 1 1 readonly fast @read @sortedset
    \\zrevrank -3 1 1 1 readonly fast @read @sortedset
    \\zcount 4 1 1 1 readonly fast @read @sortedset
    \\zincrby 4 1 1 1 write denyoom fast @write @sortedset
    \\zpopmin -2 1 1 1 write fast @write @sortedset
    \\zpopmax -2 1 1 1 write fast @write @sortedset
    \\zrandmember -2 1 1 1 readonly @read @sortedset
    \\zscan -3 1 1 1 readonly @read @sortedset
    \\
    \\# Persistence
    \\save 1 0 0 0 admin noscript no_async_loading no_multi @admin @dangerous
    \\bgsave -1 0 0 0 admin noscript no_async_loading @admin @dangerous
    \\bgrewriteaof 1 0 0 0 admin noscript no_async_loading @admin @dangerous
    \\dbsize 1 0 0 0 readonly fast @keyspace @read
    \\flushdb -1 0 0 0 write @keyspace @write @dangerous
    \\flushall -1 0 0 0 write @keyspace @write @dangerous
    \\
    \\# Pub/Sub
    \\subscribe -2 0 0 0 pubsub noscript loading stale @pubsub
    \\unsubscribe -1 0 0 0 pubsub noscript loading stale @pubsub
    \\publish 3 0 0 0 pubsub loading stale fast @pubsub
    \\pubsub -2 0 0 0
    \\
    \\# Transaction
    \\multi 1 0 0 0 noscript loading stale fast allow_busy @transaction
    \\exec 1 0 0 0 noscript loading stale skip_slowlog @transaction
    \\discard 1 0 0 0 noscript loading stale fast allow_busy @transaction
    \\watch -2 1 -1 1 noscript loading stale fast allow_busy @transaction
    \\unwatch 1 0 0 0 noscript loading stale fast allow_busy @transaction
    \\
    \\# Replication
    \\replicaof 3 0 0 0 admin noscript stale no_async_loading @admin @dangerous
    \\replconf -1 0 0 0 admin noscript loading stale allow_busy @admin @dangerous
    \\psync -3 0 0 0 admin noscript no_async_loading no_multi @admin @dangerous
    \\wait 3 0 0 0 noscript @connection
    \\waitaof 4 0 0 0 noscript loading stale @connection
    \\info -1 0 0 0 loading stale @dangerous
    \\
    \\# Scan
    \\scan -2 0 0 0 readonly @keyspace @read
    \\
    \\# Sort
    \\sort -2 1 1 1 write denyoom movablekeys @write @set @sortedset @list @dangerous
    \\
    \\# Object
    \\object -2 0 0 0
    \\
    \\# Client
    \\client -2 0 0 0
    \\reset 1 0 0 0 noscript loading stale fast no_auth allow_busy @connection
    \\
    \\# Config
    \\config -2 0 0 0
    \\
    \\# Command introspection
    \\command -1 0 0 0 loading stale @connection
    \\
    \\# Connection
    \\hello -1 0 0 0 noscript loading stale fast no_auth allow_busy @connection
    \\auth -2 0 0 0 noscript loading stale fast no_auth allow_busy @connection
    \\echo 2 0 0 0 loading stale fast @connection
    \\quit -1 0 0 0 noscript loading stale fast no_auth allow_busy @connection
    \\select 2 0 0 0 loading stale fast @connection
    \\time 1 0 0 0 loading stale fast
    \\lolwut -1 0 0 0 readonly fast @read
    \\
    \\# Generic key
    \\type 2 1 1 1 readonly fast @keyspace @read
    \\ttl 2 1 1 1 readonly fast @keyspace @read
    \\pttl 2 1 1 1 readonly fast @keyspace @read
    \\persist 2 1 1 1 write fast @keyspace @write
    \\expire -3 1 1 1 write fast @keyspace @write
    \\expireat -3 1 1 1 write fast @keyspace @write
    \\pexpire -3 1 1 1 write fast @keyspace @write
    \\pexpireat -3 1 1 1 write fast @keyspace @write
    \\expiretime 2 1 1 1 readonly fast @keyspace @read
    \\pexpiretime 2 1 1 1 readonly fast @keyspace @read
    \\keys 2 0 0 0 readonly @keyspace @read @dangerous
    \\rename 3 1 2 1 write @keyspace @write
    \\renamenx 3 1 2 1 write fast @keyspace @write
    \\randomkey 1 0 0 0 readonly @keyspace @read
    \\touch -2 1 -1 1 readonly fast @keyspace @read
    \\dump 2 1 1 1 readonly @keyspace @read
    \\restore -4 1 1 1 write denyoom @keyspace @write @dangerous
    \\copy -3 1 2 1 write denyoom @keyspace @write
    \\move 3 1 1 1 write fast @keyspace @write
    \\swapdb 3 0 0 0 write fast @keyspace @write @dangerous
    \\sort_ro -2 1 1 1 readonly movablekeys @read @set @sortedset @list @dangerous
    \\lastsave 1 0 0 0 loading stale fast @admin @dangerous
    \\substr 4 1 1 1 readonly @read @string
    \\lcs -3 1 2 1 readonly @read @string
    \\
    \\# List
    \\lmpop -4 0 0 0 write movablekeys @write @list
    \\blmpop -5 0 0 0 write blocking movablekeys @write @list @blocking
    \\brpoplpush 4 1 2 1 write denyoom noscript blocking @write @list @blocking
    \\
    \\# Hash
    \\hmset -4 1 1 1 write denyoom fast @write @hash
    \\hrandfield -2 1 1 1 readonly @read @hash
    \\hgetdel -5 1 1 1 write fast @write @hash
    \\hgetex -5 1 1 1 write fast @write @hash
    \\hsetex -6 1 1 1 write denyoom fast @write @hash
    \\hstrlen 3 1 1 1 readonly fast @read @hash
    \\hexpire -6 1 1 1 write denyoom fast @write @hash
    \\hpexpire -6 1 1 1 write denyoom fast @write @hash
    \\hexpireat -6 1 1 1 write denyoom fast @write @hash
    \\hpexpireat -6 1 1 1 write denyoom fast @write @hash
    \\hpersist -5 1 1 1 write fast @write @hash
    \\httl -5 1 1 1 readonly fast @read @hash
    \\hpttl -5 1 1 1 readonly fast @read @hash
    \\hexpiretime -5 1 1 1 readonly fast @read @hash
    \\hpexpiretime -5 1 1 1 readonly fast @read @hash
    \\
    \\# Sorted set
    \\zmpop -4 0 0 0 write movablekeys @write @sortedset
    \\bzmpop -5 0 0 0 write blocking movablekeys @write @sortedset @blocking
    \\bzpopmin -3 1 -2 1 write noscript blocking fast @write @sortedset @blocking
    \\bzpopmax -3 1 -2 1 write noscript blocking fast @write @sortedset @blocking
    \\zdiff -3 0 0 0 readonly movablekeys @read @sortedset
    \\zdiffstore -4 1 1 1 write denyoom movablekeys @write @sortedset
    \\zinter -3 0 0 0 readonly movablekeys @read @sortedset
    \\zintercard -3 0 0 0 readonly movablekeys @read @sortedset
    \\zinterstore -4 1 1 1 write denyoom movablekeys @write @sortedset
    \\zunion -3 0 0 0 readonly movablekeys @read @sortedset
    \\zunionstore -4 1 1 1 write denyoom movablekeys @write @sortedset
    \\zlexcount 4 1 1 1 readonly fast @read @sortedset
    \\zrangebylex -4 1 1 1 readonly @read @sortedset
    \\zrevrangebylex -4 1 1 1 readonly @read @sortedset
    \\zrangestore -5 1 2 1 write denyoom @write @sortedset
    \\zremrangebyrank 4 1 1 1 write @write @sortedset
    \\zremrangebyscore 4 1 1 1 write @write @sortedset
    \\zremrangebylex 4 1 1 1 write @write @sortedset
    \\
    \\# HyperLogLog
    \\pfadd -2 1 1 1 write denyoom fast @write @hyperloglog
    \\pfcount -2 1 -1 1 readonly @read @hyperloglog
    \\pfmerge -2 1 -1 1 write denyoom @write @hyperloglog
    \\
    \\# Geo
    \\geoadd -5 1 1 1 write denyoom @write @geo
    \\geodist -4 1 1 1 readonly @read @geo
    \\geohash -2 1 1 1 readonly @read @geo
    \\geopos -2 1 1 1 readonly @read @geo
    \\georadius -6 1 1 1 write denyoom movablekeys @write @geo
    \\georadiusbymember -5 1 1 1 write denyoom movablekeys @write @geo
    \\geosearch -7 1 1 1 readonly @read @geo
    \\geosearchstore -8 1 2 1 write denyoom @write @geo
    \\georadius_ro -6 1 1 1 readonly @read @geo
    \\georadiusbymember_ro -5 1 1 1 readonly @read @geo
    \\
    \\# Pub/Sub
    \\psubscribe -2 0 0 0 pubsub noscript loading stale @pubsub
    \\punsubscribe -1 0 0 0 pubsub noscript loading stale @pubsub
    \\ssubscribe -2 1 -1 1 pubsub noscript loading stale @pubsub
    \\sunsubscribe -1 1 -1 1 pubsub noscript loading stale @pubsub
    \\spublish 3 1 1 1 pubsub loading stale fast @pubsub
    \\
    \\# Stream
    \\xadd -5 1 1 1 write denyoom fast @write @stream
    \\xdel -3 1 1 1 write fast @write @stream
    \\xlen 2 1 1 1 readonly fast @read @stream
    \\xrange -4 1 1 1 readonly @read @stream
    \\xrevrange -4 1 1 1 readonly @read @stream
    \\xtrim -4 1 1 1 write @write @stream
    \\xread -4 0 0 0 readonly blocking movablekeys @read @stream @blocking
    \\xreadgroup -7 0 0 0 write blocking movablekeys @write @stream @blocking
    \\xack -4 1 1 1 write fast @write @stream
    \\xclaim -6 1 1 1 write fast @write @stream
    \\xautoclaim -6 1 1 1 write fast @write @stream
    \\xinfo -2 0 0 0
    \\xgroup -2 0 0 0
    \\xpending -3 1 1 1 readonly @read @stream
    \\xsetid -3 1 1 1 write denyoom fast @write @stream
    \\
    \\# ACL/admin
    \\acl -2 0 0 0
    \\debug -2 0 0 0 admin noscript loading stale @admin @dangerous
    \\slowlog -2 0 0 0
    \\latency -2 0 0 0
    \\memory -2 0 0 0
    \\monitor 1 0 0 0 admin noscript loading stale @admin @dangerous
    \\role 1 0 0 0 noscript loading stale fast @admin @dangerous
    \\failover -1 0 0 0 admin noscript stale @admin @dangerous
    \\shutdown -1 0 0 0 admin noscript loading stale no_multi allow_busy @admin @dangerous
    \\slaveof 3 0 0 0 admin noscript stale no_async_loading @admin @dangerous
    \\cluster -2 0 0 0
    \\sentinel -2 0 0 0 admin loading stale @admin @dangerous
    \\raft -2 0 0 0
    \\module -2 0 0 0
    \\
    \\# Scripting
    \\eval -3 0 0 0 noscript stale skip_monitor no_mandatory_keys @scripting
    \\evalsha -3 0 0 0 noscript stale skip_monitor no_mandatory_keys @scripting
    \\eval_ro -3 0 0 0 readonly noscript stale skip_monitor no_mandatory_keys @scripting
    \\evalsha_ro -3 0 0 0 readonly noscript stale skip_monitor no_mandatory_keys @scripting
    \\script -2 0 0 0
    \\fcall -3 0 0 0 noscript stale skip_monitor no_mandatory_keys @scripting
    \\fcall_ro -3 0 0 0 readonly noscript stale skip_monitor no_mandatory_keys @scripting
    \\function -2 0 0 0
    \\
    \\# Cluster
    \\asking 1 0 0 0 fast @connection
    \\migrate -6 3 3 1 write movablekeys @keyspace @write @dangerous
    \\readonly 1 0 0 0 loading stale fast @connection
    \\readwrite 1 0 0 0 loading stale fast @connection
    \\
    \\# Generic key
    \\delex -2 1 1 1 write fast @write @string
    \\digest 2 1 1 1 readonly fast @read @string
    \\msetex -4 0 0 0 write denyoom movablekeys @write @string
    \\
    \\# Stream
    \\xackdel -5 1 1 1 write fast @write @stream
    \\xcfgset -3 1 1 1 write @write @stream
    \\xdelex -4 1 1 1 write fast @write @stream
    \\
    \\# JSON
    \\json.set -4 1 1 1 write denyoom @write @json
    \\json.get -2 1 1 1 readonly @read @json
    \\json.del -2 1 1 1 write @write @json
    \\json.forget -2 1 1 1 write @write @json
    \\json.type -2 1 1 1 readonly fast @read @json
    \\json.mget -3 1 -2 1 readonly @read @json
    \\json.mset -4 1 -3 3 write denyoom @write @json
    \\json.numincrby 4 1 1 1 write denyoom fast @write @json
    \\json.nummultby 4 1 1 1 write denyoom fast @write @json
    \\json.strappend -3 1 1 1 write denyoom @write @json
    \\json.strlen -2 1 1 1 readonly fast @read @json
    \\json.toggle -2 1 1 1 write fast @write @json
    \\json.clear -2 1 1 1 write @write @json
    \\json.arrappend -4 1 1 1 write denyoom @write @json
    \\json.arrindex -4 1 1 1 readonly @read @json
    \\json.arrinsert -5 1 1 1 write denyoom @write @json
    \\json.arrlen -2 1 1 1 readonly fast @read @json
    \\json.arrpop -2 1 1 1 write @write @json
    \\json.arrtrim 5 1 1 1 write @write @json
    \\json.objkeys -2 1 1 1 readonly fast @read @json
    \\json.objlen -2 1 1 1 readonly fast @read @json
    \\json.resp -2 1 1 1 readonly @read @json
    \\json.merge 4 1 1 1 write denyoom @write @json
    \\json.debug -2 2 2 1 readonly @read @json
    \\
;

const subcommand_lines =
    \\acl|cat -2 0 0 0 noscript loading stale
    \\acl|deluser -3 0 0 0 admin noscript loading stale @admin @dangerous
    \\acl|dryrun -4 0 0 0 admin noscript loading stale @admin @dangerous
    \\acl|genpass -2 0 0 0 noscript loading stale
    \\acl|getuser 3 0 0 0 admin noscript loading stale @admin @dangerous
    \\acl|help 2 0 0 0 loading stale
    \\acl|list 2 0 0 0 admin noscript loading stale @admin @dangerous
    \\acl|load 2 0 0 0 admin noscript loading stale @admin @dangerous
    \\acl|log -2 0 0 0 admin noscript loading stale @admin @dangerous
    \\acl|save 2 0 0 0 admin noscript loading stale @admin @dangerous
    \\acl|setuser -3 0 0 0 admin noscript loading stale @admin @dangerous
    \\acl|users 2 0 0 0 admin noscript loading stale @admin @dangerous
    \\acl|whoami 2 0 0 0 noscript loading stale
    \\client|caching 3 0 0 0 noscript loading stale @connection
    \\client|getname 2 0 0 0 noscript loading stale @connection
    \\client|getredir 2 0 0 0 noscript loading stale @connection
    \\client|help 2 0 0 0 loading stale @connection
    \\client|id 2 0 0 0 noscript loading stale @connection
    \\client|info 2 0 0 0 noscript loading stale @connection
    \\client|kill -3 0 0 0 admin noscript loading stale @admin @dangerous @connection
    \\client|list -2 0 0 0 admin noscript loading stale @admin @dangerous @connection
    \\client|no-evict 3 0 0 0 admin noscript loading stale @admin @dangerous @connection
    \\client|no-touch 3 0 0 0 noscript loading stale @connection
    \\client|pause -3 0 0 0 admin noscript loading stale @admin @dangerous @connection
    \\client|reply 3 0 0 0 noscript loading stale @connection
    \\client|setinfo 4 0 0 0 noscript loading stale @connection
    \\client|setname 3 0 0 0 noscript loading stale @connection
    \\client|tracking -3 0 0 0 noscript loading stale @connection
    \\client|trackinginfo 2 0 0 0 noscript loading stale @connection
    \\client|unblock -3 0 0 0 admin noscript loading stale @admin @dangerous @connection
    \\client|unpause 2 0 0 0 admin noscript loading stale @admin @dangerous @connection
    \\raft|add 4 0 0 0 admin noscript stale @admin @dangerous
    \\raft|nodes 2 0 0 0 admin noscript loading stale @admin @dangerous
    \\raft|remove 3 0 0 0 admin noscript stale @admin @dangerous
    \\
    \\cluster|addslots -3 0 0 0 admin stale no_async_loading @admin @dangerous
    \\cluster|addslotsrange -4 0 0 0 admin stale no_async_loading @admin @dangerous
    \\cluster|bumpepoch 2 0 0 0 admin stale no_async_loading @admin @dangerous
    \\cluster|cancelslotmigrations 2 0 0 0 admin stale no_async_loading @admin @dangerous
    \\cluster|count-failure-reports 3 0 0 0 admin stale @admin @dangerous
    \\cluster|countkeysinslot 3 0 0 0 stale
    \\cluster|delslots -3 0 0 0 admin stale no_async_loading @admin @dangerous
    \\cluster|delslotsrange -4 0 0 0 admin stale no_async_loading @admin @dangerous
    \\cluster|facts -3 0 0 0 admin noscript stale @admin @dangerous
    \\cluster|failover -2 0 0 0 admin stale no_async_loading @admin @dangerous
    \\cluster|flushslots 2 0 0 0 admin stale no_async_loading @admin @dangerous
    \\cluster|forget 3 0 0 0 admin stale no_async_loading @admin @dangerous
    \\cluster|getkeysinslot 4 0 0 0 stale
    \\cluster|getslotmigrations 2 0 0 0 admin stale @admin @dangerous
    \\cluster|help 2 0 0 0 loading stale
    \\cluster|import -6 0 0 0 admin noscript denyoom @admin @dangerous
    \\cluster|info 2 0 0 0 stale
    \\cluster|keyslot 3 0 0 0 stale
    \\cluster|links 2 0 0 0 stale
    \\cluster|meet -4 0 0 0 admin stale no_async_loading @admin @dangerous
    \\cluster|migrateslots -7 0 0 0 admin noscript no_async_loading @admin @dangerous
    \\cluster|migration -3 0 0 0 admin stale no_async_loading @admin @dangerous
    \\cluster|myid 2 0 0 0 stale
    \\cluster|myshardid 2 0 0 0 stale
    \\cluster|nodes 2 0 0 0 stale
    \\cluster|publish -4 0 0 0 admin noscript stale @admin @dangerous
    \\cluster|replicas 3 0 0 0 admin stale @admin @dangerous
    \\cluster|replicate 3 0 0 0 admin stale no_async_loading @admin @dangerous
    \\cluster|reset -2 0 0 0 admin noscript stale @admin @dangerous
    \\cluster|saveconfig 2 0 0 0 admin stale no_async_loading @admin @dangerous
    \\cluster|set-config-epoch 3 0 0 0 admin stale no_async_loading @admin @dangerous
    \\cluster|setslot -4 0 0 0 admin stale no_async_loading @admin @dangerous
    \\cluster|shards 2 0 0 0 stale
    \\cluster|slot-stats -4 0 0 0 stale
    \\cluster|slots 2 0 0 0 stale
    \\command|count 2 0 0 0 loading stale @connection
    \\command|docs -2 0 0 0 loading stale @connection
    \\command|getkeys -4 0 0 0 loading stale @connection
    \\command|getkeysandflags -4 0 0 0 loading stale @connection
    \\command|help 2 0 0 0 loading stale @connection
    \\command|info -2 0 0 0 loading stale @connection
    \\command|list -2 0 0 0 loading stale @connection
    \\config|get -3 0 0 0 admin noscript loading stale @admin @dangerous
    \\config|help 2 0 0 0 loading stale
    \\config|resetstat 2 0 0 0 admin noscript loading stale @admin @dangerous
    \\config|rewrite 2 0 0 0 admin noscript loading stale @admin @dangerous
    \\config|set -4 0 0 0 admin noscript loading stale @admin @dangerous
    \\function|delete 3 0 0 0 write noscript @write @scripting
    \\function|dump 2 0 0 0 noscript @scripting
    \\function|flush -2 0 0 0 write noscript @write @scripting
    \\function|help 2 0 0 0 loading stale @scripting
    \\function|kill 2 0 0 0 noscript allow_busy @scripting
    \\function|list -2 0 0 0 noscript @scripting
    \\function|load -3 0 0 0 write denyoom noscript @write @scripting
    \\function|restore -3 0 0 0 write denyoom noscript @write @scripting
    \\function|stats 2 0 0 0 noscript allow_busy @scripting
    \\latency|doctor 2 0 0 0 admin noscript loading stale @admin @dangerous
    \\latency|graph 3 0 0 0 admin noscript loading stale @admin @dangerous
    \\latency|help 2 0 0 0 loading stale
    \\latency|histogram -2 0 0 0 admin noscript loading stale @admin @dangerous
    \\latency|history 3 0 0 0 admin noscript loading stale @admin @dangerous
    \\latency|latest 2 0 0 0 admin noscript loading stale @admin @dangerous
    \\latency|reset -2 0 0 0 admin noscript loading stale @admin @dangerous
    \\memory|doctor 2 0 0 0
    \\memory|help 2 0 0 0 loading stale
    \\memory|malloc-stats 2 0 0 0
    \\memory|purge 2 0 0 0
    \\memory|stats 2 0 0 0
    \\memory|usage -3 2 2 1 readonly @read
    \\module|help 2 0 0 0 loading stale
    \\module|list 2 0 0 0 admin noscript @admin @dangerous
    \\module|load -3 0 0 0 admin noscript no_async_loading @admin @dangerous
    \\module|loadex -3 0 0 0 admin noscript no_async_loading @admin @dangerous
    \\module|unload 3 0 0 0 admin noscript no_async_loading @admin @dangerous
    \\object|encoding 3 2 2 1 readonly @keyspace @read
    \\object|freq 3 2 2 1 readonly @keyspace @read
    \\object|help 2 0 0 0 loading stale @keyspace
    \\object|idletime 3 2 2 1 readonly @keyspace @read
    \\object|refcount 3 2 2 1 readonly @keyspace @read
    \\pubsub|channels -2 0 0 0 pubsub loading stale @pubsub
    \\pubsub|help 2 0 0 0 loading stale
    \\pubsub|numpat 2 0 0 0 pubsub loading stale @pubsub
    \\pubsub|numsub -2 0 0 0 pubsub loading stale @pubsub
    \\pubsub|shardchannels -2 0 0 0 pubsub loading stale @pubsub
    \\pubsub|shardnumsub -2 0 0 0 pubsub loading stale @pubsub
    \\script|debug 3 0 0 0 noscript @scripting
    \\script|exists -3 0 0 0 noscript @scripting
    \\script|flush -2 0 0 0 noscript @scripting
    \\script|help 2 0 0 0 loading stale @scripting
    \\script|kill 2 0 0 0 noscript allow_busy @scripting
    \\script|load 3 0 0 0 noscript stale @scripting
    \\slowlog|get -2 0 0 0 admin loading stale @admin @dangerous
    \\slowlog|help 2 0 0 0 loading stale
    \\slowlog|len 2 0 0 0 admin loading stale @admin @dangerous
    \\slowlog|reset 2 0 0 0 admin loading stale @admin @dangerous
    \\xgroup|create -5 2 2 1 write denyoom @write @stream
    \\xgroup|createconsumer 5 2 2 1 write denyoom @write @stream
    \\xgroup|delconsumer 5 2 2 1 write @write @stream
    \\xgroup|destroy 4 2 2 1 write @write @stream
    \\xgroup|help 2 0 0 0 loading stale @stream
    \\xgroup|setid -5 2 2 1 write @write @stream
    \\xinfo|consumers 4 2 2 1 readonly @read @stream
    \\xinfo|groups 3 2 2 1 readonly @read @stream
    \\xinfo|help 2 0 0 0 loading stale @stream
    \\xinfo|stream -3 2 2 1 readonly @read @stream
;

pub const all: []const Command = parseAll(lines, groups, subcommands.len);

/// Of all commands. Those of one command are next to each other.
const subcommands: []const Command = parseAll(subcommand_lines, &.{}, 0);

pub const numbers_count = all.len + subcommands.len;

const Group = struct { name: []const u8, commands: []const Command };

/// The subcommands by the command that they belong to. Every test program has to work this out
/// while it is compiled, so nothing here looks at each command for each subcommand.
const groups: []const Group = grouped: {
    @setEvalBranchQuota(20_000);
    var found: []const Group = &.{};
    var start: usize = 0;
    while (start < subcommands.len) {
        const name = subcommands[start].name;
        const prefix = name[0 .. std.mem.findScalar(u8, name, '|').? + 1];
        var end = start + 1;
        while (end < subcommands.len and
            std.mem.startsWith(u8, subcommands[end].name, prefix)) end += 1;
        const group: Group = .{
            .name = prefix[0 .. prefix.len - 1],
            .commands = subcommands[start..end],
        };
        found = found ++ .{group};
        start = end;
    }
    break :grouped found;
};

/// The first one gets `first_number`.
fn parseAll(
    comptime text: []const u8,
    comptime with: []const Group,
    comptime first_number: u16,
) []const Command {
    @setEvalBranchQuota(400_000);
    var count: usize = 0;
    var counting = std.mem.tokenizeScalar(u8, text, '\n');
    while (counting.next()) |line| count += @intFromBool(line[0] != '#');

    var commands: [count]Command = undefined;
    var index: usize = 0;
    var it = std.mem.tokenizeScalar(u8, text, '\n');
    while (it.next()) |line| {
        if (line[0] == '#') continue;
        commands[index] = parse(line, with, first_number + index);
        index += 1;
    }
    const parsed = commands;
    return &parsed;
}

fn parse(comptime line: []const u8, comptime with: []const Group, comptime place: u16) Command {
    var words = std.mem.tokenizeScalar(u8, line, ' ');
    const name = words.next().?;
    const name_upper = upper: {
        var text: [name.len]u8 = undefined;
        _ = std.ascii.upperString(&text, name);
        break :upper text;
    };
    var command: Command = .{
        .name = name,
        .name_upper = &name_upper,
        .arity = number(words.next().?),
        .first_key = number(words.next().?),
        .last_key = number(words.next().?),
        .step = number(words.next().?),
        .flags = &.{},
        .categories = &.{},
        .number = place,
    };
    while (words.next()) |word| {
        if (word[0] == '@') {
            command.categories = command.categories ++ .{word};
        } else {
            command.flags = command.flags ++ .{word};
            command.flag_bits |= bitOf(word);
        }
    }
    if (command.hasFlag("no_mandatory_keys")) {
        command.flags = command.flags ++ .{"movablekeys"};
        command.flag_bits |= bitOf("movablekeys");
    }
    const speed = if (command.hasFlag("fast")) "@fast" else "@slow";
    command.categories = command.categories ++ .{speed};
    for (with) |group| {
        if (std.mem.eql(u8, group.name, command.name)) command.subcommands = group.commands;
    }
    return command;
}

fn number(comptime text: []const u8) i32 {
    return std.fmt.parseInt(i32, text, 10) catch unreachable; // The table has numbers there
}

/// Every command at the place that its name says, see `placeOf`, or the next one that is free.
const by_name: [1024]?*const Command = places: {
    @setEvalBranchQuota(400_000);
    var places: [1024]?*const Command = @splat(null);
    for (.{ all, subcommands }) |commands| for (commands) |*command| {
        var place = placeOf(command.name);
        while (places[place] != null) place +%= 1;
        places[place] = command;
    };
    break :places places;
};

/// The same for a name in any case.
fn placeOf(name: []const u8) u10 {
    var hash: u32 = 0;
    for (name) |byte| hash = (hash ^ (byte | 0x20)) *% 0x0100_0193;
    return @truncate(hash >> 16);
}

/// `name` is in any case, and may be the one of a subcommand.
pub fn find(name: []const u8) ?*const Command {
    if (name.len > name_len_max) return null;
    var place = placeOf(name);
    while (by_name[place]) |command| : (place +%= 1) {
        // Nearly all clients write a name in one of two ways
        if (std.mem.eql(u8, command.name_upper, name)) return command;
        if (std.ascii.eqlIgnoreCase(command.name, name)) return command;
    }
    return null;
}

/// The command or subcommand that has a number below `numbers_count`.
pub fn withNumber(wanted: usize) *const Command {
    if (wanted < subcommands.len) return &subcommands[wanted];
    return &all[wanted - subcommands.len];
}

/// A longer word is no command.
const name_len_max = longest: {
    var len: usize = 0;
    for (.{ all, subcommands }) |commands| for (commands) |command| {
        len = @max(len, command.name.len);
    };
    break :longest len;
};

/// What `entries` says of some commands, by their numbers, and null for the others. An entry has
/// the name of a command, in any case, and a `T`. What is said of a command is so for all of its
/// subcommands.
pub fn listed(comptime T: type, comptime entries: anytype) [numbers_count]?T {
    @setEvalBranchQuota(400_000);
    var found: [numbers_count]?T = @splat(null);
    for (entries) |entry| {
        const command = find(entry[0]) orelse @compileError("no command " ++ entry[0]);
        found[command.number] = entry[1];
        for (command.subcommands) |subcommand| found[subcommand.number] = entry[1];
    }
    return found;
}

/// The command that these words call: a subcommand if the first one has any. Null if there is none.
pub fn findCalled(words: []const []const u8) ?*const Command {
    const command = find(words[0]) orelse return null;
    if (command.subcommands.len == 0 or words.len == 1) return command;
    for (command.subcommands) |*subcommand| {
        const name = subcommand.name[command.name.len + 1 ..];
        if (std.ascii.eqlIgnoreCase(name, words[1])) return subcommand;
    }
    return null;
}

const testing = std.testing;

test "find knows a command in any case" {
    const command = find("gEt").?;
    try testing.expectEqualStrings("get", command.name);
    try testing.expect(command.hasFlag("readonly"));
    try testing.expect(command.isIn("@STRING"));
    try testing.expect(command.isIn("@fast"));
    try testing.expect(!command.isIn("@slow"));
    try testing.expect(command.takes(2));
    try testing.expect(!command.takes(3));
    try testing.expect(find("del").?.takes(20));
    try testing.expect(!find("del").?.takes(1));
    try testing.expectEqual(null, find("nosuchcommand"));
    try testing.expectEqual(null, find("ge"));
}

test "no command is there twice" {
    for (all, 0..) |command, index| {
        for (all[index + 1 ..]) |other| {
            try testing.expect(!std.mem.eql(u8, command.name, other.name));
        }
    }
}

test "findCalled finds subcommands" {
    const command = findCalled(&.{ "Config", "GET", "x" }).?;
    try testing.expectEqualStrings("config|get", command.name);
    try testing.expect(command.isIn("@admin"));
    try testing.expectEqual(null, findCalled(&.{ "config", "nosuchsubcommand" }));
    try testing.expectEqualStrings("config", findCalled(&.{"config"}).?.name);
    try testing.expectEqualStrings("get", findCalled(&.{ "get", "set" }).?.name);
    try testing.expectEqual(5, find("config").?.subcommands.len);

    var is_seen: [numbers_count]bool = @splat(false);
    for (all) |*parent| {
        is_seen[parent.number] = true;
        for (parent.subcommands) |*subcommand| is_seen[subcommand.number] = true;
    }
    for (is_seen) |seen| try testing.expect(seen);
}
