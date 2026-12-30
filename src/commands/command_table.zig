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
    /// The number of words with the name, or if it is negative, the least number.
    arity: i32,
    first_key: i32,
    last_key: i32,
    step: i32,
    flags: []const []const u8,
    /// Each with the `@` in front.
    categories: []const []const u8,
    /// Their names have the one of this command and a `|` in front, like `config|get`.
    subcommands: []const Command = &.{},

    pub fn hasFlag(self: *const Command, name: []const u8) bool {
        for (self.flags) |flag| {
            if (std.mem.eql(u8, flag, name)) return true;
        }
        return false;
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
    \\hotkeys -2 0 0 0 admin loading stale @admin @dangerous
    \\msetex -4 0 0 0 write denyoom movablekeys @write @string
    \\
    \\# Vector Set
    \\vadd -6 1 1 1 write denyoom @write
    \\vcard 2 1 1 1 readonly fast @read
    \\vdim 2 1 1 1 readonly fast @read
    \\vemb 3 1 1 1 readonly fast @read
    \\vgetattr 3 1 1 1 readonly fast @read
    \\vinfo 2 1 1 1 readonly fast @read
    \\vismember 3 1 1 1 readonly fast @read
    \\vlinks 3 1 1 1 readonly fast @read
    \\vrandmember -2 1 1 1 readonly random @read
    \\vrange -4 1 1 1 readonly @read
    \\vrem -3 1 1 1 write fast @write
    \\vsetattr 4 1 1 1 write fast @write
    \\vsim -4 1 1 1 readonly @read
    \\
    \\# Stream
    \\xackdel -5 1 1 1 write fast @write @stream
    \\xcfgset -3 1 1 1 write @write @stream
    \\xdelex -4 1 1 1 write fast @write @stream
    \\
    \\# Bloom Filter
    \\bf.reserve -4 1 1 1 write denyoom @write @bloom
    \\bf.add 3 1 1 1 write denyoom fast @write @bloom
    \\bf.madd -3 1 1 1 write denyoom fast @write @bloom
    \\bf.exists 3 1 1 1 readonly fast @read @bloom
    \\bf.mexists -3 1 1 1 readonly fast @read @bloom
    \\bf.insert -3 1 1 1 write denyoom @write @bloom
    \\bf.info -2 1 1 1 readonly @read @bloom
    \\bf.card 2 1 1 1 readonly fast @read @bloom
    \\bf.scandump 3 1 1 1 readonly @read @bloom
    \\bf.loadchunk 4 1 1 1 write denyoom @write @bloom
    \\
    \\# Cuckoo Filter
    \\cf.reserve -3 1 1 1 write denyoom @write @cuckoo
    \\cf.add 3 1 1 1 write denyoom fast @write @cuckoo
    \\cf.addnx 3 1 1 1 write denyoom fast @write @cuckoo
    \\cf.exists 3 1 1 1 readonly fast @read @cuckoo
    \\cf.mexists -3 1 1 1 readonly fast @read @cuckoo
    \\cf.del 3 1 1 1 write fast @write @cuckoo
    \\cf.count 3 1 1 1 readonly fast @read @cuckoo
    \\cf.insert -4 1 1 1 write denyoom @write @cuckoo
    \\cf.insertnx -4 1 1 1 write denyoom @write @cuckoo
    \\cf.info 2 1 1 1 readonly @read @cuckoo
    \\cf.scandump 3 1 1 1 readonly @read @cuckoo
    \\cf.loadchunk 4 1 1 1 write denyoom @write @cuckoo
    \\
    \\# Count-Min Sketch
    \\cms.initbydim 4 1 1 1 write denyoom @write @cms
    \\cms.initbyprob 4 1 1 1 write denyoom @write @cms
    \\cms.incrby -4 1 1 1 write denyoom fast @write @cms
    \\cms.query -3 1 1 1 readonly fast @read @cms
    \\cms.merge -3 1 -1 1 write denyoom @write @cms
    \\cms.info 2 1 1 1 readonly @read @cms
    \\
    \\# TopK
    \\topk.reserve -3 1 1 1 write denyoom @write @topk
    \\topk.add -3 1 1 1 write denyoom fast @write @topk
    \\topk.incrby -4 1 1 1 write denyoom fast @write @topk
    \\topk.query -3 1 1 1 readonly fast @read @topk
    \\topk.count -3 1 1 1 readonly fast @read @topk
    \\topk.list -2 1 1 1 readonly @read @topk
    \\topk.info 2 1 1 1 readonly @read @topk
    \\
    \\# T-Digest
    \\tdigest.create -2 1 1 1 write denyoom @write @tdigest
    \\tdigest.add -3 1 1 1 write denyoom fast @write @tdigest
    \\tdigest.reset 2 1 1 1 write @write @tdigest
    \\tdigest.merge -4 1 1 1 write denyoom movablekeys @write @tdigest
    \\tdigest.quantile -3 1 1 1 readonly @read @tdigest
    \\tdigest.cdf -3 1 1 1 readonly @read @tdigest
    \\tdigest.min 2 1 1 1 readonly @read @tdigest
    \\tdigest.max 2 1 1 1 readonly @read @tdigest
    \\tdigest.rank -3 1 1 1 readonly @read @tdigest
    \\tdigest.revrank -3 1 1 1 readonly @read @tdigest
    \\tdigest.byrank -3 1 1 1 readonly @read @tdigest
    \\tdigest.byrevrank -3 1 1 1 readonly @read @tdigest
    \\tdigest.info 2 1 1 1 readonly @read @tdigest
    \\tdigest.trimmed_mean 4 1 1 1 readonly @read @tdigest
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
    \\# Search
    \\ft.create -2 1 1 1 write denyoom @write @search
    \\ft._list 1 0 0 0 readonly @read @search
    \\ft.dropindex -2 1 1 1 write @write @search
    \\ft.info 2 1 1 1 readonly @read @search
    \\ft.alter -3 1 1 1 write denyoom @write @search
    \\ft.search -3 1 1 1 readonly @read @search
    \\ft.aggregate -3 1 1 1 readonly @read @search
    \\ft.explain -3 1 1 1 readonly @read @search
    \\ft.explaincli -3 1 1 1 readonly @read @search
    \\ft.profile -4 1 1 1 readonly @read @search
    \\ft.spellcheck -3 1 1 1 readonly @read @search
    \\ft.cursor -3 0 0 0 readonly @read @search
    \\ft.aliasadd 3 0 0 0 write denyoom @write @search
    \\ft.aliasdel 2 0 0 0 write @write @search
    \\ft.aliasupdate 3 0 0 0 write denyoom @write @search
    \\ft.dictadd -3 0 0 0 write denyoom @write @search
    \\ft.dictdel -3 0 0 0 write @write @search
    \\ft.dictdump 2 0 0 0 readonly @read @search
    \\ft.syndump 2 1 1 1 readonly @read @search
    \\ft.synupdate -4 1 1 1 write denyoom @write @search
    \\ft.sugadd -4 1 1 1 write denyoom fast @write @search
    \\ft.sugget -3 1 1 1 readonly @read @search
    \\ft.suglen 2 1 1 1 readonly fast @read @search
    \\ft.sugdel 3 1 1 1 write fast @write @search
    \\ft.tagvals 3 1 1 1 readonly @read @search
    \\ft.config -2 0 0 0 admin loading stale @admin @dangerous @search
    \\ft.hybrid -4 1 1 1 readonly @read @search
    \\
    \\# Time Series
    \\ts.create -2 1 1 1 write denyoom @write @timeseries
    \\ts.alter -2 1 1 1 write @write @timeseries
    \\ts.add -4 1 1 1 write denyoom fast @write @timeseries
    \\ts.madd -4 1 -1 3 write denyoom @write @timeseries
    \\ts.incrby -3 1 1 1 write denyoom fast @write @timeseries
    \\ts.decrby -3 1 1 1 write denyoom fast @write @timeseries
    \\ts.del 4 1 1 1 write @write @timeseries
    \\ts.get -2 1 1 1 readonly @read @timeseries
    \\ts.info -2 1 1 1 readonly @read @timeseries
    \\ts.mget -2 0 0 0 readonly @read @timeseries
    \\ts.range -4 1 1 1 readonly @read @timeseries
    \\ts.revrange -4 1 1 1 readonly @read @timeseries
    \\ts.mrange -4 0 0 0 readonly @read @timeseries
    \\ts.mrevrange -4 0 0 0 readonly @read @timeseries
    \\ts.queryindex -2 0 0 0 readonly @read @timeseries
    \\ts.createrule -4 1 2 1 write @write @timeseries
    \\ts.deleterule 3 1 2 1 write @write @timeseries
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

pub const all: []const Command = parseAll(lines, groups);

/// Of all commands. Those of one command are next to each other.
const subcommands: []const Command = parseAll(subcommand_lines, &.{});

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

fn parseAll(comptime text: []const u8, comptime with: []const Group) []const Command {
    @setEvalBranchQuota(400_000);
    var count: usize = 0;
    var counting = std.mem.tokenizeScalar(u8, text, '\n');
    while (counting.next()) |line| count += @intFromBool(line[0] != '#');

    var commands: [count]Command = undefined;
    var index: usize = 0;
    var it = std.mem.tokenizeScalar(u8, text, '\n');
    while (it.next()) |line| {
        if (line[0] == '#') continue;
        commands[index] = parse(line, with);
        index += 1;
    }
    const parsed = commands;
    return &parsed;
}

fn parse(comptime line: []const u8, comptime with: []const Group) Command {
    var words = std.mem.tokenizeScalar(u8, line, ' ');
    var command: Command = .{
        .name = words.next().?,
        .arity = number(words.next().?),
        .first_key = number(words.next().?),
        .last_key = number(words.next().?),
        .step = number(words.next().?),
        .flags = &.{},
        .categories = &.{},
    };
    while (words.next()) |word| {
        if (word[0] == '@') {
            command.categories = command.categories ++ .{word};
        } else {
            command.flags = command.flags ++ .{word};
        }
    }
    if (command.hasFlag("no_mandatory_keys")) command.flags = command.flags ++ .{"movablekeys"};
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

const by_name = map: {
    @setEvalBranchQuota(400_000);
    var entries: [numbers_count]struct { []const u8, *const Command } = undefined;
    for (entries[0..all.len], all) |*entry, *command| entry.* = .{ command.name, command };
    for (entries[all.len..], subcommands) |*entry, *command| entry.* = .{ command.name, command };
    break :map std.StaticStringMapWithEql(
        *const Command,
        std.static_string_map.eqlAsciiIgnoreCase,
    ).initComptime(entries);
};

/// `name` is in any case, and may be the one of a subcommand.
pub fn find(name: []const u8) ?*const Command {
    return by_name.get(name);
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

/// Every command and every subcommand has a number below this.
pub const numbers_count = all.len + subcommands.len;

pub fn numberOf(command: *const Command) usize {
    const place = (@intFromPtr(command) -% @intFromPtr(all.ptr)) / @sizeOf(Command);
    if (place < all.len) return place;
    return all.len + (@intFromPtr(command) - @intFromPtr(subcommands.ptr)) / @sizeOf(Command);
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
        is_seen[numberOf(parent)] = true;
        for (parent.subcommands) |*subcommand| is_seen[numberOf(subcommand)] = true;
    }
    for (is_seen) |seen| try testing.expect(seen);
}
