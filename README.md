# Zoltraak

A data store in memory that speaks the protocol of Redis, written in Zig.

> **Zoltraak is experimental.** Do not keep data in it that you have nowhere else, and expect its files
> to change again.
>
> **Version 0.2.14 and older ones lose data**: most commands are gone after a restart. If you have one of
> them, the [changelog](CHANGELOG.md) says under 0.3.0 what to do before you start this one.

It has the data types and almost every command of Redis 7.0. CI sends the same 40,000 random commands to
Redis and to Zoltraak and compares each reply and what is stored.

The job queue BullMQ runs on it as it is. CI does one of each thing that it can do on both and compares
what comes out, and kills the server three times while 50 connections add and do jobs: none is lost.
Sidekiq 8.1, Celery 5.7, RQ 3.1, Dramatiq 2.2 and Huey 3.6 have done the same on both too, when they were
tried once in December 2026.

## What Differs from Redis 7.0

- **Clusters and Sentinel work in another way.** Three servers that take each other's place are
  [a group](#three-servers), without a Sentinel, and clients that use one can use the group. Several
  groups are [a cluster](#more-than-one-group) for clients of Redis Cluster, but it is not set up with
  `redis-cli --cluster`. A server that stands alone is all of a cluster for such a client.
- **No TLS.** Between machines, put a tunnel around it.
- **The file with settings is TOML**, and not a `redis.conf`. See [Settings](#settings) for how to move one.
- **After a power failure the last second of writes can be missing**, unless `appendfsync` is `always`.
  See [Data on disk](#data-on-disk).
- **The log is not that of Redis.** `appendonlydir` has a format of its own. Each of the two can be a
  replica of the other one, and `dump.rdb` and single values go
  [from one to the other](#from-redis-and-back).
- **It has fewer settings.** `CONFIG SET` refuses a change that would do nothing here. See
  [Settings](#settings).
- A HyperLogLog that a version up to 0.3.0 made is no string that `GET` can read. New ones are.
- `RESTORE-ASKING`, `PFDEBUG` and `PFSELFTEST` are missing.
- It is slower. Commands run one at a time as in Redis, but each connection has a thread.

CI runs on Linux, with x86 and ARM processors, and on macOS. Other systems are not tested.

## Start It

Zoltraak needs Zig 0.17.1 or a later 0.17.x, and LuaJIT (`libluajit-5.1-dev` on Debian and Ubuntu,
`brew install luajit` on a Mac).

```bash
git clone --branch v0.3.0 https://github.com/yusa-imit/zoltraak.git
cd zoltraak
zig build -Doptimize=fast
./zig-out/bin/zoltraak --port 6379
```

It listens on 127.0.0.1 unless `--host` says otherwise, and takes clients of other machines only if
there is a password (`--requirepass`) or `--protected-mode no`. Clients for Redis can use it:

```
$ redis-cli
127.0.0.1:6379> SET session token EX 60
OK
127.0.0.1:6379> TTL session
(integer) 60
127.0.0.1:6379> RPUSH tasks one two
(integer) 2
127.0.0.1:6379> BLPOP tasks 0
1) "tasks"
2) "one"
```

There is a client in it too, and `redis-cli` works as well:

```console
$ zoltraak-cli SET greeting "hello there"
OK
$ zoltraak-cli --json LRANGE todo 0 -1
["bread","milk"]
$ zoltraak-cli < commands.txt
```

It writes what the server says to a pipe or a file, and to a terminal what it is as well, such as
`(integer) 1`. Other forms are `--csv` and `--json`. It ends with 1 if a command was an error. `--tui` shows
the keys and what they have, `/` finds some of them, and `--help` has the rest.

Without a command it reads them, one in each line. In a terminal the arrow keys go through older ones, from
`~/.zoltraak_history` too, and Tab completes a name. Lines with a password are not kept.

### Data on disk

The server keeps its data in the directory where it was started, or in the one of `--dir`, so give each
server its own.

- `appendonlydir` has a snapshot, and a log with every command that changed data since. A client gets
  its reply after the change is in the log, and the server reads both when it starts. A new snapshot
  takes the place of the log when that has grown as long as the last one, and both together are
  longer than 64 MB. `auto-aof-rewrite-percentage` and `auto-aof-rewrite-min-size` change that, and
  `BGREWRITEAOF` asks for one now. A child process writes it, as in Redis. Other clients wait some
  10 ms for each GB of data until that is there, and the machine needs memory for what they change
  until it is done. The files are written by [strata](https://github.com/yusa-imit/strata). They
  belong together, so copy the whole directory, while the server is stopped.
- `dump.rdb` is the snapshot of `SAVE` or `BGSAVE`, in the format of Redis. A child process writes it,
  and other clients go on also during `SAVE`. The server only reads it while there is no
  `appendonlydir`. To go back to a snapshot, stop the server, move `appendonlydir` away and start it
  again.

The server does not start if it cannot read its data, and says where a file is damaged. The end of a
log that a crash has cut off is no damage: what is left of the last write is removed.

```
$ zoltraak --check-log --dir data
appendonlydir/wal-00000001.log is damaged after byte 29676.
What can be kept: the snapshot of 2026-12-29 04:27:46 UTC and 7300 commands after it, until 2026-12-29 09:12:03 UTC.
What is lost: all that is missing there, and 30 commands after it, until 2026-12-29 09:12:40 UTC. A replica, or a copy of the directory, may still have them.
`zoltraak --repair-log` does that, and gives the damaged files another name.
```

`--repair-log` makes a new `appendonlydir` with the newest whole snapshot and the commands after it, up to
the damage. The old one stays there as `appendonlydir.damaged`, and the commands after the damage only
there: they may need what is missing. If no snapshot is whole, it changes nothing and says what else can
help. A server of a group gets its data from the others instead, see below.

The data survives a server that is killed. What survives a power failure is up to `appendfsync`:

- `everysec`, which is the default: all but about the last second.
- `always`: everything that a client got a reply for. Replies wait until the change is on the disk,
  and many clients share one such wait.
- `no`: what the system has written by itself, which can be half a minute old.

`appendonly` is always `yes`. There are no snapshots at certain times, so `save` can only be empty.

A new version converts the files of version 0.2.14 and before when it first starts, and keeps
them as `appendonly.aof.v1` and `dump.rdb.v1`. An older version cannot read the new files. **Add places
again with `GEOADD`**: they had other numbers in these versions, and are found too near to the equator
now.

If there is a new `appendonly.aof` beside `appendonlydir`, from an older version that ran here in
between, the server does not start until you move one of the two away.

### From Redis and back

Zoltraak can take the place of a Redis or a Valkey while clients go on, and give it back. It is a replica
of it first:

1. Start Zoltraak with `--replicaof host:port`. If there is a password, `CONFIG SET masterauth` says it on
   both, and `masteruser` the name that belongs to it.
2. Wait until `INFO replication` says `master_link_status:up` here. It has all databases and functions
   then, follows whatever changes, and clients can read here already.
3. Look whether `unexpected_error_replies` in `INFO stats` is 0 here. It counts the commands of the Redis
   that are not possible here, and the log names them. Some data would be missing.
4. Send the Redis `FAILOVER TO host port`, with the address of Zoltraak. It lets clients wait that want to
   write, until Zoltraak has everything, and is its replica from then on. Clients that have waited get a
   `READONLY` error and have to go to Zoltraak.

To go back, send Zoltraak `FAILOVER TO host port`, with the address of the Redis. No write that had a reply
is lost either way, and for clients it takes a moment: in a test with 16 of them that write, none waited
for more than 20 ms. A Redis that was not there before can follow too, with `REPLICAOF`. It has to be 7.0
or a later one, and has nothing of what it has no type for, see below. It cannot follow a group of
[three servers](#three-servers). Zoltraak can become the first one of a group after its next start.

An older Redis leads only once. Instead of `FAILOVER` send it `CLIENT PAUSE 5000 WRITE`. When `INFO
replication` has the same `master_repl_offset` on both, nothing is on its way any more, and `REPLICAOF NO
ONE` lets Zoltraak lead.

If the link is cut for a moment, it goes on where it was. The server that leads needs memory for that as
for any replica, and Zoltraak needs memory for a copy of the whole `dump.rdb` until the data is in its
place.

With a file it goes without a link between the two. Let no client write to the Redis any more, send it
`SAVE`, and start Zoltraak in an empty directory with a copy of its `dump.rdb`. That file stays there as
`dump.rdb.redis`. It may be from any version since 2.6. The server does not start with one that has a
value it cannot read, such as those of modules, and names the key. An `appendonlydir` or
`appendonly.aof` of a Redis is not read, so `SAVE` is needed also there.

The other way it is the same: `SAVE` here, and start a Redis 7.0 or later with the `dump.rdb`, and with
`appendonly no`, which `CONFIG SET appendonly yes` can change once the data is there. If a field of a
hash expires, it has to be 7.4 or later. Redis leaves out what it has no type for, such as the values
that `JSON.SET` makes, and streams with `XADD ... IDMP`. The log of Zoltraak says how many keys these are.

Single keys go both ways with `MIGRATE`, or with `DUMP` and `RESTORE`, while clients go on. All of this
is tested with Redis 7.0 and Valkey 7.2. What only later versions write is read as the source of Redis
says, and has not been tried with one of them.

### Many clients

Each connection has a thread, and the commands of all of them run one at a time. A client that is
slow, blocked or does not read its replies delays nobody else.

- `maxclients` (10,000) is the most clients at once. The system has to allow as many threads and
  open files; the server raises its own limit of files as far as it may.
- `client-output-buffer-limit` is how many bytes may wait for a client that does not read them
  before it is cut off.
- `CLIENT LIST` shows who is connected.

### Replicas

`zoltraak --port 6380 --replicaof 127.0.0.1:6379`, or `REPLICAOF host port`, makes a copy of another
Zoltraak that clients can read, or [of a Redis](#from-redis-and-back). It cannot be a replica of another
replica of Zoltraak.

A replica that loses its primary keeps its data, links again by itself and gets what it has missed. If
that is more than `repl-backlog-size` (1 MB), it takes all data anew. By itself none takes the place of
a primary that is gone: send `REPLICAOF NO ONE` to the replica that shall do so, and `REPLICAOF` with its
address to the others. Those that had as much go on from there, and need not take all data anew.

Redis Sentinel can do that. Tell three Sentinels of Redis 7.0 of the primary with `sentinel monitor`, as
for a Redis. What the primary had not sent to a replica when it went is lost, as with Redis. In
[a group](#three-servers) nothing is.

In a container, or behind an address that is not its own, a replica has to say where others reach it:
start it with `--replica-announce-ip db2.example.org --replica-announce-port 6380`. The primary tells that
to Sentinels and to whoever asks with `ROLE` or `INFO`. Of several replicas, Sentinel prefers the one with
the lowest `replica-priority`, and never takes one with 0.

To let a replica lead while both run, send `FAILOVER` to the primary. It holds writes back until the
replica has everything, which takes a moment, and is its replica from then on. Clients that have waited to
write get a `READONLY` error and have to go to the other one. `FAILOVER TO host port TIMEOUT 1000` names
the replica and gives up after a second, and `FAILOVER ABORT` at any time. If there is a password, both
need `masterauth`. Other replicas have to be told with `REPLICAOF` here too, and `replicaof` has to be right
when a server is started again.

A client that must not lose what it has written can wait: `WAIT 1 100` until a replica has it, or 100 ms,
and `WAITAOF 1 1 100` until it is on the disk of this server and of a replica.

### Three servers

Three servers can be a group that goes on when one of them is gone, and loses nothing that a client got
a reply for. Start each on a machine of its own, in an empty directory:

```bash
NODES=1=10.0.0.1:6379,2=10.0.0.2:6379,3=10.0.0.3:6379
zoltraak --host 10.0.0.1 --requirepass secret --raft-nodes $NODES --raft-id 1   # on the first
zoltraak --host 10.0.0.2 --requirepass secret --raft-nodes $NODES --raft-id 2   # on the second
zoltraak --host 10.0.0.3 --requirepass secret --raft-nodes $NODES --raft-id 3   # on the third
```

One of them leads and runs all commands. It replies when two of the three have the change on their
disks, so `appendfsync` does not matter here. If the leader goes, one of the others takes its place
after about `raft-timeout` (1000 ms). A client that waited for a reply then loses its connection, and
cannot know whether its command was done, as with any server that is gone.

- **Finding the leader:** `ROLE` and `INFO replication` say on every server which one leads. The others
  refuse commands about data with `READONLY`, and name it. A client that sends `READONLY` first may
  read there what can be a little old.
- **Clients that use Sentinel** find the leader by themselves. Give them the addresses of the three
  servers as those of the Sentinels, and `zoltraak` as the name of the master, or what `raft-name`
  says. Each server answers `SENTINEL get-master-addr-by-name` and the others that such a client asks,
  and tells who listens to `+switch-master` when another one leads.
- **The network:** the servers talk to each other on the port for clients plus 10,000, or on the one
  after an `@`, as in `1=10.0.0.1:6379@7000`. Nothing protects that port: whoever reaches it can change
  all data. Keep it in a network of your own.
- **Data on disk:** it is in `raftdir`, which is all that a server of a group reads when it starts.
- **Memory:** the log is in memory twice, which `maxmemory` does not count. `raft-log-size` (128 MB) is
  its greatest length, the same on all servers. A command that changes more than about an eighth of
  that at once is refused.
- **What each server has for itself:** the users, the settings and the list of clients. Set them on all.

A group of five goes on without two of them. With two servers nothing is gained: it stops when one is
gone.

Servers can come and go while the group works. A new one starts in an empty directory with the list of
those that are there, and itself with a `+` in front. Then tell the one that leads:

```bash
zoltraak --host 10.0.0.4 --requirepass secret --raft-id 4 \
  --raft-nodes 1=10.0.0.1:6379,2=10.0.0.2:6379,3=10.0.0.3:6379,+4=10.0.0.4:6379
redis-cli -h 10.0.0.1 -a secret RAFT ADD 4 10.0.0.4:6379
```

It gets the data, and counts as one of the servers as soon as it has caught up: `RAFT NODES` says
`voter` then, and `joining` before. Wait for that before you stop another one: up to then the group
needs most of the old servers. `RAFT REMOVE 1` takes a server out, also one that is gone for good or the
one that leads. It is refused if too few of the others are there to go on.

- **A server that has lost its `raftdir`** must not come back as it was: it could agree to something for
  a second time, and the group could lose data. Take it out, and take it in with a number that no
  server has had, which `RAFT ADD` sees to.
- **`raft-nodes` counts only at the first start.** From then on the group itself knows its servers. If
  one moves to another address, `RAFT ADD` with its old number tells the others.

**A server that has data already** can be the first one of a group. Stop it, and start it again in the
same directory as a group of one. Then take the others in, one after the other, as above:

```bash
zoltraak --host 10.0.0.1 --requirepass secret --raft-id 1 --raft-nodes 1=10.0.0.1:6379
```

The data goes into the log of the group, and the others get all of it. What the server had before stays
in `appendonlydir.before-group`, which nobody reads any more: delete it when the group works.

### More than one group

Groups can divide the keys between them, when one server has not enough memory for all or cannot do all
the work. This is a cluster as clients of Redis Cluster know it: each key is in one of 16,384 slots, each
slot belongs to one group, and a server that does not have it answers with `MOVED` and the address of the
one that does.

Start all servers as in [three servers](#three-servers), and with `--cluster-enabled yes`. Then begin
with one group, which may have keys already, take in others that have none, and give them slots:

```bash
redis-cli -h 10.0.0.1 -a secret CLUSTER ADDSLOTSRANGE 0 16383    # all slots are in this group
redis-cli -h 10.0.0.1 -a secret CLUSTER MEET 10.0.1.1 6379       # there is another group
redis-cli -h 10.0.1.1 -a secret CLUSTER MYID                     # what the next line needs
redis-cli -h 10.0.0.1 -a secret CLUSTER MIGRATESLOTS SLOTSRANGE 8192 16383 NODE <that>
redis-cli -h 10.0.0.1 -a secret CLUSTER GETSLOTMIGRATIONS        # how far that is
```

Say each of these to the server that leads its group. The last three are the way to move slots at any
time, also back or to a third group. `CLUSTER CANCELSLOTMIGRATIONS` ends a move.

- **A group leaves** when it has given all its slots away: `CLUSTER RESET`, said to its leader. If all
  servers of a group without slots are gone for good, `CLUSTER FORGET` with the ID of one of them tells
  the others.
- **While slots move** clients read and write their keys as before. For a moment in the end their commands
  wait, and then the other group has them. Two groups on one machine moved 500,000 small keys in 13 seconds,
  while eight clients wrote. None of these waited longer than 0.2 seconds.
- **When a server goes** in the middle of a move, no reply that a client got is lost. If it led the group
  that gives the slots, the move ends and has to be asked for again: `CLUSTER SLOTS` says who has them.
- **Several keys in one command**, a transaction or a script have to be in one slot, or it is refused
  with `CROSSSLOT`. Keys are if they have the same word in braces: `{user:7}:name` and `{user:7}:mail`.
- **Only database 0** is there, and `databases` has to be at least 2.
- **Messages** of `PUBLISH` get to whoever listens on any server of the cluster, and can be sent to any.
  Those of `SPUBLISH` have a slot as keys do, and stay on the server that has it. As in Redis, a client
  whose connection is gone for a moment misses what is sent meanwhile.
- **Functions** that `FUNCTION LOAD` makes are in one group. Load them in each.
- **The network:** groups talk to each other on the port for clients, with `masteruser` and `masterauth`.
  Set these if there is a password, the same on all servers.
- **If all servers of a group are gone for good**, so are its keys, and commands for them fail. The others
  go on.

### Users

`ACL SETUSER` makes users and says what they may do, with the rules of Redis 7.0. They stay after a
restart only in a file: start the server with `--aclfile PATH`, where the file exists already (it may
be empty), and use `ACL SAVE` after a change. `requirepass` in the [settings](#settings) is the password of
the user `default`, unless there is a file with users, which counts more.

### Settings

A setting can be in the command line or in a file, which comes first there. The command line counts more:

```bash
zoltraak zoltraak.toml --port 6380
```

The file is [TOML](https://toml.io), one line for each setting. This is one:

```toml
bind = "0.0.0.0"
requirepass = "a long password"
dir = "/var/lib/zoltraak"
maxmemory = "1gb"
maxmemory-policy = "allkeys-lru"
lazyfree-lazy-user-del = true
```

The server does not start if a setting is unknown or wrong, and says in which line it is. `CONFIG REWRITE`
writes the present values into the file, and leaves its comments and the lines that are still right.

A line of `redis.conf` such as `maxmemory 1gb` becomes `maxmemory = "1gb"`: an `=` in the middle, and quotes
around whatever is no number, `true` or `false`. Leave out the settings that the server refuses. The users
of `user` lines go into a file of their own, see [Users](#users), and there is no `include`,
`loadmodule` or `rename-command`.

Clients on the same machine can come through a file, `unixsocket = "/run/zoltraak.sock"`, and need not use the
network: `zoltraak-cli -s /run/zoltraak.sock`. The permissions of the file, such as `unixsocketperm = "770"`,
say who can come in. With `port = 0` it is the only way.

The server is started with these, and they stay as they are: `port`, `bind`, `unixsocket`, `unixsocketperm`,
`dir`, `aclfile`, `replicaof`, `tcp-backlog`, and for [three servers](#three-servers) `raft-nodes`,
`raft-id`, `raft-timeout`, `raft-log-size`, `raft-name`, which has to differ between groups that can reach
each other, and `cluster-enabled`. So does `enable-debug-command`: `DEBUG` runs only with `yes`, or with `local` for
clients of the same machine. `CONFIG SET` changes these as well:

- memory: `maxmemory`, `maxmemory-policy`, `maxmemory-samples`, `maxmemory-eviction-tenacity`,
  `lfu-log-factor`, `lfu-decay-time`, `replica-ignore-maxmemory`, `proto-max-bulk-len`,
  `lazyfree-lazy-eviction`, `lazyfree-lazy-expire`, `lazyfree-lazy-server-del`,
  `lazyfree-lazy-user-del`, `lazyfree-lazy-user-flush`
- clients: `maxclients`, `timeout`, `tcp-keepalive`, `client-output-buffer-limit`, `requirepass`,
  `protected-mode`, `acl-pubsub-default`, `acllog-max-len`, `tracking-table-max-keys`,
  `notify-keyspace-events`
- data on disk: `appendfsync`, `auto-aof-rewrite-percentage`, `auto-aof-rewrite-min-size`
- replicas: `min-replicas-to-write`, `min-replicas-max-lag`, `masterauth`, `masteruser`,
  `repl-timeout`, `repl-ping-replica-period`
- scripts: `busy-reply-threshold`, which is `lua-time-limit` too
- what took long: `slowlog-log-slower-than`, `slowlog-max-len`, `latency-monitor-threshold`
- what `OBJECT ENCODING` says: `set-max-intset-entries`, `list-max-listpack-size`, and the
  `-max-listpack-entries` and `-max-listpack-value` of `hash`, `set` and `zset`

`CONFIG GET` shows the others of Redis 7.0 with what this server does, such as `appendonly yes` and
`hz 10`. They can be set to that value, and to no other.

## Commands

Their arguments are those of [Redis](https://redis.io/docs/latest/commands/). A test checks that this
list is the one of the server.

- **Strings**: `APPEND` `DECR` `DECRBY` `GET` `GETDEL` `GETEX` `GETRANGE` `GETSET` `INCR` `INCRBY`
  `INCRBYFLOAT` `LCS` `MGET` `MSET` `MSETNX` `PSETEX` `SET` `SETEX` `SETNX` `SETRANGE` `STRLEN` `SUBSTR`
- **Bits**: `BITCOUNT` `BITFIELD` `BITFIELD_RO` `BITOP` `BITPOS` `GETBIT` `SETBIT`
- **Lists**: `BLMOVE` `BLMPOP` `BLPOP` `BRPOP` `BRPOPLPUSH` `LINDEX` `LINSERT` `LLEN` `LMOVE` `LMPOP` `LPOP`
  `LPOS` `LPUSH` `LPUSHX` `LRANGE` `LREM` `LSET` `LTRIM` `RPOP` `RPOPLPUSH` `RPUSH` `RPUSHX`
- **Hashes**: `HDEL` `HEXISTS` `HGET` `HGETALL` `HINCRBY` `HINCRBYFLOAT` `HKEYS` `HLEN` `HMGET` `HMSET`
  `HRANDFIELD` `HSCAN` `HSET` `HSETNX` `HSTRLEN` `HVALS`
- **Sets**: `SADD` `SCARD` `SDIFF` `SDIFFSTORE` `SINTER` `SINTERCARD` `SINTERSTORE` `SISMEMBER` `SMEMBERS`
  `SMISMEMBER` `SMOVE` `SPOP` `SRANDMEMBER` `SREM` `SSCAN` `SUNION` `SUNIONSTORE`
- **Sorted sets**: `BZMPOP` `BZPOPMAX` `BZPOPMIN` `ZADD` `ZCARD` `ZCOUNT` `ZDIFF` `ZDIFFSTORE` `ZINCRBY`
  `ZINTER` `ZINTERCARD` `ZINTERSTORE` `ZLEXCOUNT` `ZMPOP` `ZMSCORE` `ZPOPMAX` `ZPOPMIN` `ZRANDMEMBER`
  `ZRANGE` `ZRANGEBYLEX` `ZRANGEBYSCORE` `ZRANGESTORE` `ZRANK` `ZREM` `ZREMRANGEBYLEX` `ZREMRANGEBYRANK`
  `ZREMRANGEBYSCORE` `ZREVRANGE` `ZREVRANGEBYLEX` `ZREVRANGEBYSCORE` `ZREVRANK` `ZSCAN` `ZSCORE` `ZUNION`
  `ZUNIONSTORE`
- **Streams**: `XACK` `XADD` `XAUTOCLAIM` `XCLAIM` `XDEL` `XGROUP` `XINFO` `XLEN` `XPENDING` `XRANGE` `XREAD`
  `XREADGROUP` `XREVRANGE` `XSETID` `XTRIM`
- **Places**: `GEOADD` `GEODIST` `GEOHASH` `GEOPOS` `GEORADIUS` `GEORADIUS_RO` `GEORADIUSBYMEMBER`
  `GEORADIUSBYMEMBER_RO` `GEOSEARCH` `GEOSEARCHSTORE`
- **HyperLogLogs**: `PFADD` `PFCOUNT` `PFMERGE`
- **Keys**: `COPY` `DEL` `DUMP` `EXISTS` `EXPIRE` `EXPIREAT` `EXPIRETIME` `KEYS` `MIGRATE` `MOVE` `OBJECT`
  `PERSIST` `PEXPIRE` `PEXPIREAT` `PEXPIRETIME` `PTTL` `RANDOMKEY` `RENAME` `RENAMENX` `RESTORE` `SCAN` `SORT`
  `SORT_RO` `TOUCH` `TTL` `TYPE` `UNLINK` `WAIT`
- **Transactions**: `DISCARD` `EXEC` `MULTI` `UNWATCH` `WATCH`
- **Messages**: `PSUBSCRIBE` `PUBLISH` `PUBSUB` `PUNSUBSCRIBE` `SPUBLISH` `SSUBSCRIBE` `SUBSCRIBE`
  `SUNSUBSCRIBE` `UNSUBSCRIBE`
- **Scripts in Lua**: `EVAL` `EVAL_RO` `EVALSHA` `EVALSHA_RO` `FCALL` `FCALL_RO` `FUNCTION` `SCRIPT`
- **Connection**: `AUTH` `CLIENT` `ECHO` `HELLO` `PING` `QUIT` `RESET` `SELECT`
- **Server**: `ACL` `BGREWRITEAOF` `BGSAVE` `COMMAND` `CONFIG` `DBSIZE` `DEBUG` `FAILOVER` `FLUSHALL`
  `FLUSHDB` `INFO` `LASTSAVE` `LATENCY` `LOLWUT` `MEMORY` `MODULE` `MONITOR` `PSYNC` `REPLCONF` `REPLICAOF`
  `ROLE` `SAVE` `SHUTDOWN` `SLAVEOF` `SLOWLOG` `SWAPDB` `TIME`
- **For clients of a [cluster](#more-than-one-group) or of Sentinels**: `ASKING` `CLUSTER` `READONLY`
  `READWRITE` `SENTINEL`

Only here, for [three servers](#three-servers): `RAFT`.

From newer versions of Redis:

- **Fields that expire**: `HEXPIRE` `HEXPIREAT` `HEXPIRETIME` `HGETDEL` `HGETEX` `HPERSIST` `HPEXPIRE`
  `HPEXPIREAT` `HPEXPIRETIME` `HPTTL` `HSETEX` `HTTL`
- **Others**: `DELEX` `DIGEST` `MSETEX` `WAITAOF` `XACKDEL` `XCFGSET` `XDELEX`

From RedisJSON, a module of Redis. They pass the tests that the client redis-py has for it. Filters in
their paths have regular expressions, whose classes and whose search without regard to case know only the
letters of ASCII, but not the functions and the arithmetic of Redis 8.10:

- **JSON**: `JSON.ARRAPPEND` `JSON.ARRINDEX` `JSON.ARRINSERT` `JSON.ARRLEN` `JSON.ARRPOP` `JSON.ARRTRIM`
  `JSON.CLEAR` `JSON.DEBUG` `JSON.DEL` `JSON.FORGET` `JSON.GET` `JSON.MERGE` `JSON.MGET` `JSON.MSET`
  `JSON.NUMINCRBY` `JSON.NUMMULTBY` `JSON.OBJKEYS` `JSON.OBJLEN` `JSON.RESP` `JSON.SET` `JSON.STRAPPEND`
  `JSON.STRLEN` `JSON.TOGGLE` `JSON.TYPE`

## Tests

| Command | What it does |
|---|---|
| `zig build test` | All tests that need nothing but Zig and LuaJIT |
| `zig build compare` | Sends random commands to the `redis-server` of this machine and to Zoltraak, and compares every reply. With `-- --servers 3` to a group, where the others must have the same data as the one that leads. With `-- --follow` only to Redis, which Zoltraak follows. With `-- --sentinels` it stops a primary, and three Sentinels of Redis have to put a replica in its place |
| `npm ci --ignore-scripts`, then `npm run features` and `npm run killed`, in `tests/queue` | Runs BullMQ on `zig-out/bin/zoltraak`, and on the `redis-server` of this machine to compare |
| `zig build test-group` | Kills, freezes and cuts off the server that leads a group, 100 times each, while clients work, and 20 times in a slow network. Cuts the power 100 times, of all three at once every other time, on a model of a disk that loses what no sync has covered. Then does the same, but not in a slow network, with two groups between which slots move all the time. `-Dgroups=2` and `-Dfailure=cut` take a part of it, `-Dturns=10` does less of each |

The [changelog](CHANGELOG.md) says what has changed, and [`docs/design.md`](docs/design.md) how the server is
built.

## License

MIT, see [LICENSE](LICENSE).
