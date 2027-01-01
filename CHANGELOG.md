# Changelog

All notable changes to this project are documented in this file. Format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versioning follows
`citadel/protocol/VERSIONING.md`.

Releases before this file existed (up to and including `v0.2.14`) are not backfilled here;
see `git tag -l 'v*'` and the corresponding GitHub releases for that history.

## [Unreleased]

### Added

- `zoltraak --check-log` says where `appendonlydir` is damaged, what can be kept and how many commands
  are lost. `zoltraak --repair-log` keeps that, and the damaged files under another name. Until now one
  had to cut the files by hand. See [Data on disk](README.md#data-on-disk).
- A server that has data already can be the first one of a [group](README.md#three-servers), and the
  others get its data. Until now each server of a group had to start with nothing.
- A server can begin with the `dump.rdb` of a Redis or a Valkey, and a Redis with the one that `SAVE`
  writes here. See [From Redis and back](README.md#from-redis-and-back). Files of older versions are read
  as before, but these cannot read the new ones.
- Zoltraak can be a replica of a Redis or a Valkey, and so take its place while clients go on:
  `REPLICAOF host port`, and `FAILOVER` of the Redis once it has everything. `INFO stats` counts the
  commands that were not possible here. See [From Redis and back](README.md#from-redis-and-back).
- The way back is the same: a Redis or a Valkey from 7.0 on can be a replica of Zoltraak, and `FAILOVER` lets
  it lead. The two can change places as often as you like while clients write, and no write is lost.
- Clients on the same machine can come through a file in place of the network, with `unixsocket` and
  `unixsocketperm` as in Redis, and `zoltraak-cli -s` goes there. With `port = 0` the file is the only way in.
  Both settings were refused.
- `DUMP`, `RESTORE` and `MIGRATE` have the format of Redis, so values can go from a Redis or a Valkey to
  Zoltraak and back. It takes what any version from 2.6 on makes, and makes what 7.0 takes, or 7.4 for a
  hash with fields that expire. Dumps of Zoltraak 0.3.0 still work.

- `JSON.SET`, `JSON.DEL`, `JSON.MERGE` and `JSON.MSET` change a part of a document: `JSON.SET k $.a.b 5`.
  Paths have filters, ranges, lists of names or places and names in quotes: `$.books[?(@.price < 10)].title`.
  A filter can look in a text with a regular expression, `$.books[?(@.title =~ '(?i)^the')]`, whose time grows
  only with the text and never explodes.
  `JSON.GET` takes several paths, and `INDENT`, `NEWLINE` and `SPACE`.

- `WAITAOF 1 1 100` waits until replicas have it on their disk too. It was an error to ask for that.
  Replicas bring it there at once when somebody waits for it, whatever their `appendfsync` says.

- [Several groups](README.md#more-than-one-group) of three servers can divide the keys between them, for
  clients of Redis Cluster. Start the servers with `--cluster-enabled yes`. `CLUSTER MIGRATESLOTS` of
  Valkey 9 moves slots from one group to another while clients read and write them. None of the commands
  that got a reply is lost, whichever server is stopped meanwhile. What a client sends with `PUBLISH`
  gets to clients of all servers. A group that has no slots any more leaves with `CLUSTER RESET`, and one
  whose servers are gone for good can be taken out with `CLUSTER FORGET`.

- `zoltraak-cli` has a history, in `~/.zoltraak_history` without the lines that have a password, the usual
  keys to edit a line, and Tab for the names of commands.

- `FAILOVER` lets a primary and its replica change places, and loses no write: those that come meanwhile
  wait. It said `OK`, and nothing ever came of it. A replica that is told to follow the new primary with
  `REPLICAOF` need not get all data again. See [Replicas](README.md#replicas).

- Redis Sentinel can look after a primary and its replicas, and let one of them lead when the primary is
  gone. `INFO` had not all that it needs to know. See [Replicas](README.md#replicas).

- `INFO stats` says how many commands a second there are now, how many bytes come and go, with clients and
  between a primary and its replicas, and how many clients were refused. All of these were 0.

- A replica in a container can say where others reach it, with `replica-announce-ip` and
  `replica-announce-port`. `replica-priority` and `replica-announced`, which Sentinel goes by, can be
  chosen too. See [Replicas](README.md#replicas).

### Changed

- Commands for JSON answer as RedisJSON does. A path that starts with `$` finds any number of places, so
  the answer is always an array: `JSON.GET k $.a` is `[1]` and was `1`. A path like `.a` or `a` still
  gives one value, and is an error if there is nothing.
- `JSON.DEL k $.a` in the log of version 0.3.0 did nothing and said so. When this version starts with that
  log, it deletes what the path finds.
- A replica whose link was cut for a moment goes on where it was, and gets only what it has missed. It got
  all data anew each time. The primary keeps the last `repl-backlog-size` bytes (1 MB) for that, for
  `repl-backlog-ttl` seconds after the last replica has gone.
- `PFCOUNT` says exactly what Redis says. HyperLogLogs of older versions go on as they were. If one of
  them is merged with a new one, elements that are in both count twice.
- Nobody waits any more while the table of the keys grows. With 840,000 keys that took 90 ms, and with
  3.4 million 430 ms. Now some 1,600 keys move at once, which takes less than a millisecond.
- Nor does anybody wait while a large hash, set or sorted set grows. With a million elements a hash took
  10 ms and a sorted set 70 ms, and more the longer it was.
- `DEBUG` is an error, as in Redis 7.0, unless the server is started with `--enable-debug-command yes`.
  With `local`, only clients of the same machine may use it.
- `CLUSTER MEET`, `CLUSTER ADDSLOTS` and others that would change a cluster are errors on a server
  without `cluster-enabled`. They said `OK` and did nothing.
- `proto-max-bulk-len` can be 512 MB at most. A larger one was taken, but longer values were not. And a
  value that is longer than a smaller limit ends the connection before it arrives, as in Redis.
- Other clients go on during `SAVE`, `BGSAVE` and while a new replica gets its data. With a million keys
  they waited 0.7 s for each, and now some 10 ms. `BGSAVE` replies at once, and `INFO` says how far it is.
- Clients that write at the same time get about a fifth more done: 50 of them that send one `SET` each
  get 109,000 per second instead of 93,000. The next command runs while the one before it is written to
  the log, and one write takes what several clients have changed. Still nobody gets a reply before
  everything that it can tell of is in the log, also who only reads.
- A key with a short value takes less than a third of the memory: 500,000 of them with values of 20 bytes
  take 49 MB instead of 168 MB, about as much as in Redis. To set and get such keys is faster too.
- Small hashes, sets and sorted sets take a third or a fourth of the memory. A hash with ten fields takes
  380 bytes instead of 1,640, a set of ten texts 310 instead of 1,110, and a sorted set of ten 380 instead
  of 1,370. A list of any length takes about half: a million short elements 25 MB instead of 48. A hash
  with many short fields takes 78 bytes for each instead of 134, a sorted set with many members 91 instead
  of 125, and a stream 20 for an entry with a short value instead of 89. That is less than in Redis.
- A group of [three servers](README.md#three-servers) gets much more done. On one machine 50 clients that send
  one `SET` each get 29,000 per second instead of 11,000, and with 16 at a time 140,000 instead of 38,000. All
  that has come to a server goes to its disk at once, the leader sends while its own disk is busy, and
  commands that come together run together.

- `zoltraak-cli` writes to a pipe or a file only what the server says, as `redis-cli` does, and what it is
  as well with `--no-raw`. `--raw` was the text of the protocol, and is this form now. `--json` and `--csv`
  write one line for each reply, and none for each element. They have no short forms any more.
- `DEBUG OBJECT` answers with a status in both protocols and without `type:`, `INFO` has no empty line at
  its end, and `COMMAND INFO` has sets in RESP3 where Redis has them.
- `SHUTDOWN` ends the connection without a reply if it works, as in Redis. Clients such as redis-py take
  any reply for a failure, also the `OK` that came until now.
- `DEBUG POPULATE` makes the keys and values that Redis makes, and `DEBUG SET-ACTIVE-EXPIRE` answers `OK`.
- `OBJECT ENCODING`, `HSCAN`, `SSCAN` and `ZSCAN` of a large value no longer look at each of its elements
  first. In a hash of 20,000 fields `HSCAN` is seven times as fast.
- `PFCOUNT` of one key keeps its count until the key changes, as in Redis. To ask again is 25 times as
  fast.
- `BITOP` of long strings is nearly twice as fast, and `BITPOS` ten times.
- A short script with `EVAL` or `EVALSHA` is about 1.6 times as fast.
- `SINTER`, `SINTERCARD`, `SDIFF`, `SUNIONSTORE`, `ZINTER` and the like take less than half of the time
  for large sets. `SINTERCARD` and `ZINTERCARD` with a `LIMIT` stop as soon as they have found so many.
- `DUMP` is twice as fast, and `SAVE` and the start with a `dump.rdb` take about a fifth less time.

### Removed

- `zoltraak-cli --tui --advanced`. Its charts showed made-up numbers. `--tui` still shows the keys, and is new,
  see below.
- `SENTINEL` on a server that is not one of a [group](README.md#three-servers). It kept a list of masters
  and never looked after one. Such a server does not know the command now, as a Redis that is no Sentinel.
- Modules. `MODULE LOAD` took files of a form of its own, and none that were made for Redis.
- `HOTKEYS`. It said that it was counting, and never counted a key.
- Search, time series, vector sets, Bloom and cuckoo filters, and sketches: all commands `FT.*`, `TS.*`,
  `BF.*`, `CF.*`, `CMS.*`, `TOPK.*` and `TDIGEST.*`, and those that begin with a `V`. HyperLogLogs stay.
  No other server has checked their answers, and an index for search was gone after each restart. **If you
  have such keys**, this version does not start with that data and changes nothing. Start 0.3.0 with it,
  delete those keys, run `BGREWRITEAOF`, and start this version again.

### Fixed

- **`zoltraak-cli` sends the whole command.** Version 0.3.0 and older ones cut a line after 1,024 bytes,
  stored a value without its end, said `OK`, and ran the rest as the next command. Use `redis-cli` with
  them if values can be that long. It also ended at a reply of more than 4,096 bytes.
- On macOS a client that read its replies slowly held up everybody, because the system there waits
  though it is told not to. All tests run on macOS and on ARM processors now, for each change.
- When a server of a group leads no more, its clients still get the replies about what is done. It cut the
  line before, also to whoever had just sent `RAFT REMOVE` and could not know whether it had worked.
- `zoltraak-cli --tui` takes keys without Enter behind each, and works in a terminal of any size. It ended at
  once in one of 80 columns. It shows what a key has, whatever its name, type and length, looks for keys with
  `/`, and reads the first 10,000 keys in parts, while other clients go on. It asked for all of them at once.
- `zoltraak-cli` takes a command as its arguments, and it ends with 1 if that is an error. It ignored them.
  Quotes, names of servers and not only addresses, RESP3, passwords (`--user`, `-a`, `REDISCLI_AUTH`) and
  `-n` for the database work too. It connects again when the server was away.
- On macOS, a dump, the settings and the ACL file survive a power failure right after they are written. A
  plain sync leaves them in the memory of the disk there. The log had this already.
- `INFO` has every line of Redis 7.0. Those of a replica were missing that say how far it is, which a Redis
  Sentinel and monitoring need. It said that the port is 6379 whatever it was. `CONFIG RESETSTAT` begins
  anew with all counters.
- A HyperLogLog is a string for all commands that take one, as in Redis: `GET` and `SET` copy it.
  `GET` was an error, and `MGET` said that there was nothing. One that a version up to 0.3.0 made stays as
  it was, because its elements would not be known again in Redis.
- `EXEC` runs nothing if `WATCH`, `MULTI`, `DISCARD` or `RESET` was refused in the transaction, for example
  because of a wrong number of arguments. An `EXEC` that is refused itself ends the transaction.
- `BLMOVE` and `BRPOPLPUSH` answer `*-1` in RESP2 when their time is over, as Redis does, and not `$-1`.
- `WATCH` and `CLIENT TRACKING` take a key for another one only if it is, as Redis does. `DEL a b` counted
  for `b` too if only `a` was there, `XACK` for its stream, and `SWAPDB 1 2` for all databases, so `EXEC`
  did nothing without need.
- `INFO server clients` gives both parts, as in Redis 7.0. It gave only the first one. And without a name
  `INFO` has the numbers of errors too.
- `MIGRATE` takes the name of a host too, and not only its address. It gives up after its timeout if nobody
  is there, which could take minutes. And a key that the other server has taken is removed here, also if
  the connection ends before the next one has arrived.
- On a server that is no part of a cluster, `CLUSTER SLOTS`, `NODES` and `SHARDS` give the address where
  the client has found it. They gave the one it was started with, which can be `0.0.0.0`.
- A script with the flag `no-cluster` is refused in a cluster.
- **Numbers in JSON stay what they are.** Integers above 2^53 were rounded without a word: version 0.3.0
  makes `1234567890123456800` of `1234567890123456789`. What a snapshot of it has stays that way, and what
  only its log has comes back as it was sent. `1.0` stays a float too, and an object keeps the order of its
  names.
- Documents of JSON take about a third of the memory. With some 65,000 larger ones the server had no more
  pieces of memory to ask for, and ended every connection that wanted one.
- A server whose `appendonlydir` had a snapshot but no `wal` file any more began with nothing, or with an
  old `dump.rdb`, and deleted the snapshot. Now it does not start, and `--repair-log` keeps the snapshot.
- A large sorted set is as quick as in Redis. To add, change or remove a member moved all that come after
  it: `ZPOPMIN` from 200,000 members ran 5,000 times per second, and now 416,000 times. And if members
  came and went all the time in a set of the same size, each took longer and longer to find.
- `CLIENT LIST` and `CLIENT KILL` with `TYPE replica` find the links of replicas, and `connected_clients` in
  `INFO` leaves them out.
- `INFO latencystats` says how long the commands took, and was empty.
- `LASTSAVE` and `rdb_last_save_time` begin with the time when the server was started, and were 0. `TIME`
  has microseconds, and had only milliseconds.
- `COMMAND INFO` lists the subcommands of `config` and the like, and all commands if none is named.
  `COMMAND DOCS` says of old commands since when they are old, and what takes their place.
- `COMMAND LIST` has subcommands such as `config|get`, takes any pattern, and says when a filter is wrong.
- `XREADGROUP` with `BLOCK` ends with an error when the stream expires, and not only when it is deleted.
- `RAFT NODES` says `voter` for a new server only when the group can go on with it in the place of an
  old one. It said so a moment too early: whoever stopped one of two old servers then had two servers
  that could not elect a leader until the other one came back.
- `CONFIG SET tcp-keepalive` with more than 32767 seconds ended the server when the next client came. Now
  it counts as 32767, which is the most that Linux takes. On macOS a client could end the server too, if
  it closed its connection right after it had made it.

## [0.3.0] - 2026-12-27

**This version is experimental.** Do not keep data in it that you have nowhere else, and expect its files
to change again. The [README](README.md) says how it differs from Redis 7.0.

**Version 0.2.14 and older ones lose data**: after a restart, everything was gone that `INCR`, `MSET`,
`EXPIRE`, `XADD` and many other commands had written. Before you start this version on data of theirs:

1. Keep a copy of `appendonly.aof` and `dump.rdb`. The first start converts them and keeps the old files as
   `*.v1`, but an older version cannot read the new ones.
2. Keys that were not in database 0 come into database 0, unless they are in `dump.rdb`: the old log did
   not say to which database a command belonged.
3. The server does not start if a file is damaged, and says where. It started without the data before.
4. **Add places again with `GEOADD`.** The numbers of those that are there already mean other places now:
   Seoul would be found some 230 km too far south. The server cannot tell places from other scores.
5. If other machines connect and there is no password, set one with `requirepass`. They are refused
   otherwise, unless `protected-mode` is `no`.
6. A script that sets settings with `CONFIG SET` can get errors now, for those that have no effect here.

What is new, in short:

- Data survives a restart and a killed server, whatever command has written it. The log is that of
  [strata](https://github.com/yusa-imit/strata).
- Many clients at once. Before, the second one waited until the first one was gone.
- [Three servers](README.md#three-servers) can hold the same data, and go on when one is gone without
  losing a write that a client got a reply for.
- Commands answer as those of Redis 7.0 do. CI compares the two with 40,000 random commands.
- A file with settings, and settings that do what they say.

### Added

- Three servers that go on when one of them is gone, and lose nothing that a client got a reply for:
  `raft-nodes` and `raft-id`. See the README. The servers agree through
  [synod](https://github.com/yusa-imit/synod). `zig build test-group` kills, freezes and cuts off the
  one that leads, 100 times each, and 20 times in a slow network. It also cuts the power 100 times,
  every other time of all three at once.
- `RAFT ADD` takes a server into such a group while it works, and `RAFT REMOVE` takes one out.
  `RAFT NODES` and `INFO replication` show them all.
- Clients that use Sentinel find the server that leads such a group: every server of it answers what
  they ask, and tells them when another one leads.
- A file with settings, in TOML: `zoltraak zoltraak.toml`. The server does not start if a line is wrong
  or unknown, and says which. `CONFIG REWRITE` brings the file up to date, and leaves its comments.
  It is read with [sigil](https://github.com/yusa-imit/sigil).
- `zoltraak --version` and `zoltraak-cli --version`.
- Every setting is an option of the command line too, such as `--requirepass`, `--maxmemory` and `--dir`.
- The log on disk starts again with a new snapshot when it has grown long, as
  `auto-aof-rewrite-percentage` and `auto-aof-rewrite-min-size` say. It grew until someone sent
  `BGREWRITEAOF`. That one lets the other clients go on now while it writes, and `INFO persistence`
  tells how far it is.
- `zig build compare` sends the same random commands to redis-server and to zoltraak, and tells where
  a reply or what is stored differs. CI does so with 40,000 commands.

### Changed

- **Places have the numbers that Redis gives them**, in `ZSCORE`, `WITHHASH` and `GEOSEARCHSTORE`, and
  distances have all their digits. Places in the files of version 0.2.14 and before are too near to the
  equator now, by up to 5.5 %: some 230 km for Seoul. No score tells whether it stands for a place, so add
  them again with `GEOADD`.
- **Protected mode, as in Redis**: a server that listens for other machines and has no password only
  takes clients of its own machine, and tells the others why. Set `requirepass`, or `protected-mode` to
  `no`. Before, it let everybody in.
- An argument that is no option keeps the server from starting. It was ignored, so that
  `zoltraak redis.conf` started a server without the password in that file.
- `CONFIG SET` refuses a change that would do nothing. About 120 settings were kept and shown without
  any effect: `appendonly no` went on writing the file, and `maxmemory-clients 1gb` limited nothing.
  They show what the server does, and only that value is taken. A script that sets one of them to
  something else gets an error now.
- `CONFIG GET` shows the settings of Redis 7.0 and no others. Names that Redis does not have, such as
  `activedefrag-cycle-min`, are gone, and those that were missing are there.
  The defaults are those of Redis as well: `hash-max-listpack-entries` is 512 and not 128, so
  `OBJECT ENCODING` says `listpack` of larger hashes.
- `CONFIG SET` gives the errors of Redis, takes a wrong letter in `notify-keyspace-events` as one,
  and shows a setting once however many patterns fit it. `CONFIG REWRITE` no longer writes
  `zoltraak.conf`, which nothing read.
- Commands that a client sends at once run together, and go into the log on disk with one write. With
  50 clients that send 16 at a time, `SET` is about three times as fast as before, and `GET` twice.
- A child process writes the snapshots of the log on disk and those of a group, as in Redis. The other
  clients wait some 10 ms for each GB of data. It was a third of a second for a million keys.
  `INFO stats` tells `latest_fork_usec`.
- `HELLO` and the new line `zoltraak_version` of `INFO` say the version of this program. The first said
  0.1.0. `redis_version` stays 7.2.0, and scripts get the same in `redis.REDIS_VERSION`: it was 7.0.15.
- Many clients that send one command at a time wait less for each other. With 50 clients `SET` is
  about 1.5 times as fast, and 99 of 100 `GET` take less than 0.6 ms instead of 2.3 ms.
- `MIGRATE` enforces its timeout with a deadline on each wait instead of `SO_RCVTIMEO` and
  `SO_SNDTIMEO`, which `std.Io` sockets do not support.
- `CLIENT LIST`/`CLIENT INFO` show the real address of an IPv6 peer (`[::1]:53211`) instead of
  `0.0.0.0`.
- **Zig 0.17.1** is required to build it (was 0.15).

### Fixed

- A restart no longer loses or changes data. The server ran only 15 commands of
  `appendonly.aof` again, so `INCR`, `MSET`, `SETEX`, `EXPIRE`, `XADD` and others were gone. It
  now runs all of them, each in its database and at the time when it first ran.
- 47 more commands that change data survive a restart and reach the replicas, among them
  `ZREMRANGEBYRANK`, `HEXPIRE`, `SORT ... STORE`, `XREADGROUP`, `BRPOPLPUSH`, `SWAPDB`,
  `JSON.SET` and `TS.ADD`. Replicas now refuse them from their own clients. Search indexes
  are still gone after a restart.
- The directory `appendonlydir` takes the place of `appendonly.aof`: a snapshot, and a log that
  [strata](https://github.com/yusa-imit/strata) writes. Each record has a checksum, so a damaged
  one is found and not taken for data. `dump.rdb` is only read while there is no such directory. The
  first start converts the files of older versions and keeps them as `*.v1`. An older version
  cannot read the new files.
- The server does not start if one of its files is damaged or if another server uses the same
  directory. A command that was only half written when the server was killed is removed.
- With `--port 0` the log, `INFO` and `CONFIG GET port` say which port the system has chosen, and a replica
  tells its primary. They said 0.
- Nothing changes any more once `CLIENT PAUSE` has its reply. A few commands that waited for their
  turn at that moment still ran, so a failover that began with a pause could lose them.
- `ACL SAVE` and `SAVE` leave the permissions of a file that is there already. A file with users that
  only its owner could read became one that everybody can.
- `RESTORE` with a value that someone has made up or damaged does no harm for any type. A Bloom or
  cuckoo filter, a count-min sketch, a top-k, a t-digest, a vector set or a time series could end
  the server, at once or with a later command.
- JSON with more than 1,000 levels is an error. 10,000 ended the server, and take 20 KB.
- `BF.RESERVE`, `CF.RESERVE`, `CMS.INITBYDIM` and `TOPK.RESERVE` make nothing larger than 4 GB, and
  a cuckoo filter has at most 33 million buckets. One such command could take all the memory of the
  machine, or end the server. `MEMORY USAGE` of a large top-k did so too.
- `TS.MGET` answers for a series without samples too. The client waited for the rest of the reply.
- `TS.GET` and `TDIGEST.QUANTILE` return numbers with many digits.
- `TOPK.ADD` and `TOPK.INCRBY` keep no copy of an item that leaves the top-k.
- The server reads a request however its bytes arrive. It took each read of up to 4,096 bytes for
  one command, so a pipeline got one reply, and a value of 5 KB or a command that came in two
  pieces was a protocol error. A command may also be a line of plain words, as from telnet. After
  a protocol error or `QUIT` the server closes the connection, as Redis does.
- Clients that speak RESP3 get its null (`_`), not `$-1` or `*-1`, which some wait for forever.
- `LPOP`, `RPOP`, `BLPOP`, `LMPOP`, `GETDEL`, `GETEX`, `EVAL` and others leave no copy of what they
  return in memory. The server grew with each of them.
- `BZPOPMIN` and `BZPOPMAX` return the score. It was a byte of freed memory.
- The server serves many clients at once. A second client waited until the first one had
  disconnected, so nobody could `RPUSH` to a client in `BLPOP` or `PUBLISH` to one in `SUBSCRIBE`.
  Commands still run one at a time, and none can hold up the others by waiting: a client that is
  slow, blocked or does not read its replies only delays itself.
- Blocked clients get data in the order in which they began to wait, as soon as it is there.
  `CLIENT UNBLOCK`, `CLIENT KILL` and a client that goes away end the wait. Commands in a
  transaction or a script never wait.
- `WATCH` notices every change that another client makes to a key, expiry included. It noticed
  only those of some commands.
- `SELECT` in a transaction counts for the commands after it.
- `MONITOR` shows the commands of other clients. `CLIENT TRACKING` tells a client at once that a
  key has changed, not with its next command.
- `XREAD` returns what comes after the ID, without the entry that has it.
- `maxclients` limits the number of connections, `tcp-backlog` how many may connect at the same
  moment, and `client-output-buffer-limit` how many bytes may wait for a client that does not
  read (only the hard limits).
- `SHUTDOWN` that cannot save answers with an error and leaves the server running.
- A replica that does not read delays neither its primary nor the clients. It is cut off when more
  than 256 MB wait for it (the limit for `slave`).
- A replica links to its primary again when it has lost it, and gets all data anew. It kept what it
  had and never got anything more, until someone sent `REPLICAOF`. It gives up a primary that has
  said nothing for `repl-timeout` seconds, and the primary such a replica.
- `REPLICAOF` answers at once and holds up nobody, also if there is no primary at the address or
  it says nothing. `INFO` and `ROLE` tell how far the link is. The primary may be given by name,
  and `masterauth` and the new setting `masteruser` log in to it.
- A server that becomes a replica ends the blocking commands of its clients with an error. They took
  elements that came from the primary later.
- `client-output-buffer-limit` has its soft limits: a client is cut off that has had too much to read
  for some seconds. `CONFIG SET` changes only the classes that it names, and refuses what makes no
  sense.
- `CONFIG SET maxmemory 1g` is 1,000,000,000 bytes, as in Redis, and `1gb` is 1,073,741,824. Both
  were the latter.
- `CONFIG SET` with several settings changes none of them if one is wrong. It changed those before
  it.
- The time that a blocking command waits does not count as time that it runs, as in
  `INFO commandstats`.
- The replies to commands that a client has sent together with a blocking one come before that waits.
  A client that pipelined `LPUSH` and `BLPOP` got the first reply when the second one had ended.
- `min-replicas-to-write` and `min-replicas-max-lag` refuse writes while too few replicas keep up,
  `timeout` ends the connections of clients that do nothing, and `tcp-keepalive` says when the system
  asks whether a client is still there. `CONFIG SET` took all of them, and nothing changed.
- `appendfsync` works. Nothing brought the append-only file to the disk before the server stopped, so
  a power failure could take back minutes of writes. With `everysec`, the default, it is about a
  second. With `always` a reply waits until the change is on the disk, and so does one to a client
  that has read it. If the disk does not take what the server writes, the server makes a new
  snapshot of everything, and until that works no data can be changed.
- `SAVE`, `BGREWRITEAOF` and the like bring the name of the new file to the disk too. After a power
  failure the old file could be back.
- `SLOWLOG` and `LATENCY` show the commands that took long. They were always empty, and replied to
  clients that speak RESP3 with maps that Redis does not have. Passwords are left out.
- `INFO commandstats` counts `config|get` and other subcommands one by one, those that fail or are
  refused, and those in a transaction when they run. `LATENCY HISTOGRAM` shows how long they took.
- `WAITAOF 1 0 <timeout>` waits until the changes are on the disk. It said so without looking. To wait
  for replicas is an error, since they do not say what is on theirs.
- `WAIT` counts the replicas that have the writes of the client. It was always 0. With a timeout of
  0 it waits as long as it takes.
- A replica refuses to be the primary of another one, with an error. It gave it its data, but
  nothing that came later.
- A replica runs each command at the time when its primary ran it, so keys expire at the same
  time and `XADD *` makes the same IDs. `SPOP` removes the same members.
- Data is there once, not twice, when the server starts after `SAVE` or `SHUTDOWN SAVE`.
- Writes after `BGREWRITEAOF` survive a restart, and so do databases other than the selected one.
- A `SET NX` that did nothing no longer overwrites the value at the next start.
- If the log cannot be written, commands that change data fail until it can.
- `SAVE` and `BGSAVE` store every database. They stored only the selected one.
- A snapshot keeps the expiry of hash fields, the consumer groups of streams with their pending
  entries, and the idempotent producers of `XADD`. The format is now version 2. Version 1 is
  still read, but an older version of the server cannot read the new files.
- `DEBUG RELOAD` no longer overwrites `dump.rdb`.
- A server that starts with `--replicaof` has a log on disk too. Without one, everything was
  gone at its next start, also what clients wrote after `REPLICAOF NO ONE`. Like any other server,
  it needs a directory of its own.
- A server that cannot reach the primary of `--replicaof` when it starts serves the data that it had
  before, and refuses writes. It became an empty primary, whose writes were lost once it found the
  other one again. `REPLICAOF` with the address tries again, `REPLICAOF NO ONE` allows writes.
- A key that has expired is not there, for every command. Only some commands looked at the time, so
  `HSET`, `RPUSH`, `SADD`, `ZADD`, `PFADD` and others wrote to the old value, which was gone at the
  next read, and `LRANGE`, `DEL`, `RENAME`, `SUNIONSTORE` and others still found it.
- The same holds for the fields of a hash that have expired. `HSET` of a field that was to expire
  kept the old expiry, so the new value was gone soon after; now the field stays, as in Redis.
  `HKEYS`, `HLEN`, `HEXISTS`, `HSETNX`, `HINCRBY` and `HDEL` took expired fields for present ones.
- `HEXPIRE`, its relatives and `HPERSIST` answer for each field what happened to it. They answered
  with as many ones as there were changes, whichever fields these were. `HTTL` rounds up.
- `SET` with a time that has passed (`EXAT`, `PXAT`) deletes the key. It ended the server.
- `XADD ... NOMKSTREAM` for a key that is missing leaves none behind. It left one without a value,
  and the next command for it could end the server.
- A client that reads an expired key on a replica does not delete it there. The primary may have
  changed it in time, and that change was made to an empty key instead.
- No input of a client ends the server. An empty key, a time or a count near the largest number, a
  damaged `BF.LOADCHUNK` and others did.
- Scores and other numbers with a fraction are written as Redis writes them. `ZSCORE` and
  `ZRANGE ... WITHSCORES` showed 0 or an error for a score like 1.5e300, and `+inf` for `inf`.
- `INCRBYFLOAT` and `HINCRBYFLOAT` calculate with more digits, as Redis does: 0.1 and 0.2 make 0.3.
  In RESP3 they answer with a string too. They give all 17 digits after the point, as Redis does.
- `SADD s 01` stores `01`. It stored `1`, because it took every text that looks like a number for
  one. Numbers like `+1`, `01` or `1_000` are errors where a command wants a number.
- `LTRIM l 0 -100` empties a list with fewer elements, `ZREMRANGEBYRANK` beyond the end removes
  nothing, and `BITCOUNT` and `BITPOS` beyond the end find nothing. Each took the first or the last
  element.
- `EXPIRE` with a time that has passed looks at `NX`, `XX`, `GT` and `LT` before it deletes the key.
- `TS.CREATE` with a key of another type is an error. It replaced the value. `JSON.ARRTRIM` no
  longer frees elements that stay.
- `XSETID` with a missing key is an error. It made an empty stream.
- All databases have the same settings, users and functions. Each of the 16 had its own, so
  `CONFIG SET`, `ACL SETUSER` and `FUNCTION LOAD` counted only for the database that was selected,
  and after `SWAPDB 0 1` the server had no password any more.
- Keyspace events name the database of a key that has expired. It was always 0.
- `CONFIG GET` and keyspace events no longer leak memory.
- `PING` needs `AUTH` like any other command, if there is a password.
- `ACL GETUSER` gave a wrong length, after which a client could not read any reply.
- `LMOVE`, `RPOPLPUSH`, `BLMOVE` and `BRPOPLPUSH` leave the element where it is if the destination
  has another type. It was gone.
- `SINTERSTORE`, `SUNIONSTORE` and `SDIFFSTORE` with an empty result delete the destination. They
  left what was there, or an empty key.
- `ZRANGE ... REV` counts from the other end, and `ZRANGESTORE` minds `REV`, `BYSCORE`, `BYLEX` and
  `LIMIT`. They returned and stored other members than they were asked for.
- `ZUNION`, `ZINTER`, `ZDIFF`, their `STORE` forms and `ZINTERCARD` take sets too. `ZUNIONSTORE` and
  the like with an empty result delete the destination.
- `ZREVRANGEBYSCORE` minds `(` on each side for itself.
- `GEOADD` stores none of the places if one is not on the map. `GEOSEARCH` and the like find what is
  in the box and not only in one of the same size in degrees, also across the edge of the map, and
  look only at places near it. Their errors, events and options are those of Redis.
- All commands of sorted sets but `ZSCAN` answer what Redis does, errors and keyspace events
  included. In RESP3 a member and its score are an array of two, and not an entry of a map.
- The fields of a hash are in the order in which they came. `HGET` and the others with a key of
  another type are errors, not nil. `HRANDFIELD` picks by chance and not neighbors, and
  `HGETDEL`, `HGETEX`, `HSETEX` and `HEXPIRE` tell why they refuse something in the words of Redis.
- `BITFIELD` with `u63` or `i64` no longer ends the server. On a key of another type it put a string
  in its place, and it took the expiry away. `#` before an offset counts fields, as in Redis.
- `BITOP` removes the destination if there is nothing to store. It left an empty string.
- `LCS ... IDX` said that two values follow and sent four, so the client took the rest for the
  replies to its next commands.
- `GET` and `LCS` with a key of another type are errors. `SUBSTR`, `BITPOS` and the others for
  strings answer what Redis does too.
- `MSET`, `MSETNX`, `INCRBYFLOAT` and `SETBIT` lead to keyspace events, and the events of `GETEX`,
  `INCR`, `SETEX` and `SET` with an expiry have the names of Redis. `A` in `notify-keyspace-events`
  leaves out `new`, as in Redis, and with `n` every command that makes a key leads to it.
- A command that finds nothing to change leaves transactions alone that watch the key, such as
  `GETEX` without options, and does not go to the append-only file.
- `keyspace_hits` and `keyspace_misses` of `INFO` count the keys that commands read.
- `PING` from a client that has subscribed gets an array of two, as it says. It said three, and the
  client waited for the third.
- All commands of lists and sets but `SSCAN` answer what Redis does, errors and keyspace events
  included: `LMPOP` with `COUNT` twice, `LPOS` with `MAXLEN`, `SMOVE` inside one key and many more.
- A small key takes some hundred bytes of memory. It took 22 KB, because every value had room for the
  registers of a HyperLogLog in it.
- `PFCOUNT` is right for more than 20,000 elements. It said 250,000 for 50,000 of them, and 0 for
  200,000. A HyperLogLog from an older file counts right again too, if it has no more than about
  100,000 elements. Older versions cannot read the snapshots of this one.
- `PFMERGE` keeps what its destination has counted before, and its expiry. It dropped both.
- `SCAN`, `HSCAN`, `SSCAN` and `ZSCAN` find everything that stays from the first step to the last.
  They counted places in a hash map, so to delete some keys during a scan hid others from it.
- `COPY` keeps the consumer groups of a stream, and `DUMP`, `RESTORE` and `MIGRATE` keep them and the
  expiry of each field of a hash. `RESTORE` checks a value of a type that Redis has before it takes
  it, and one with a time in the past removes the key.
- `MOVE` moves values of every type. It said 0 for all but strings.
- `FLUSHALL` empties all databases. It emptied the one of the client.
- Count-min sketches, t-digests and vector sets can expire. `EXPIRE` said so and did nothing.
- `SORT` is an error if an element is no number, and does not take it for 0. It follows `DESC` with
  `BY nosort` too, and `GET` finds nil and not an empty text where there is nothing.
- `TTL`, `EXPIRE`, `RENAME`, `KEYS`, `OBJECT` and all others for keys of any type answer what Redis
  does, errors and keyspace events included. `KEYS` and the scans reply with arrays in RESP3 too.
- The server forgets what it knew about a key that is deleted. It kept its name for `OBJECT VERSION`,
  so names that came and went took more and more memory.
- `XAUTOCLAIM` goes on with the entry that its last answer named. It left that one out, so a job
  whose worker had died could stay with it for good.
- `XREADGROUP` over several streams hands out nothing if one of them has no such group. It gave
  the consumer entries of the others, which the error did not show.
- `XDELEX` and `XACKDEL` with `ACKED` keep what a group has yet to read. They deleted it.
- `XADD` with `IDMPAUTO` takes `a bc` and `ab c` for two messages. It dropped the second one.
- `XSETID` refuses an ID below that of the last entry. New entries came before older ones after it.
- `XACK` used the name of a consumer after it was freed. That could end the server, and the consumer
  went on having what it had acknowledged.
- `XCLAIM` forgets an entry that is deleted, and `XREADGROUP` shows the ID of one that its consumer
  still has. Such an entry stayed pending, and no client could see why.
- `XINFO GROUPS` leaves deleted entries out of the lag.
- All commands for streams answer what Redis does, errors, events and RESP3 included. `XACK`,
  `XDEL` and `XCLAIM` are about as fast in a long stream as in a short one.
- A client gets a message once for each channel and pattern that it listens to. It got one in all, and
  none for a pattern if it also listened to the channel. `PUBLISH` counts them all.
- `SUBSCRIBE`, `UNSUBSCRIBE` and their relatives say to how many channels and patterns together a
  client still listens. They counted each kind alone, so a client took the 0 for the end of it all
  and later messages for the replies to its commands.
- `SUNSUBSCRIBE` without a channel ends all of them. It ended none.
- Clients that listen at a replica get what is published at its primary.
- In RESP3 a client may send any command while it listens, and gets the kind of a message as a text.
  In RESP2 it gets the error of Redis.
- `CLIENT KILL TYPE pubsub` ends those that listen, `TYPE normal` leaves them alone, and `USER` goes
  by the name. `CLIENT LIST` shows `flags=P` for them.
- `RESET` and `QUIT` run at once in a `MULTI` block. They waited for `EXEC`.
- Scripts see and return the same values as in Redis. In a script the reply for a key that is not
  there was `nil` and is `false`, so `if redis.call('GET', KEYS[1]) == false` never held. A status
  is a table with `ok`, numbers lose their fraction, and an error says in which line it came up.
  `redis.setresp`, `map`, `set`, `double`, `big_number` and `verbatim_string` work.
- `SELECT` in a script counts for the commands after it and ends with the script. They changed the
  database that the client had selected.
- A script cannot change the functions and tables that the next one gets. `KEYS`, `ARGV` and
  settings of `cjson` do not stay either.
- `cjson`, `cmsgpack`, `struct` and `bit` have all functions that they have in Redis and give the
  same bytes. `cjson.decode` returned `nil` for a text that is not JSON.
- While a script runs for longer than `lua-time-limit`, others get the error `BUSY` instead of no
  answer. `SCRIPT KILL` ends it, whatever it does, and `SHUTDOWN NOSAVE` ends the server without a
  trace of the script in the log.
- Commands that make no sense in a script are refused there: `MULTI`, `SUBSCRIBE`, `BLPOP`, `EVAL`,
  `CONFIG` and others. After `MULTI` in a script the client was in a transaction. `EVAL_RO`,
  `EVALSHA_RO` and the flags in `#!lua flags=no-writes` hold.
- Libraries of functions are data like the keys. They are in `dump.rdb`, in the log and at the
  replicas, and are there after a restart. They were gone.
- Functions run like scripts: they see the same values, can use `cjson`, `cmsgpack`, `struct` and
  `bit`, and `FUNCTION KILL` ends one that runs for longer than `lua-time-limit`. `FCALL_RO` and the
  flag `no-writes` hold, and local variables of a library stay between calls.
- `FUNCTION LOAD` refuses what Redis refuses, with the same messages. If a library cannot be loaded,
  the one that `REPLACE` names stays.
- `FUNCTION DUMP` and `FUNCTION RESTORE` use the format of Redis and work in both directions. What an
  older version of Zoltraak has dumped can still be restored.
- A user of `ACL SETUSER` may do what the rules say and nothing else. Key patterns, `%R~`, `%W~`,
  channels, selectors and rules for subcommands such as `+config|get` were taken and not kept to, so
  a user with `~a*` could read and change every key.
- Commands in a script, a function or a transaction need the permissions too. `SORT` with `BY` or
  `GET` and searches that find keys by themselves need a permission to read all keys.
- `ACL SETUSER` changes nothing if one of its rules is wrong. A user who loses a channel while
  listening to it, or who is deleted, is disconnected.
- `ACL GETUSER`, `ACL LIST`, `ACL CAT`, `ACL LOG` and `ACL DRYRUN` answer as Redis does. The server
  keeps the SHA-256 of a password instead of the password.
- `--aclfile PATH` names a file of users that is read at the start. The server does not start if a
  line in it is wrong. Users were gone after a restart.
- `AUTH` without a password being set is an error, as in Redis. It answered `OK` to any password.
- After `CONFIG SET requirepass`, every new connection has to log in, and so does one after `RESET`.
- Commands of modules that ended the server or kept it from ever answering again do not any more:
  `TS.RANGE` and `TS.MRANGE` with `+`, an option after `LABELS` in `TS.CREATE`, `TS.ADD` and others,
  `CF.ADD` to a filter with full buckets, `TDIGEST.MERGE` into one of its sources, and counts in
  `TOPK.ADD` that do not fit in 64 bits.
- `--port` takes every port up to 65535 and says what is wrong with other numbers. The server ended
  with a trace, also for a port over 55535.
- A second server with the same port ends and says why. Both ran, and the system gave each client to
  one of the two.
- A cuckoo filter keeps every item that was added. One that was moved for another was lost.
- `CLIENT TRACKING` with `BCAST` tells about every key with one of the prefixes. It told nobody.
  Clients also hear of keys that have expired and of `FLUSHALL`, and `REDIRECT` sends what a client
  in RESP2 can read. Options that do not fit together are an error.
- `CLIENT PAUSE` holds commands back, and `CLIENT REPLY` leaves replies out. Both only said `OK`.
  Without `WRITE`, `CLIENT PAUSE` holds back all commands, as in Redis.
- `CLIENT KILL LADDR` ends connections to an address. It never found any. `CLIENT KILL USER` with a
  user that there is not is an error.
- A client that `CLIENT KILL` has ended is gone at once. For a moment `CLIENT LIST` still showed it, and
  another `CLIENT KILL` counted it again.
- `CLIENT LIST` and `CLIENT INFO` have the fields of Redis, in the same order. What the server does
  not measure is 0 and no made-up number.
- `INFO` counts the keys that are watched and tracked.
- `MONITOR` writes the time as Redis does. There was a `+` in front of the microseconds.
  It shows any byte of a command in a way that can be read back, and `AUTH`, `HELLO` and `MIGRATE`
  without their passwords. It does not show commands for administrators.
- `EXEC` runs nothing if a command before it was refused, because of its name or the number of its
  words. It ran the others.
- `CLIENT TRACKING` notes the keys of every command that reads, and tells about them when any
  command changes them. Only `SET`, `DEL`, `LPUSH` and `SADD` did, so a client kept old values.
- `WATCH` and blocked clients go by the keys of a command and no longer by its other words.
  `SET a b` counted as a change of `b`.
- `COMMAND`, `COMMAND INFO`, `COMMAND GETKEYS` and `COMMAND GETKEYSANDFLAGS` say of all commands
  what Redis says. A cluster client asks them where to send a command.
- An unknown command, or one with too few or too many words, gets the error text of Redis.
- A key that has expired goes by itself, on replicas too. It stayed in memory until a client asked
  for it, so a server whose keys expire and are never read again grew without end.
- The server does not get slower with every key that comes and goes. After 800,000 of them it took
  seven times as long to see that a key is not there, and three times as long to write one.
- A server from which most keys have gone gives back the memory of their places.
- `SCAN` and its kin take each cursor that Redis takes, such as `-1`. `BITCOUNT`, `HRANDFIELD`,
  `ZRANDMEMBER`, `SRANDMEMBER`, `COPY`, `MOVE` and `SELECT` tell the mistake that Redis tells first.
- `DBSIZE` and `INFO` look at no key to count them. `DBSIZE` went through all of them.
- `maxmemory` holds. Before a command runs, keys go as `maxmemory-policy` says, from the log and
  the replicas too, and what may need more memory is refused if none may go. The server accepted the
  setting and grew on.
- `OBJECT IDLETIME` and `OBJECT FREQ` tell how a key is used, `RESTORE` sets it, and
  `CLIENT NO-TOUCH` keeps it. They always said 0.
- An optimized build uses the memory of deleted keys again. The process grew with each key that
  came and went as long as others of the same age stayed. `FLUSHALL`, `FLUSHDB` and `MEMORY PURGE`
  give free memory back to the system.
- `INFO memory`, `MEMORY STATS` and `MEMORY USAGE` tell how much memory there is. The numbers were
  made up: the memory of the process was said to be twice that of the keys, and a set of 300
  integers fifteen times as big as it is.
- `CONFIG SET` takes `maxmemory-policy` in any case, and all numbers of `maxmemory-samples` and
  `lfu-log-factor` that Redis takes.

### Known issues

- There is no TLS and no Redis Cluster. Three servers that take each other's place work in another way,
  see [Three servers](README.md#three-servers). Nothing protects the port on which they talk.
- After a power failure, about the last second of writes can be missing, unless `appendfsync` is `always` or
  the server is one of three.
- `FT.CREATE` makes a search index that is gone after a restart.
- It is slower than Redis: about 60 % of its writes per second with 50 clients.
- A replica that was cut off gets all data anew, and not only what it has missed.
- While the table of keys grows to twice its size, all commands wait, about half a second for three
  million keys.
- CI runs on Linux. macOS is not tested, and Windows is not supported.
