# How the server is built

What the server can do is in the [README](../README.md). This says how it does it, and where. Each file of
`src/` begins with what it is for, so this names only those to begin with.

## Rules that everything keeps

1. **No reply before its change is safe.** A client hears of a change, its own or somebody else's, when it is
   in the log, with `appendfsync always` on the disk, and in a group on the disks of most servers.
2. **One command at a time.** All data belongs to whoever has the turn. No command needs a lock for it, and
   none sees half of another one.
3. **A log that is run again gives the same data.** So the log has what a command did and not what it was
   asked: `SPOP` is there as `SREM`, and `EXPIRE` with the time at which the key goes.
4. **The server does not start with less than all of its data.** It says what is damaged, and
   `--repair-log` is a decision for people.

## The way of a command

Every client has a task, on a thread of its own.

1. `network/request.zig` takes the words of a command out of the bytes that arrive.
2. `Server.runRequest` in `server.zig` waits for the turn (`storage/command_turn.zig`). A client that has sent
   several commands at once keeps it for a few of them (`commands/turn_rules.zig`).
3. `commands/access.zig` says whether the client may do this. In a group `commands/group_rules.zig` says
   whether this server may, and in a cluster `commands/cluster_rules.zig` whether it has the keys.
4. `commands/command_table.zig` knows each command: its number of words, its keys, its flags. The function that
   runs it gets a `Call` (`commands/call.zig`), looks at all of its words first, then changes the data
   (`storage/memory.zig`, and a file for each type) and writes one value as its reply.
5. A command that changes data (`commands/write_commands.zig`) is noted for the log.
6. The turn ends, and the next client has it. Only then does this one write to the log what has come together
   there (`storage/log_queue.zig`), and send its reply (`network/outbox.zig`). A client that reads slowly holds
   up nobody.

A command that waits, such as `BLPOP`, gives the turn away, and gets it from the command that brings the data.
A script (`scripting/engine.zig`) runs its commands in one turn.

## Data in memory

A key has one block of memory with its name, its value and when it expires (`storage/key_map.zig`). A text of up
to 128 bytes is in it too (`storage/text.zig`), and only a longer one has a block of its own. The map of a database
(`utils/parted_map.zig`) has the addresses of these blocks. It consists of parts and grows by one at a time, so
that nobody waits until a million keys have moved.

A small hash, set or sorted set is one block with its elements one after the other (`storage/packed_entries.zig`), and
becomes a map or a tree when that gets larger than 4 KB. Each field of a large hash is one block with its name and its
value (`storage/field_map.zig`), and each member of a large set is one too. They are in maps that consist of parts
like the one of the keys (`utils/ordered_map.zig`). A member of a large sorted set is a block with its score, and both
a map and a tree (`storage/sorted_tree.zig`) have its address. A list is a row of such blocks of 4 KB, and so is a
stream (`storage/stream_entries.zig`), where a block has the names of its fields once.

## Data on disk

`appendonlydir` has a snapshot and a log of all that came after it. `storage/aof.zig` writes the records, and
`storage/aof_directory.zig` says what the files are. Frames, checksums and the sync are those of
[strata](https://github.com/yusa-imit/strata). A child process writes a new snapshot when the log is long, from
the memory as it was at one moment (`storage/data_copy.zig`), while the others go on.

At the start `restore.zig` reads both. `repair.zig` is `--check-log` and `--repair-log`.

`dump.rdb`, `DUMP` and what a Redis sends to its replicas have the format of Redis (`storage/redis_file.zig` and
`storage/redis_values.zig`). The snapshots of the log have one of their own (`storage/persistence.zig`).

## Several servers

**A replica** (`replica_link.zig`) takes the data of its primary and then each command. The primary sends what is
in its log (`storage/replication.zig`), and keeps the last part of it for a link that was cut
(`storage/backlog.zig`).

**A group** (`group.zig`) agrees on its log, with [synod](https://github.com/yusa-imit/synod). The one that leads
runs the commands, as above. Its records go into the log of the group and not into `appendonlydir`, and replies
wait until most servers have them. If it loses the lead before that, it begins again from its last snapshot.

**A cluster** (`cluster/`) is several groups that divide the keys. [ADR 0001](adr/0001-cluster-of-groups.md) says
how they agree on who has which, and how slots move.

## The client

`zoltraak-cli` is `cli.zig` and `client/`. It uses the same code to take a line apart as the server.

## Tests

[`tests/README.md`](../tests/README.md) says where they are, and the README [how to run them](../README.md#tests).
Whoever adds a command adds it to the table, writes a test that a Redis would pass too, and lets
`tools/compare.zig` send it.
