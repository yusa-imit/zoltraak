# 0001: A cluster of groups

Status: accepted, 2026-12-29 (KOZ-154). What is done says the changelog.

## Context

A group of three servers has all keys on each of them, and one of them runs all commands. When that
is not enough, the keys have to be on several groups. The clients for that exist: Redis Cluster
divides the keys into 16,384 slots, and a client asks any server which one has which slot.

What Redis has behind that does not suit a group. There each server has a table of its own, tells
the others in gossip, and the higher `config epoch` wins. Two servers can think for a while that a
slot is theirs, and what the loser took meanwhile is lost. Zoltraak promises that no reply is lost.

Slots also have to move between groups while clients write, and any server can die at any moment of
that. Redis up to 8.2 moves key by key: a client gets `ASK` for keys that are gone already,
commands with several keys fail with `TRYAGAIN`, and a move that breaks off is left for a human to
repair.

`src/commands/cluster.zig` and `src/storage/cluster.zig` came before groups. They cannot be turned
on, nothing in them talks to another server, and nothing is built on them here.

## Decision

**A slot belongs to one group, and only that group can give it away.** The first group begins with
all slots (`CLUSTER ADDSLOTSRANGE 0 16383`). It gives a slot to another group by a record in its
own log. That record has the new owner and an epoch, one more than before. So for each slot there
is one chain of owners, no two groups can ever have the same epoch of it, and nobody has to vote on
it. There is no group that all depend on.

**Everybody else only repeats what an owner has said.** A group has a table with the owner and
epoch of each slot, and with the servers of each group and the one that leads. Each fact has a
version that only grows: the epoch of a slot, the place in its log where a group has changed its
servers, the term of a leader. Two tables become one by taking the newer of each fact, in any order
and any number of times. The table is a part of the data of a group, in its log and its snapshots.
The leaders tell each other what is new, and ask a random one every second, for what was lost. Who
has an old table sends a client to a former owner, and that one knows better.

**A slot moves as a whole.** `CLUSTER MIGRATESLOTS`, as in Valkey 9, tells the leader of the owner
to do it. A group that gets slots calls that an import.

1. The new owner notes that an import begins. It has a number: the epoch that the slot has now, the
   term of the leader that sends, and a count. Whatever comes with a lower number from then on is
   refused, also what an old connection still brings, and what an older import had brought is
   dropped.
2. The leader sends all keys of the slots, and again each key that has changed since. The new owner
   keeps them in its log, in a database that no client can see.
3. When little is left, commands that write to these slots wait. The leader sends the rest, and the
   new owner says that it has everything in its log. If that takes too long, the clients go on and
   the leader tries again later.
4. The leader puts into its log that the slots belong to the new owner. **This record is the moment
   of the move.** Before it nothing has happened: a leader that dies leaves an import that nobody
   will finish, and the next one begins again with a higher number. After it the old owner answers
   `MOVED`.
5. It tells the new owner, again and again until that one has noted it, also if other servers lead
   by then. The new owner starts to serve the slots, and the old one deletes its keys bit by bit.

An import that is complete waits for the word of the old owner, however long that takes: only a
higher number or a newer owner ends it. And nobody tells of a fact before most servers of the group
have it on their disks, so none is ever taken back.

There is one time when nobody serves the slots: after step 4, until the new owner has heard of it.
That is one message, or if a leader dies just then, one election.

**Clients** get `MOVED` and `CROSSSLOT` as in Redis, and `CLUSTERDOWN` while nobody leads the
group. The servers that do not lead answer `MOVED` too, and serve reads after `READONLY`. `ASK` is
never needed: until step 4 the old owner has all keys. `ASKING` is taken and does nothing.

**Groups talk as clients do**, on the port for clients and with `masteruser` and `masterauth`. What
a group sends can be seen, and there is one place that decides who may do what.

**A group leaves with `CLUSTER RESET`**, once it has no slots. It gets another ID then, and an
import names the group that it is for. So nobody can give slots to a group that is not there any
more, also if another one has its address. That a group is gone is a fact about its servers like
any other, with a version. Only this one may also come from others (`CLUSTER FORGET`), when no
server of the group answers. If it is there after all, it says so with a higher version.

**A message of `PUBLISH` goes to every server**, from the one that a client gave it to. Clients of
Redis Cluster listen on any server and publish on any. It is not in a log, and is lost for a server
that is not there just then, as in Redis.

## Consequences

- No command has to know that a slot is on the move. Transactions, scripts and commands with
  several keys work until step 3, and after step 4 elsewhere.
- `redis-cli --cluster create` does not work: it gives each server some slots first and lets them
  meet later. Here a cluster begins with one group, others join with `CLUSTER MEET` while they are
  empty, and slots move to them. `CLUSTER SETSLOT` and `CLUSTER FAILOVER` are errors.
- A key that changes all the time is sent more than once, and as a whole. A large one makes step 3
  longer.
- There is only database 0, as in Redis Cluster. The database for imports is number 1.
- A group that is lost for good takes its slots with it. Redis can be told to go on without these
  keys (`CLUSTER FAILOVER TAKEOVER`). That can come when somebody needs it, as a command that says
  what it loses.
- The table is 16,384 entries of 16 bytes at most, and goes over the network as ranges.
