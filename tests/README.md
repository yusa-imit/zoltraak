# Tests of the server

| Command | What runs |
|---------|-----------|
| `zig build test` | The tests in `src/`, and every file that `all.zig` names, as one program |
| `zig build test-group` | `group_failures.zig` and `power_server.zig`: servers that are killed, frozen, cut off, or lose their power |
| `bash tests/integration_test.sh` | `redis-cli` against a server that runs already |
| `node tests/queue/features.mjs` | BullMQ, a job queue, against a server |

Most files start a server of their own with `running_server.zig` (one server) or `running_group.zig`
(three that agree), and talk to it over a connection. What a file is about stands at its top.

What a command answers belongs into `table.txt`: one line with the command and its answer. A test
sends all of it to this server in both protocols, and CI sends it to Redis too.

A new file has to be added to `all.zig`, or nothing builds it. The tests that nothing had built
for a long time, and those that `table.txt` took the place of, are still in the tag `v0.3.0`.
