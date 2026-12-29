//! The commands for streams, with what Redis answers.

const std = @import("std");
const testing = std.testing;
const answers = @import("answers.zig");
const running_server = @import("running_server.zig");
const stored_data = @import("stored_data.zig");

const Running = running_server.Running;

const wrong_type = "WRONGTYPE Operation against a key holding the wrong kind of value";
const no_id = "ERR Invalid stream ID specified as stream command argument";
const no_integer = "ERR value is not an integer or out of range";
const syntax = "ERR syntax error";

fn expectAnswers(cases: []const answers.Case) !void {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try answers.expect(client, cases);
}

test "an entry gets an ID that is higher than all before" {
    try expectAnswers(&.{
        .{ "XADD s 1-1 a 1 b 2", "1-1" },
        .{
            "XADD s 1-1 a 1",
            "ERR The ID specified in XADD is equal or smaller than the target stream top item",
        },
        .{
            "XADD s 1-0 a 1",
            "ERR The ID specified in XADD is equal or smaller than the target stream top item",
        },
        .{ "XADD s 1-* a 1", "1-2" },
        .{
            "XADD s 0-* a 1",
            "ERR The ID specified in XADD is equal or smaller than the target stream top item",
        },
        .{ "XADD s 3 a 1", "3-0" },
        .{ "XADD s 3-* a 1", "3-1" },
        .{ "XADD s 007-08 a 1", "7-8" },
        .{ "XADD s 0-0 a 1", "ERR The ID specified in XADD must be greater than 0-0" },
        .{ "XADD none 0-0 a 1", "ERR The ID specified in XADD must be greater than 0-0" },
        .{ "XADD none 0 a 1", "ERR The ID specified in XADD must be greater than 0-0" },
        .{ "XADD none 0-* a 1", "0-1" },
        .{ "XADD s - a 1", no_id },
        .{ "XADD s + a 1", no_id },
        .{ "XADD s x a 1", no_id },
        .{ "XADD s 1-x a 1", no_id },
        .{ "XADD s 1-1-1 a 1", no_id },
        .{ "XADD s -1 a 1", no_id },
        .{ "XADD s 18446744073709551616 a 1", no_id },
        .{ "XADD s 9", "ERR wrong number of arguments for 'xadd' command" },
        .{ "XADD s 9 a", "ERR wrong number of arguments for 'xadd' command" },
        .{ "XADD s 9 a 1 b", "ERR wrong number of arguments for 'xadd' command" },
        .{ "XADD s NOMKSTREAM 9 a 1", "9-0" },
        .{ "XADD none2 NOMKSTREAM 9 a 1", "nil" },
        .{ "XADD none2 nomkstream 9 a", "ERR wrong number of arguments for 'xadd' command" },
        .{ "EXISTS none2", "0" },
        .{ "XLEN s", "6" },
        .{ "XLEN none2", "0" },
        .{
            "XRANGE s - +",
            "[[1-1 [a 1 b 2]] [1-2 [a 1]] [3-0 [a 1]] [3-1 [a 1]] [7-8 [a 1]] [9-0 [a 1]]]",
        },
        .{
            "XADD s 18446744073709551615-18446744073709551615 last one",
            "18446744073709551615-18446744073709551615",
        },
        .{
            "XADD s * a 1",
            "ERR The stream has exhausted the last possible ID, unable to add more items",
        },
        .{
            "XADD s 5 a 1",
            "ERR The stream has exhausted the last possible ID, unable to add more items",
        },
        .{ "XADD t 5-18446744073709551615 a 1", "5-18446744073709551615" },
        .{ "SET text 1", "OK" },
        .{ "XADD text * a 1", wrong_type },
        .{ "XLEN text", wrong_type },
        .{ "XADD", "ERR wrong number of arguments for 'xadd' command" },
        .{ "XADD s 1", "ERR wrong number of arguments for 'xadd' command" },
    });
}

test "a range has its ends in it, or not" {
    try expectAnswers(&.{
        .{ "XADD s 1-1 a 1", "1-1" },
        .{ "XADD s 1-2 a 2", "1-2" },
        .{ "XADD s 2-0 a 3", "2-0" },
        .{ "XADD s 2-5 a 4", "2-5" },
        .{ "XRANGE s - +", "[[1-1 [a 1]] [1-2 [a 2]] [2-0 [a 3]] [2-5 [a 4]]]" },
        .{ "XRANGE s 1 1", "[[1-1 [a 1]] [1-2 [a 2]]]" },
        .{ "XRANGE s 1-2 2", "[[1-2 [a 2]] [2-0 [a 3]] [2-5 [a 4]]]" },
        .{ "XRANGE s 1-2 2-0", "[[1-2 [a 2]] [2-0 [a 3]]]" },
        .{ "XRANGE s (1-2 2-5", "[[2-0 [a 3]] [2-5 [a 4]]]" },
        .{ "XRANGE s (1-1 (2-5", "[[1-2 [a 2]] [2-0 [a 3]]]" },
        .{ "XRANGE s (1 (2", "[[1-1 [a 1]] [1-2 [a 2]] [2-0 [a 3]] [2-5 [a 4]]]" },
        .{ "XRANGE s 2 1", "[]" },
        .{ "XRANGE s - + COUNT 2", "[[1-1 [a 1]] [1-2 [a 2]]]" },
        .{ "XRANGE s - + COUNT 0", "nil" },
        .{ "XRANGE s - + COUNT -5", "nil" },
        .{ "XRANGE none - + COUNT 0", "[]" },
        .{ "XRANGE s - + COUNT 3 COUNT 1", "[[1-1 [a 1]]]" },
        .{ "XRANGE s - + COUNT", syntax },
        .{ "XRANGE s - + COUNT x", no_integer },
        .{ "XRANGE s - + FOO 1", syntax },
        .{ "XRANGE s + -", "[]" },
        .{ "XRANGE s ( +", no_id },
        .{ "XRANGE s (- +", no_id },
        .{ "XRANGE s x +", no_id },
        .{ "XRANGE s - (0-0", "ERR invalid end ID for the interval" },
        .{
            "XRANGE s (18446744073709551615-18446744073709551615 +",
            "ERR invalid start ID for the interval",
        },
        .{ "XREVRANGE s + -", "[[2-5 [a 4]] [2-0 [a 3]] [1-2 [a 2]] [1-1 [a 1]]]" },
        .{ "XREVRANGE s 2-0 1-2", "[[2-0 [a 3]] [1-2 [a 2]]]" },
        .{ "XREVRANGE s (2-5 (1-1 COUNT 1", "[[2-0 [a 3]]]" },
        .{ "XREVRANGE s - +", "[]" },
        .{ "XREVRANGE none + -", "[]" },
        .{ "SET text 1", "OK" },
        .{ "XRANGE text - +", wrong_type },
        .{ "XREVRANGE text + -", wrong_type },
        .{ "XRANGE s -", "ERR wrong number of arguments for 'xrange' command" },
    });
}

test "entries are deleted" {
    try expectAnswers(&.{
        .{ "XADD s 1 a 1", "1-0" },
        .{ "XADD s 2 a 2", "2-0" },
        .{ "XADD s 3 a 3", "3-0" },
        .{ "XDEL s 2 2 9", "1" },
        .{ "XDEL s 1-1", "0" },
        .{ "XDEL s x 1", no_id },
        .{ "XDEL none x", "0" },
        .{ "XRANGE s - +", "[[1-0 [a 1]] [3-0 [a 3]]]" },
        .{
            "XINFO STREAM s",
            "[length 2 radix-tree-keys 1 radix-tree-nodes 2 last-generated-id 3-0 " ++
                "max-deleted-entry-id 2-0 entries-added 3 recorded-first-entry-id 1-0 groups 0 " ++
                "first-entry [1-0 [a 1]] last-entry [3-0 [a 3]]]",
        },
        .{ "XDEL s 1 3", "2" },
        .{ "EXISTS s", "1" },
        .{ "XLEN s", "0" },
        .{
            "XINFO STREAM s",
            "[length 0 radix-tree-keys 0 radix-tree-nodes 1 last-generated-id 3-0 " ++
                "max-deleted-entry-id 3-0 entries-added 3 recorded-first-entry-id 0-0 groups 0 " ++
                "first-entry nil last-entry nil]",
        },
        .{
            "XADD s 3 a 3",
            "ERR The ID specified in XADD is equal or smaller than the target stream top item",
        },
        .{ "XADD s 4 a 4", "4-0" },
        .{ "SET text 1", "OK" },
        .{ "XDEL text 1", wrong_type },
    });
}

test "a stream is trimmed to a length or to an ID" {
    try expectAnswers(&.{
        .{ "CONFIG SET stream-node-max-entries 1", "OK" },
        .{ "XADD s 1 a 1", "1-0" },
        .{ "XADD s 2 a 2", "2-0" },
        .{ "XADD s 3 a 3", "3-0" },
        .{ "XADD s 4 a 4", "4-0" },
        .{ "XADD s 5 a 5", "5-0" },
        .{ "XTRIM s MAXLEN 9", "0" },
        .{ "XTRIM s MAXLEN 4", "1" },
        .{ "XTRIM s MAXLEN = 4", "0" },
        .{ "XTRIM s MAXLEN ~ 0 LIMIT 1", "1" },
        .{ "XTRIM s MINID 4", "1" },
        .{ "XRANGE s - +", "[[4-0 [a 4]] [5-0 [a 5]]]" },
        .{ "XTRIM s MINID = 4-1", "1" },
        .{ "XTRIM s MINID ~ 9 LIMIT 0", "1" },
        .{ "XLEN s", "0" },
        .{ "XADD s MAXLEN 2 6 a 6", "6-0" },
        .{ "XADD s MAXLEN 2 7 a 7", "7-0" },
        .{ "XADD s MAXLEN = 2 8 a 8", "8-0" },
        .{ "XADD s MINID 8 9 a 9", "9-0" },
        .{ "XADD s MAXLEN ~ 1 LIMIT 1 10 a 10", "10-0" },
        .{ "XRANGE s - +", "[[9-0 [a 9]] [10-0 [a 10]]]" },
        .{ "XADD s MAXLEN 0 11 a 11", "11-0" },
        .{ "XLEN s", "0" },
        .{ "XTRIM none MAXLEN 0", "0" },
        .{ "XTRIM s MAXLEN -1", "ERR The MAXLEN argument must be >= 0." },
        .{ "XTRIM s MAXLEN x", no_integer },
        .{ "XTRIM s MINID x", no_id },
        .{
            "XTRIM s MAXLEN 1 MINID 1",
            "ERR syntax error, MAXLEN and MINID options at the same time are not compatible",
        },
        .{
            "XTRIM s MAXLEN 1 LIMIT 1",
            "ERR syntax error, LIMIT cannot be used without the special ~ option",
        },
        .{ "XTRIM s MAXLEN ~ 1 LIMIT -1", "ERR The LIMIT argument must be >= 0." },
        .{
            "XTRIM s LIMIT 1",
            "ERR syntax error, LIMIT cannot be used without specifying a trimming strategy",
        },
        .{ "XTRIM s LIMIT 0", "ERR syntax error, XTRIM must be called with a trimming strategy" },
        .{ "XTRIM s MAXLEN", "ERR wrong number of arguments for 'xtrim' command" },
        .{ "XTRIM s NOMKSTREAM MAXLEN 1", syntax },
        .{
            "XADD s LIMIT 1 12 a 1",
            "ERR syntax error, LIMIT cannot be used without specifying a trimming strategy",
        },
        .{
            "XADD s MAXLEN 1 LIMIT 1 12 a 1",
            "ERR syntax error, LIMIT cannot be used without the special ~ option",
        },
        .{
            "XADD s MAXLEN 1 MINID 1 12 a 1",
            "ERR syntax error, MAXLEN and MINID options at the same time are not compatible",
        },
        .{ "XADD s MAXLEN -1 12 a 1", "ERR The MAXLEN argument must be >= 0." },
        .{ "XADD s MAXLEN 12 a 1", no_id },
        .{ "SET text 1", "OK" },
        .{ "XTRIM text MAXLEN 1", wrong_type },
    });
}

test "XSETID says which IDs are gone" {
    try expectAnswers(&.{
        .{ "XSETID none 1-1", "ERR no such key" },
        .{ "XADD s 5 a 1", "5-0" },
        .{
            "XSETID s 4",
            "ERR The ID specified in XSETID is smaller than the target stream top item",
        },
        .{ "XSETID s 7-1", "OK" },
        .{
            "XADD s 7-1 a 1",
            "ERR The ID specified in XADD is equal or smaller than the target stream top item",
        },
        .{ "XADD s 7-* a 1", "7-2" },
        .{
            "XSETID s 9 ENTRIESADDED 1",
            "ERR The entries_added specified in XSETID is smaller than the target stream length",
        },
        .{ "XSETID s 9 ENTRIESADDED -1", "ERR entries_added must be positive" },
        .{ "XSETID s 9 ENTRIESADDED 20 MAXDELETEDID 8", "OK" },
        .{
            "XINFO STREAM s",
            "[length 2 radix-tree-keys 1 radix-tree-nodes 2 last-generated-id 9-0 " ++
                "max-deleted-entry-id 8-0 entries-added 20 recorded-first-entry-id 5-0 groups 0 " ++
                "first-entry [5-0 [a 1]] last-entry [7-2 [a 1]]]",
        },
        .{
            "XSETID s 9 MAXDELETEDID 9-1",
            "ERR The ID specified in XSETID is smaller than the provided max_deleted_entry_id",
        },
        .{ "XSETID s 9 MAXDELETEDID", syntax },
        .{ "XSETID s 9 FOO 1", syntax },
        .{ "XSETID s x", no_id },
        .{ "XSETID s +", no_id },
        .{ "SET text 1", "OK" },
        .{ "XSETID text 1", wrong_type },
    });
}

test "XREAD finds what came after an ID" {
    try expectAnswers(&.{
        .{ "XADD s 1 a 1", "1-0" },
        .{ "XADD s 2 a 2", "2-0" },
        .{ "XADD t 2 b 2", "2-0" },
        .{ "XREAD STREAMS s 0", "[[s [[1-0 [a 1]] [2-0 [a 2]]]]]" },
        .{ "XREAD COUNT 1 STREAMS s t 0 0", "[[s [[1-0 [a 1]]]] [t [[2-0 [b 2]]]]]" },
        .{ "XREAD STREAMS s t 2 1", "[[t [[2-0 [b 2]]]]]" },
        .{ "XREAD STREAMS s t 2 2", "nil" },
        .{ "XREAD STREAMS s t $ 0", "[[t [[2-0 [b 2]]]]]" },
        .{ "XREAD STREAMS none s 0 1", "[[s [[2-0 [a 2]]]]]" },
        .{ "XREAD STREAMS s s 0 1", "[[s [[1-0 [a 1]] [2-0 [a 2]]]] [s [[2-0 [a 2]]]]]" },
        .{ "XREAD COUNT 0 STREAMS s 0", "[[s [[1-0 [a 1]] [2-0 [a 2]]]]]" },
        .{ "XREAD COUNT -1 STREAMS s 1", "[[s [[2-0 [a 2]]]]]" },
        .{ "XREAD COUNT x STREAMS s 0", no_integer },
        .{
            "XREAD STREAMS s >",
            "ERR The > ID can be specified only when calling XREADGROUP using the GROUP <group> " ++
                "<consumer> option.",
        },
        .{ "XREAD STREAMS s x", no_id },
        .{
            "XREAD STREAMS s t 0",
            "ERR Unbalanced XREAD list of streams: for each stream key an ID or '$' must be " ++
                "specified.",
        },
        .{ "XREAD STREAMS s", "ERR wrong number of arguments for 'xread' command" },
        .{ "XREAD STREAMS", "ERR wrong number of arguments for 'xread' command" },
        .{ "XREAD COUNT 1", "ERR wrong number of arguments for 'xread' command" },
        .{
            "XREAD GROUP g c STREAMS s 0",
            "ERR The GROUP option is only supported by XREADGROUP. You called XREAD instead.",
        },
        .{
            "XREAD NOACK STREAMS s 0",
            "ERR The NOACK option is only supported by XREADGROUP. You called XREAD instead.",
        },
        .{ "XREAD FOO STREAMS s 0", syntax },
        .{ "XREAD BLOCK 1 STREAMS s $", "nil" },
        .{ "XREAD BLOCK 0 STREAMS s 1", "[[s [[2-0 [a 2]]]]]" },
        .{ "XREAD BLOCK -1 STREAMS s $", "ERR timeout is negative" },
        .{ "XREAD BLOCK x STREAMS s $", "ERR timeout is not an integer or out of range" },
        .{ "XREAD STREAMS s 18446744073709551615-18446744073709551615", "nil" },
        .{ "SET text 1", "OK" },
        .{ "XREAD STREAMS s text 0 0", wrong_type },
    });
}

test "a group hands out each entry once" {
    try expectAnswers(&.{
        .{ "XADD s 1 a 1", "1-0" },
        .{ "XADD s 2 a 2", "2-0" },
        .{ "XADD s 3 a 3", "3-0" },
        .{ "XGROUP CREATE s g 0", "OK" },
        .{ "XREADGROUP GROUP g alice COUNT 1 STREAMS s >", "[[s [[1-0 [a 1]]]]]" },
        .{ "XREADGROUP GROUP g bob COUNT 1 STREAMS s >", "[[s [[2-0 [a 2]]]]]" },
        .{ "XREADGROUP GROUP g alice STREAMS s >", "[[s [[3-0 [a 3]]]]]" },
        .{ "XREADGROUP GROUP g alice STREAMS s >", "nil" },
        .{ "XREADGROUP GROUP g alice STREAMS s 0", "[[s [[1-0 [a 1]] [3-0 [a 3]]]]]" },
        .{ "XREADGROUP GROUP g alice COUNT 1 STREAMS s 1", "[[s [[3-0 [a 3]]]]]" },
        .{ "XREADGROUP GROUP g alice STREAMS s 3", "[[s []]]" },
        .{ "XREADGROUP GROUP g bob STREAMS s 0-0", "[[s [[2-0 [a 2]]]]]" },
        .{ "XPENDING s g", "[3 1-0 3-0 [[alice 2] [bob 1]]]" },
        .{ "XACK s g 1 9", "1" },
        .{ "XACK s g 1", "0" },
        .{ "XACK s none 1", "0" },
        .{ "XACK none g x", "0" },
        .{ "XACK s g 2 x", no_id },
        .{ "XPENDING s g", "[2 2-0 3-0 [[alice 1] [bob 1]]]" },
        .{ "XDEL s 3", "1" },
        .{ "XREADGROUP GROUP g alice STREAMS s 0", "[[s [[3-0 nil]]]]" },
        .{
            "XINFO GROUPS s",
            "[[name g consumers 2 pending 2 last-delivered-id 3-0 entries-read 3 lag 0]]",
        },
        .{ "XADD s 4 a 4", "4-0" },
        .{ "XREADGROUP GROUP g alice NOACK STREAMS s >", "[[s [[4-0 [a 4]]]]]" },
        .{ "XPENDING s g", "[2 2-0 3-0 [[alice 1] [bob 1]]]" },
        .{ "XADD t 1 b 1", "1-0" },
        .{ "XADD s 5 a 5", "5-0" },
        .{
            "XREADGROUP GROUP g alice STREAMS s t > >",
            "NOGROUP No such key 't' or consumer group 'g' in XREADGROUP with GROUP option",
        },
        .{ "XGROUP CREATE t g 0", "OK" },
        .{ "XREADGROUP GROUP g alice STREAMS s t > >", "[[s [[5-0 [a 5]]]] [t [[1-0 [b 1]]]]]" },
        .{ "XADD s 6 a 6", "6-0" },
        .{ "XREADGROUP GROUP g alice STREAMS s s > >", "[[s [[6-0 [a 6]]]]]" },
        .{
            "XREADGROUP GROUP g alice STREAMS s s 5 0",
            "[[s [[6-0 [a 6]]]] [s [[3-0 nil] [5-0 [a 5]] [6-0 [a 6]]]]]",
        },
        .{
            "XREADGROUP GROUP g alice STREAMS none >",
            "NOGROUP No such key 'none' or consumer group 'g' in XREADGROUP with GROUP option",
        },
        .{
            "XREADGROUP GROUP none alice STREAMS s >",
            "NOGROUP No such key 's' or consumer group 'none' in XREADGROUP with GROUP option",
        },
        .{
            "XREADGROUP GROUP g alice STREAMS s $",
            "ERR The $ ID is meaningless in the context of XREADGROUP: you want to read the " ++
                "history of this consumer by specifying a proper ID, or use the > ID to get new " ++
                "messages. The $ ID would just return an empty result set.",
        },
        .{ "XREADGROUP GROUP g alice STREAMS s x", no_id },
        .{
            "XREADGROUP COUNT 1 STREAMS s >",
            "ERR wrong number of arguments for 'xreadgroup' command",
        },
        .{
            "XREADGROUP GROUP g alice COUNT 1",
            "ERR wrong number of arguments for 'xreadgroup' command",
        },
        .{ "XREADGROUP GROUP g alice FOO STREAMS s >", syntax },
        .{ "XREADGROUP GROUP g alice BLOCK 1 STREAMS s >", "nil" },
        .{ "SET text 1", "OK" },
        .{ "XREADGROUP GROUP g alice STREAMS text >", wrong_type },
        .{ "XACK text g 1", wrong_type },
    });
}

test "groups and consumers come and go" {
    try expectAnswers(&.{
        .{
            "XGROUP CREATE s g 0",
            "ERR The XGROUP subcommand requires the key to exist. Note that for CREATE you may " ++
                "want to use the MKSTREAM option to create an empty stream automatically.",
        },
        .{ "XGROUP CREATE s g $ MKSTREAM", "OK" },
        .{ "XGROUP CREATE s g 0 MKSTREAM", "BUSYGROUP Consumer Group name already exists" },
        .{ "XADD s 5 a 1", "5-0" },
        .{ "XGROUP CREATE s h $", "OK" },
        .{ "XGROUP CREATE s i x", no_id },
        .{ "XGROUP CREATE s i 3-3 ENTRIESREAD 0", "OK" },
        .{
            "XGROUP CREATE s j 0 ENTRIESREAD -2",
            "ERR value for ENTRIESREAD must be positive or -1",
        },
        .{ "XGROUP CREATE s j 0 ENTRIESREAD x", no_integer },
        .{
            "XGROUP CREATE s j 0 ENTRIESREAD",
            "ERR unknown subcommand or wrong number of arguments for 'CREATE'. Try XGROUP HELP.",
        },
        .{
            "XGROUP CREATE s j 0 FOO",
            "ERR unknown subcommand or wrong number of arguments for 'CREATE'. Try XGROUP HELP.",
        },
        .{
            "XINFO GROUPS s",
            "[[name g consumers 0 pending 0 last-delivered-id 0-0 entries-read nil lag 1] [name " ++
                "h consumers 0 pending 0 last-delivered-id 5-0 entries-read nil lag 0] [name i " ++
                "consumers 0 pending 0 last-delivered-id 3-3 entries-read 0 lag 1]]",
        },
        .{ "XGROUP SETID s h 0", "OK" },
        .{ "XGROUP SETID s h $ ENTRIESREAD 1", "OK" },
        .{ "XGROUP SETID s h +", "OK" },
        .{ "XGROUP SETID s h -", "OK" },
        .{ "XGROUP SETID s h x", no_id },
        .{ "XGROUP SETID s none 0", "NOGROUP No such consumer group 'none' for key name 's'" },
        .{
            "XGROUP SETID none g 0",
            "ERR The XGROUP subcommand requires the key to exist. Note that for CREATE you may " ++
                "want to use the MKSTREAM option to create an empty stream automatically.",
        },
        .{
            "XGROUP SETID s h 0 MKSTREAM",
            "ERR unknown subcommand or wrong number of arguments for 'SETID'. Try XGROUP HELP.",
        },
        .{ "XGROUP CREATECONSUMER s g alice", "1" },
        .{ "XGROUP CREATECONSUMER s g alice", "0" },
        .{
            "XGROUP CREATECONSUMER s none alice",
            "NOGROUP No such consumer group 'none' for key name 's'",
        },
        .{
            "XGROUP CREATECONSUMER none g alice",
            "ERR The XGROUP subcommand requires the key to exist. Note that for CREATE you may " ++
                "want to use the MKSTREAM option to create an empty stream automatically.",
        },
        .{ "XREADGROUP GROUP g alice STREAMS s >", "[[s [[5-0 [a 1]]]]]" },
        .{ "XGROUP DELCONSUMER s g bob", "0" },
        .{ "XGROUP DELCONSUMER s g alice", "1" },
        .{ "XPENDING s g", "[0 nil nil nil]" },
        .{
            "XGROUP DELCONSUMER s none alice",
            "NOGROUP No such consumer group 'none' for key name 's'",
        },
        .{ "XGROUP DESTROY s g", "1" },
        .{ "XGROUP DESTROY s g", "0" },
        .{
            "XGROUP DESTROY none g",
            "ERR The XGROUP subcommand requires the key to exist. Note that for CREATE you may " ++
                "want to use the MKSTREAM option to create an empty stream automatically.",
        },
        .{ "XGROUP FOO s g", "ERR unknown subcommand 'FOO'. Try XGROUP HELP." },
        .{ "XGROUP DESTROY s", "ERR wrong number of arguments for 'xgroup|destroy' command" },
        .{ "XGROUP DESTROY s g x", "ERR wrong number of arguments for 'xgroup|destroy' command" },
        .{ "XGROUP CREATE s g", "ERR wrong number of arguments for 'xgroup|create' command" },
        .{ "XGROUP", "ERR wrong number of arguments for 'xgroup' command" },
        .{ "SET text 1", "OK" },
        .{ "XGROUP CREATE text g 0 MKSTREAM", wrong_type },
        .{ "XGROUP DESTROY text g", wrong_type },
        .{ "XGROUP CREATE new g $ MKSTREAM", "OK" },
        .{ "XLEN new", "0" },
        .{ "TYPE new", "stream" },
    });
}

test "XPENDING shows who has what" {
    try expectAnswers(&.{
        .{ "XADD s 1 a 1", "1-0" },
        .{ "XADD s 2 a 2", "2-0" },
        .{ "XADD s 3 a 3", "3-0" },
        .{ "XGROUP CREATE s g 0", "OK" },
        .{ "XPENDING s g", "[0 nil nil nil]" },
        .{ "XREADGROUP GROUP g bob COUNT 1 STREAMS s >", "[[s [[1-0 [a 1]]]]]" },
        .{ "XREADGROUP GROUP g alice STREAMS s >", "[[s [[2-0 [a 2]] [3-0 [a 3]]]]]" },
        .{ "XPENDING s g", "[3 1-0 3-0 [[alice 2] [bob 1]]]" },
        .{ "XPENDING s g - + 0", "[]" },
        .{ "XPENDING s g - + -1", "[]" },
        .{ "XPENDING s g - + 9 none", "[]" },
        .{ "XPENDING s g IDLE 100000 - + 9", "[]" },
        .{ "XPENDING s g IDLE 100000 - + 9 bob", "[]" },
        .{ "XPENDING s g 5 + 9", "[]" },
        .{ "XPENDING s g x + 9", no_id },
        .{ "XPENDING s g - + x", no_integer },
        .{
            "XPENDING s g (18446744073709551615-18446744073709551615 + 1",
            "ERR invalid start ID for the interval",
        },
        .{ "XPENDING s g - (0-0 1", "ERR invalid end ID for the interval" },
        .{ "XPENDING s g IDLE x - + 9", no_integer },
        .{ "XPENDING s g IDLE 1 - +", syntax },
        .{ "XPENDING s g - +", syntax },
        .{ "XPENDING s g -", syntax },
        .{ "XPENDING s none", "NOGROUP No such key 's' or consumer group 'none'" },
        .{ "XPENDING none g", "NOGROUP No such key 'none' or consumer group 'g'" },
        .{ "XPENDING none g - + 1", "NOGROUP No such key 'none' or consumer group 'g'" },
        .{ "SET text 1", "OK" },
        .{ "XPENDING text g", wrong_type },
    });
}

test "XCLAIM takes entries over" {
    try expectAnswers(&.{
        .{ "XADD s 1 a 1", "1-0" },
        .{ "XADD s 2 a 2", "2-0" },
        .{ "XADD s 3 a 3", "3-0" },
        .{ "XADD s 4 a 4", "4-0" },
        .{ "XGROUP CREATE s g 0", "OK" },
        .{
            "XREADGROUP GROUP g bob COUNT 3 STREAMS s >",
            "[[s [[1-0 [a 1]] [2-0 [a 2]] [3-0 [a 3]]]]]",
        },
        .{ "XCLAIM s g alice 0 1", "[[1-0 [a 1]]]" },
        .{ "XCLAIM s g alice 100000 2", "[]" },
        .{ "XCLAIM s g alice 0 2 3 JUSTID", "[2-0 3-0]" },
        .{ "XCLAIM s g alice 0 4", "[]" },
        .{ "XPENDING s g", "[3 1-0 3-0 [[alice 3]]]" },
        .{ "XCLAIM s g alice 0 4 FORCE JUSTID RETRYCOUNT 5", "[4-0]" },
        .{ "XCLAIM s g alice 0 4 9 IDLE 200000 FORCE", "[[4-0 [a 4]]]" },
        .{ "XPENDING s g IDLE 200000 4 4 1 bob", "[]" },
        .{ "XCLAIM s g alice 100000 1 2 3 4 JUSTID", "[4-0]" },
        .{ "XCLAIM s g alice 0 1 TIME 1000 JUSTID", "[1-0]" },
        .{ "XCLAIM s g alice 100000 1 2 3 4 JUSTID", "[1-0]" },
        .{ "XDEL s 1 2", "2" },
        .{ "XCLAIM s g alice 0 1 2 3", "[[3-0 [a 3]]]" },
        .{ "XPENDING s g", "[2 3-0 4-0 [[alice 2]]]" },
        .{ "XCLAIM s g alice 0 3 LASTID 7 JUSTID", "[3-0]" },
        .{ "XADD s 7 a 1", "7-0" },
        .{ "XADD s 8 a 1", "8-0" },
        .{ "XREADGROUP GROUP g bob STREAMS s >", "[[s [[8-0 [a 1]]]]]" },
        .{ "XDEL s 8", "1" },
        .{ "XCLAIM s g alice -5 3 IDLE -1 JUSTID", "[3-0]" },
        .{ "XCLAIM s g alice x 3", "ERR Invalid min-idle-time argument for XCLAIM" },
        .{ "XCLAIM s g alice 0 3 FOO", "ERR Unrecognized XCLAIM option 'FOO'" },
        .{ "XCLAIM s g alice 0 3 IDLE", "ERR Unrecognized XCLAIM option 'IDLE'" },
        .{ "XCLAIM s g alice 0 3 IDLE x", "ERR Invalid IDLE option argument for XCLAIM" },
        .{ "XCLAIM s g alice 0 3 TIME x", "ERR Invalid TIME option argument for XCLAIM" },
        .{
            "XCLAIM s g alice 0 3 RETRYCOUNT x",
            "ERR Invalid RETRYCOUNT option argument for XCLAIM",
        },
        .{ "XCLAIM s g alice 0 3 LASTID x", no_id },
        .{ "XCLAIM s g alice 0 JUSTID", "[]" },
        .{ "XCLAIM s none alice 0 3", "NOGROUP No such key 's' or consumer group 'none'" },
        .{ "XCLAIM none g alice 0 3", "NOGROUP No such key 'none' or consumer group 'g'" },
        .{ "SET text 1", "OK" },
        .{ "XCLAIM text g alice 0 3", wrong_type },
    });
}

test "XAUTOCLAIM goes through all that is pending" {
    try expectAnswers(&.{
        .{ "XADD s 1 a 1", "1-0" },
        .{ "XADD s 2 a 2", "2-0" },
        .{ "XADD s 3 a 3", "3-0" },
        .{ "XADD s 4 a 4", "4-0" },
        .{ "XADD s 5 a 5", "5-0" },
        .{ "XGROUP CREATE s g 0", "OK" },
        .{
            "XREADGROUP GROUP g bob STREAMS s >",
            "[[s [[1-0 [a 1]] [2-0 [a 2]] [3-0 [a 3]] [4-0 [a 4]] [5-0 [a 5]]]]]",
        },
        .{ "XAUTOCLAIM s g alice 0 0 COUNT 2", "[3-0 [[1-0 [a 1]] [2-0 [a 2]]] []]" },
        .{ "XAUTOCLAIM s g alice 0 3 COUNT 2 JUSTID", "[5-0 [3-0 4-0] []]" },
        .{ "XAUTOCLAIM s g alice 0 5 COUNT 2", "[0-0 [[5-0 [a 5]]] []]" },
        .{ "XPENDING s g", "[5 1-0 5-0 [[alice 5]]]" },
        .{ "XAUTOCLAIM s g alice 100000 0", "[0-0 [] []]" },
        .{ "XAUTOCLAIM s g alice 0 0 COUNT 9223372036854775807", "ERR COUNT must be > 0" },
        .{ "XDEL s 2 4", "2" },
        .{ "XAUTOCLAIM s g alice 0 0 COUNT 2 JUSTID", "[3-0 [1-0] [2-0]]" },
        .{ "XAUTOCLAIM s g alice 0 (1 JUSTID", "[0-0 [3-0 5-0] [4-0]]" },
        .{ "XAUTOCLAIM s g alice 0 - JUSTID", "[0-0 [1-0 3-0 5-0] []]" },
        .{ "XAUTOCLAIM s g alice 0 +", "[0-0 [] []]" },
        .{ "XAUTOCLAIM s g alice x 0", "ERR Invalid min-idle-time argument for XAUTOCLAIM" },
        .{ "XAUTOCLAIM s g alice 0 x", no_id },
        .{ "XAUTOCLAIM s g alice 0 0 COUNT 0", "ERR COUNT must be > 0" },
        .{ "XAUTOCLAIM s g alice 0 0 COUNT x", "ERR COUNT must be > 0" },
        .{ "XAUTOCLAIM s g alice 0 0 COUNT", syntax },
        .{ "XAUTOCLAIM s g alice 0 0 FOO", syntax },
        .{ "XAUTOCLAIM s none alice 0 0", "NOGROUP No such key 's' or consumer group 'none'" },
        .{ "XAUTOCLAIM none g alice 0 0", "NOGROUP No such key 'none' or consumer group 'g'" },
        .{ "SET text 1", "OK" },
        .{ "XAUTOCLAIM text g alice 0 0", wrong_type },
    });
}

test "XINFO tells how far a group has got" {
    try expectAnswers(&.{
        .{ "XADD s 1 a 1", "1-0" },
        .{ "XADD s 2 a 2", "2-0" },
        .{ "XADD s 3 a 3", "3-0" },
        .{ "XGROUP CREATE s g 0", "OK" },
        .{ "XGROUP CREATE s late $", "OK" },
        .{
            "XINFO GROUPS s",
            "[[name g consumers 0 pending 0 last-delivered-id 0-0 entries-read nil lag 3] [name " ++
                "late consumers 0 pending 0 last-delivered-id 3-0 entries-read nil lag 0]]",
        },
        .{ "XREADGROUP GROUP g alice COUNT 2 STREAMS s >", "[[s [[1-0 [a 1]] [2-0 [a 2]]]]]" },
        .{
            "XINFO GROUPS s",
            "[[name g consumers 1 pending 2 last-delivered-id 2-0 entries-read 2 lag 1] [name " ++
                "late consumers 0 pending 0 last-delivered-id 3-0 entries-read nil lag 0]]",
        },
        .{ "XACK s g 1", "1" },
        .{ "XDEL s 1", "1" },
        .{ "XREADGROUP GROUP g alice COUNT 1 STREAMS s >", "[[s [[3-0 [a 3]]]]]" },
        .{ "XADD s 4 a 4", "4-0" },
        .{ "XREADGROUP GROUP late bob STREAMS s >", "[[s [[4-0 [a 4]]]]]" },
        .{
            "XINFO GROUPS s",
            "[[name g consumers 1 pending 2 last-delivered-id 3-0 entries-read 3 lag 1] [name " ++
                "late consumers 1 pending 1 last-delivered-id 4-0 entries-read 4 lag 0]]",
        },
        .{
            "XINFO STREAM s",
            "[length 3 radix-tree-keys 1 radix-tree-nodes 2 last-generated-id 4-0 " ++
                "max-deleted-entry-id 1-0 entries-added 4 recorded-first-entry-id 2-0 groups 2 " ++
                "first-entry [2-0 [a 2]] last-entry [4-0 [a 4]]]",
        },
        .{ "XINFO STREAM none", "ERR no such key" },
        .{ "XINFO GROUPS none", "ERR no such key" },
        .{ "XINFO CONSUMERS none g", "ERR no such key" },
        .{ "XINFO CONSUMERS s none", "NOGROUP No such consumer group 'none' for key name 's'" },
        .{ "XINFO CONSUMERS s", "ERR wrong number of arguments for 'xinfo|consumers' command" },
        .{ "XINFO GROUPS s g", "ERR wrong number of arguments for 'xinfo|groups' command" },
        .{ "XINFO GROUPS", "ERR wrong number of arguments for 'xinfo|groups' command" },
        .{
            "XINFO STREAM s FOO",
            "ERR unknown subcommand or wrong number of arguments for 'STREAM'. Try XINFO HELP.",
        },
        .{
            "XINFO STREAM s FULL COUNT",
            "ERR unknown subcommand or wrong number of arguments for 'STREAM'. Try XINFO HELP.",
        },
        .{ "XINFO STREAM s FULL COUNT x", no_integer },
        .{ "XINFO STREAM none FULL COUNT x", "ERR no such key" },
        .{ "XINFO FOO s", "ERR unknown subcommand 'FOO'. Try XINFO HELP." },
        .{ "XINFO", "ERR wrong number of arguments for 'xinfo' command" },
        .{ "SET text 1", "OK" },
        .{ "XINFO STREAM text", wrong_type },
    });
}

// No more cases that Redis 7.0 knows: from here on it is what came later, or what one client alone
// cannot see

test "a message that comes twice is added once" {
    try expectAnswers(&.{
        .{ "XCFGSET s IDMP-DURATION 5", "ERR no such key" },
        .{ "XADD s NOMKSTREAM IDMP p m * a 1", "nil" },
        .{ "XADD s 1 a 1", "1-0" },
        .{ "XADD s IDMP p m 2-0 a 1", syntax },
        .{ "XADD s IDMP p m IDMP p m * a 1", syntax },
        .{ "XADD s IDMP p m IDMPAUTO p * a 1", syntax },
        .{ "XADD s IDMP p m *", "ERR wrong number of arguments for 'xadd' command" },
        .{ "XSETID s 18446744073709551615-1", "OK" },
        .{ "XADD s IDMP p m * a 1", "18446744073709551615-2" },
        .{ "XADD s IDMP p m * a 2", "18446744073709551615-2" },
        .{ "XADD s IDMP q m * a 1", "18446744073709551615-3" },
        .{ "XADD s IDMP p n MAXLEN 2 * a 1", "18446744073709551615-4" },
        // The server makes a name out of all that is in a message, and of where each part ends
        .{ "XADD s IDMPAUTO p * ab c", "18446744073709551615-5" },
        .{ "XADD s IDMPAUTO p * a bc", "18446744073709551615-6" },
        .{ "XADD s IDMPAUTO p * ab c", "18446744073709551615-5" },
        .{
            "XINFO STREAM s",
            "[length 4 radix-tree-keys 1 radix-tree-nodes 2 last-generated-id " ++
                "18446744073709551615-6 max-deleted-entry-id 0-0 entries-added 6 " ++
                "recorded-first-entry-id 18446744073709551615-3 idmp-duration 100 " ++
                "idmp-maxsize 100 pids-tracked 2 iids-tracked 5 iids-added 5 iids-duplicates 2 " ++
                "groups 0 first-entry",
        },
        // The same limits as before change nothing, and others make it forget
        .{ "XCFGSET s IDMP-MAXSIZE 100", "OK" },
        .{ "XADD s IDMP q m * a 1", "18446744073709551615-3" },
        .{ "XCFGSET s IDMP-MAXSIZE 1 IDMP-DURATION 9", "OK" },
        .{ "XADD s IDMP q m * a 1", "18446744073709551615-7" },
        .{ "XADD s IDMP q n * a 1", "18446744073709551615-8" },
        .{ "XADD s IDMP q m * a 1", "18446744073709551615-9" },
        .{ "XCFGSET s", "ERR wrong number of arguments for 'xcfgset' command" },
        .{ "XCFGSET s IDMP-MAXSIZE", syntax },
        .{ "XCFGSET s FOO 1", syntax },
        .{ "XCFGSET s IDMP-MAXSIZE x", no_integer },
        .{ "XCFGSET s IDMP-MAXSIZE 0", "ERR invalid maxsize" },
        .{ "XCFGSET s IDMP-MAXSIZE 10001", "ERR invalid maxsize" },
        .{ "XCFGSET s IDMP-DURATION 0", "ERR invalid duration" },
        .{ "XCFGSET s IDMP-DURATION 86401", "ERR invalid duration" },
        .{ "SET text 1", "OK" },
        .{ "XCFGSET text IDMP-DURATION 1", wrong_type },
    });
}

test "what groups still need can stay, or go with the entry" {
    try expectAnswers(&.{
        .{ "XADD s 1 a 1", "1-0" },
        .{ "XADD s 2 a 1", "2-0" },
        .{ "XADD s 3 a 1", "3-0" },
        .{ "XADD s 4 a 1", "4-0" },
        .{ "XADD s 5 a 1", "5-0" },
        .{ "XDELEX s ACKED IDS 2 1 9", "[2 -1]" },
        .{ "XGROUP CREATE s g 0", "OK" },
        .{ "XREADGROUP GROUP g alice COUNT 4 STREAMS s >", "[" },
        .{ "XACK s g 1 2", "2" },
        // Nobody has read 5 and alice has 3
        .{ "XDELEX s acked IDS 4 1 3 5 1", "[1 2 2 -1]" },
        .{ "XTRIM s MAXLEN 0 ACKED", "1" },
        .{ "XTRIM s MAXLEN 0 ACKED", "0" },
        .{ "XDELEX s IDS 1 3", "[1]" },
        .{ "XPENDING s g - + 9 none", "[]" },
        .{ "XREADGROUP GROUP g alice STREAMS s 0", "[[s [[3-0 nil] [4-0 [a 1]]]]]" },
        .{ "XDELEX s DELREF IDS 1 3", "[-1]" },
        .{ "XTRIM s MINID 5 DELREF", "1" },
        .{ "XPENDING s g", "[0 nil nil nil]" },
        .{ "XRANGE s - +", "[[5-0 [a 1]]]" },
        .{ "XADD s MAXLEN 1 ACKED 6 a 1", "6-0" },
        .{ "XLEN s", "2" },
        .{ "XADD s DELREF MAXLEN 1 7 a 1", "7-0" },
        .{ "XLEN s", "1" },
        .{ "XADD t 1 a 1", "1-0" },
        .{ "XTRIM t MAXLEN 0 ACKED", "1" },
        .{ "XTRIM t MAXLEN 0 ACKED KEEPREF", syntax },
        .{ "XDELEX none IDS 2 1 2", "[-1 -1]" },
        .{ "XDELEX s KEEPREF ACKED IDS 1 1", syntax },
        .{ "XDELEX s IDS 0 1", "ERR Number of IDs must be a positive integer" },
        .{ "XDELEX s IDS x 1", "ERR Number of IDs must be a positive integer" },
        .{
            "XDELEX s IDS 2 1",
            "ERR The `numids` parameter must match the number of arguments",
        },
        .{ "XDELEX s IDS 1 1 2", syntax },
        .{ "XDELEX s IDS 1 x", no_id },
        .{ "XDELEX s FOO IDS 1", syntax },
        .{ "SET text 1", "OK" },
        .{ "XDELEX text IDS 1 1", wrong_type },
    });
}

test "XACKDEL deletes what its group is done with" {
    try expectAnswers(&.{
        .{ "XADD s 1 a 1", "1-0" },
        .{ "XADD s 2 a 1", "2-0" },
        .{ "XADD s 3 a 1", "3-0" },
        .{ "XADD s 4 a 1", "4-0" },
        .{ "XGROUP CREATE s g 0", "OK" },
        .{ "XGROUP CREATE s h 0", "OK" },
        .{ "XREADGROUP GROUP g alice COUNT 3 STREAMS s >", "[" },
        .{ "XREADGROUP GROUP h bob COUNT 3 STREAMS s >", "[" },
        // Nobody of the group has 4 yet, so it stays
        .{ "XACKDEL s g IDS 3 1 4 9", "[1 -1 -1]" },
        .{ "XPENDING s h", "[3 1-0 3-0 [[bob 3]]]" },
        .{ "XACKDEL s g ACKED IDS 1 2", "[2]" },
        .{ "XACKDEL s h ACKED IDS 1 2", "[1]" },
        .{ "XACKDEL s g DELREF IDS 1 3", "[1]" },
        .{ "XPENDING s h", "[1 1-0 1-0 [[bob 1]]]" },
        .{ "XACKDEL s h IDS 1 1", "[-1]" },
        .{ "XPENDING s h", "[0 nil nil nil]" },
        .{ "XRANGE s - +", "[[4-0 [a 1]]]" },
        .{ "XACKDEL s none IDS 1 4", "[-1]" },
        .{ "XACKDEL none g IDS 1 4", "[-1]" },
        .{ "XACKDEL s g IDS", "ERR wrong number of arguments for 'xackdel' command" },
        .{ "SET text 1", "OK" },
        .{ "XACKDEL text g IDS 1 1", wrong_type },
    });
}

test "XREAD can start at the last entry" {
    try expectAnswers(&.{
        .{ "XREAD STREAMS s +", "nil" },
        .{ "XADD s 1 a 1", "1-0" },
        .{ "XADD s 2 a 2", "2-0" },
        .{ "XREAD COUNT 5 STREAMS s +", "[[s [[2-0 [a 2]]]]]" },
        .{ "XDEL s 2", "1" },
        .{ "XREAD STREAMS s +", "[[s [[1-0 [a 1]]]]]" },
        .{ "XDEL s 1", "1" },
        .{ "XREAD STREAMS s +", "nil" },
    });
}

test "a group knows how many entries wait, whatever has been deleted" {
    try expectAnswers(&.{
        .{ "XADD s 1 a 1", "1-0" },
        .{ "XADD s 2 a 1", "2-0" },
        .{ "XADD s 3 a 1", "3-0" },
        .{ "XADD s 4 a 1", "4-0" },
        .{ "XGROUP CREATE s g 0", "OK" },
        .{ "XREADGROUP GROUP g alice COUNT 1 STREAMS s >", "[[s [[1-0 [a 1]]]]]" },
        // Redis says that it does not know, and after the next entry one too few
        .{ "XDEL s 2", "1" },
        .{
            "XINFO GROUPS s",
            "[[name g consumers 1 pending 1 last-delivered-id 1-0 entries-read 1 lag 2]]",
        },
        .{ "XREADGROUP GROUP g alice COUNT 1 STREAMS s >", "[[s [[3-0 [a 1]]]]]" },
        .{
            "XINFO GROUPS s",
            "[[name g consumers 1 pending 2 last-delivered-id 3-0 entries-read 3 lag 1]]",
        },
        .{ "XGROUP CREATECONSUMER s g bob", "1" },
        .{ "XINFO CONSUMERS s g", "[[name alice pending 2 idle " },
        .{ "XGROUP DELCONSUMER s g alice", "2" },
        .{
            "XINFO STREAM s FULL",
            "[length 3 radix-tree-keys 1 radix-tree-nodes 2 last-generated-id 4-0 " ++
                "max-deleted-entry-id 2-0 entries-added 4 recorded-first-entry-id 1-0 entries " ++
                "[[1-0 [a 1]] [3-0 [a 1]] [4-0 [a 1]]] groups [[name g last-delivered-id 3-0 " ++
                "entries-read 3 lag 1 pel-count 0 pending [] consumers [[name bob seen-time ",
        },
        .{
            "XINFO STREAM s FULL COUNT 1",
            "[length 3 radix-tree-keys 1 radix-tree-nodes 2 last-generated-id 4-0 " ++
                "max-deleted-entry-id 2-0 entries-added 4 recorded-first-entry-id 1-0 entries " ++
                "[[1-0 [a 1]]] groups",
        },
        .{ "OBJECT ENCODING s", "stream" },
    });
}

/// Until so many clients wait, or longer than any of them should take.
fn waitForClients(client: std.Io.net.Stream, count: usize) !void {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    var buffer: [32]u8 = undefined;
    const line = try std.fmt.bufPrint(&buffer, "blocked_clients:{d}\r\n", .{count});
    for (0..1000) |_| {
        const reply = try stored_data.send(client, arena_state.allocator(), "INFO clients");
        if (std.mem.find(u8, reply.bulk_string, line) != null) return;
        try testing.io.sleep(.fromMilliseconds(5), .awake);
    }
    return error.NobodyWaits;
}

fn sendLine(client: std.Io.net.Stream, line: []const u8) !void {
    try running_server.write_all(client, line);
    try running_server.write_all(client, "\r\n");
}

test "readers wait for an entry, and each one of a group gets another" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    var readers: [3]std.Io.net.Stream = undefined;
    for (&readers) |*reader| reader.* = try running.connect();
    defer for (readers) |reader| reader.close(testing.io);
    try answers.expect(client, &.{.{ "XGROUP CREATE s g $ MKSTREAM", "OK" }});

    try sendLine(readers[0], "XREADGROUP GROUP g alice COUNT 1 BLOCK 0 STREAMS s >");
    try waitForClients(client, 1);
    try sendLine(readers[1], "XREADGROUP GROUP g bob COUNT 1 BLOCK 0 STREAMS s >");
    try waitForClients(client, 2);
    try sendLine(readers[2], "XREAD BLOCK 0 STREAMS s $");
    try waitForClients(client, 3);
    try answers.expect(client, &.{.{ "XADD s 1 a 1", "1-0" }});
    const first = "*1\r\n*2\r\n$1\r\ns\r\n*1\r\n*2\r\n$3\r\n1-0\r\n*2\r\n$1\r\na\r\n$1\r\n1\r\n";
    try running_server.expect_reply(readers[0], first);
    try running_server.expect_reply(readers[2], first);
    try waitForClients(client, 1);
    try answers.expect(client, &.{.{ "XADD s 2 a 2", "2-0" }});
    const second = "*1\r\n*2\r\n$1\r\ns\r\n*1\r\n*2\r\n$3\r\n2-0\r\n*2\r\n$1\r\na\r\n$1\r\n2\r\n";
    try running_server.expect_reply(readers[1], second);
    try answers.expect(client, &.{.{ "XPENDING s g", "[2 1-0 2-0 [[alice 1] [bob 1]]]" }});

    // Without the group there is nothing to wait for. Who reads without one goes on waiting
    try sendLine(readers[0], "XREADGROUP GROUP g alice BLOCK 0 STREAMS s >");
    try waitForClients(client, 1);
    try sendLine(readers[1], "XREAD BLOCK 0 STREAMS s $");
    try waitForClients(client, 2);
    try answers.expect(client, &.{.{ "XGROUP DESTROY s g", "1" }});
    const no_group = "-NOGROUP No such key 's' or consumer group 'g' in XREADGROUP with GROUP " ++
        "option\r\n";
    try running_server.expect_reply(readers[0], no_group);
    // The same when the stream expires, though nobody asks for it
    try answers.expect(client, &.{.{ "XGROUP CREATE s g $", "OK" }});
    try sendLine(readers[0], "XREADGROUP GROUP g alice BLOCK 0 STREAMS s >");
    try waitForClients(client, 2);
    try answers.expect(client, &.{.{ "PEXPIRE s 20", "1" }});
    try running_server.expect_reply(readers[0], no_group);
    try answers.expect(client, &.{ .{ "SET s text", "OK" }, .{ "DEL s", "1" } });
    try answers.expect(client, &.{.{ "XADD s 3 a 1", "3-0" }});
    const third = "*1\r\n*2\r\n$1\r\ns\r\n*1\r\n*2\r\n$3\r\n3-0\r\n*2\r\n$1\r\na\r\n$1\r\n1\r\n";
    try running_server.expect_reply(readers[1], third);
}

test "in RESP3 the streams are a map, and the fields of an entry an array" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try running_server.speak_resp3(client);
    try running_server.run_unread(client, "XADD s 1 a 1");
    try running_server.run_unread(client, "XGROUP CREATE s g 0");
    const entries = "*1\r\n*2\r\n$3\r\n1-0\r\n*2\r\n$1\r\na\r\n$1\r\n1\r\n";
    for ([_][2][]const u8{
        .{ "XRANGE s - +", entries },
        .{ "XREAD STREAMS s 0", "%1\r\n$1\r\ns\r\n" ++ entries },
        .{ "XREAD STREAMS s 1", "_\r\n" },
        .{ "XREADGROUP GROUP g c STREAMS s >", "%1\r\n$1\r\ns\r\n" ++ entries },
        .{ "XCLAIM s g c 0 1", entries },
        .{ "XINFO GROUPS s", "*1\r\n%6\r\n$4\r\nname\r\n" },
    }) |case| {
        try sendLine(client, case[0]);
        try running_server.expect_reply(client, case[1]);
        try running_server.run_unread(client, "PING");
    }
}
