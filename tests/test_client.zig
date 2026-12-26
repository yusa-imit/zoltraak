//! CLIENT, client side caching included, compared with redis-server 7.0.15.

const std = @import("std");
const testing = std.testing;
const running_server = @import("running_server.zig");

const Io = std.Io;
const Running = running_server.Running;

test "who has read a key hears once when it changes" {
    try expectAnswers(
        \\1 CLIENT TRACKING on
        \\> OK
        \\1 CLIENT TRACKINGINFO
        \\> [flags [on] redirect 0 prefixes []]
        \\1 CLIENT GETREDIR
        \\> 0
        \\1 GET a
        \\> nil
        \\2 SET a 1
        \\> OK
        \\1 recv
        \\> nothing
        \\1 HELLO 3
        \\> [server ...
        \\1 GET a
        \\> 1
        \\2 SET a 1
        \\> OK
        \\1 recv
        \\> [invalidate [a]]
        \\2 SET a 2
        \\> OK
        \\1 recv
        \\> nothing
        \\1 MGET a b c
        \\> [2 nil nil]
        \\2 MSET a 1 c 3 d 4
        \\> OK
        \\1 recv
        \\> [invalidate [a]] [invalidate [c]]
        \\1 GET a
        \\> 1
        \\1 SET a 5
        \\> OK
        \\1 recv
        \\> [invalidate [a]]
        \\1 CLIENT TRACKING on NOLOOP
        \\> OK
        \\1 GET a
        \\> 5
        \\1 SET a 5
        \\> OK
        \\1 recv
        \\> nothing
        \\1 GET a
        \\> 5
        // Redis says nothing here, and tells what a script has changed only with BCAST
        \\1 EVAL return^redis.call('SET',KEYS[1],5) 1 a
        \\> OK
        \\1 recv
        \\> [invalidate [a]]
        \\1 GET a
        \\> 5
        \\2 PEXPIRE a 60
        \\> 1
        \\1 recv
        \\> [invalidate [a]]
        \\1 GET a
        \\> 5
        \\1 sleep 0.1
        \\> slept
        \\2 EXISTS a
        \\> 0
        \\1 recv
        \\> [invalidate [a]]
        \\1 GET n
        \\> nil
        \\2 FLUSHALL
        \\> OK
        \\1 recv
        \\> [invalidate nil]
        \\1 GET n
        \\> nil
        \\1 FLUSHDB
        \\> OK
        \\1 recv
        \\> [invalidate nil]
        \\2 FLUSHALL
        \\> OK
        \\1 recv
        \\> [invalidate nil]
        \\1 CLIENT TRACKING off
        \\> OK
        \\1 CLIENT TRACKINGINFO
        \\> [flags [off] redirect -1 prefixes []]
        \\1 GET a
        \\> nil
        \\2 SET a 1
        \\> OK
        \\1 recv
        \\> nothing
    );
}

test "with BCAST a client hears of every key with its prefixes" {
    try expectAnswers(
        \\1 HELLO 3
        \\> [server ...
        \\1 CLIENT TRACKING on BCAST PREFIX a PREFIX b
        \\> OK
        \\1 CLIENT TRACKINGINFO
        \\> [flags [on bcast] redirect 0 prefixes [a b]]
        \\2 SET a1 1
        \\> OK
        \\1 recv
        \\> [invalidate [a1]]
        \\2 SET c 1
        \\> OK
        \\1 recv
        \\> nothing
        \\2 MSET a1 1 b1 1 c1 1 a2 2
        \\> OK
        \\1 recv
        \\> [invalidate [a1 a2]] [invalidate [b1]]
        \\1 SET a3 1
        \\> OK
        \\1 recv
        \\> [invalidate [a3]]
        \\2 MULTI
        \\> OK
        \\2 SET a1 1
        \\> QUEUED
        \\2 SET a1 2
        \\> QUEUED
        \\2 DEL b1
        \\> QUEUED
        \\2 EXEC
        \\> [OK OK 1]
        \\1 recv
        \\> [invalidate [a1]] [invalidate [b1]]
        \\2 DEL nokey a
        \\> 0
        \\1 recv
        \\> nothing
        \\1 CLIENT TRACKING on BCAST PREFIX c
        \\> OK
        \\1 CLIENT TRACKINGINFO
        \\> [flags [on bcast] redirect 0 prefixes [a b c]]
        \\2 MSET a1 1 c1 1
        \\> OK
        \\1 recv
        \\> [invalidate [a1]] [invalidate [c1]]
        \\1 CLIENT TRACKING on BCAST PREFIX ab
        \\> ERR Prefix 'ab' overlaps with an existing prefix 'a'. Prefixes for a single clie ...
        \\1 CLIENT TRACKING on BCAST PREFIX x PREFIX xy
        \\> ERR Prefix 'x' overlaps with another provided prefix 'xy'. Prefixes for a single ...
        \\1 CLIENT TRACKING on BCAST
        \\> OK
        \\1 CLIENT TRACKING on
        \\> ERR You can't switch BCAST mode on/off before disabling tracking for this client ...
        \\1 CLIENT TRACKING on BCAST NOLOOP PREFIX d
        \\> ERR Prefix 'd' overlaps with an existing prefix ''. Prefixes for a single client ...
        \\1 CLIENT TRACKINGINFO
        \\> [flags [on bcast] redirect 0 prefixes [ a b c]]
        \\1 MSET a1 1 a2 2
        \\> OK
        \\1 recv
        \\> [invalidate [a1 a2]] [invalidate [a1 a2]]
        \\2 EVAL redis.call('SET','a1',1);redis.call('SET','a9',1);return^redis.call('SET','c9',1) 0
        \\> OK
        \\1 recv
        \\> [invalidate [a1 a9 c9]] [invalidate [a1 a9]] [invalidate [c9]]
        \\2 FLUSHALL
        \\> OK
        \\1 recv
        \\> [invalidate nil]
        \\1 CLIENT TRACKING off
        \\> OK
        \\1 CLIENT TRACKING on BCAST
        \\> OK
        \\1 CLIENT TRACKINGINFO
        \\> [flags [on bcast] redirect 0 prefixes []]
        \\2 SET zz 1
        \\> OK
        \\1 recv
        \\> [invalidate [zz]]
        \\2 PEXPIRE zz 30
        \\> 1
        \\1 recv
        \\> [invalidate [zz]]
        \\1 sleep 0.1
        \\> slept
        \\2 GET zz
        \\> nil
        \\1 recv
        \\> [invalidate [zz]]
        \\3 HELLO 3
        \\> [server ...
        \\3 CLIENT TRACKING on BCAST NOLOOP
        \\> OK
        \\3 SET q 1
        \\> OK
        \\3 recv
        \\> nothing
        \\1 recv
        \\> [invalidate [q]]
        \\2 SET q 1
        \\> OK
        \\3 recv
        \\> [invalidate [q]]
        \\1 recv
        \\> [invalidate [q]]
    );
}

test "OPTIN and OPTOUT say what is remembered, and CACHING makes an exception" {
    try expectAnswers(
        \\1 HELLO 3
        \\> [server ...
        \\1 CLIENT TRACKING on OPTIN
        \\> OK
        \\1 CLIENT TRACKINGINFO
        \\> [flags [on optin] redirect 0 prefixes []]
        \\1 GET a
        \\> nil
        \\2 SET a 1
        \\> OK
        \\1 recv
        \\> nothing
        \\1 CLIENT CACHING yes
        \\> OK
        \\1 CLIENT TRACKINGINFO
        \\> [flags [on optin caching-yes] redirect 0 prefixes []]
        \\1 GET a
        \\> 1
        \\1 GET b
        \\> nil
        \\2 MSET a 1 b 1
        \\> OK
        \\1 recv
        \\> [invalidate [a]]
        \\1 CLIENT CACHING yes
        \\> OK
        \\1 MULTI
        \\> OK
        \\1 GET a
        \\> QUEUED
        \\1 GET b
        \\> QUEUED
        \\1 EXEC
        \\> [1 1]
        \\2 MSET a 1 b 1
        \\> OK
        \\1 recv
        \\> [invalidate [a]] [invalidate [b]]
        \\1 CLIENT CACHING no
        \\> ERR CLIENT CACHING NO is only valid when tracking is enabled in OPTOUT mode.
        \\1 CLIENT CACHING maybe
        \\> ERR syntax error
        \\1 CLIENT TRACKING on OPTOUT
        \\> ERR You can't switch OPTIN/OPTOUT mode before disabling tracking for this client ...
        \\1 CLIENT TRACKING off
        \\> OK
        \\1 CLIENT CACHING yes
        \\> ERR CLIENT CACHING can be called only when the client is in tracking mode with O ...
        \\1 CLIENT TRACKING on OPTOUT
        \\> OK
        \\1 CLIENT TRACKINGINFO
        \\> [flags [on optout] redirect 0 prefixes []]
        \\1 CLIENT CACHING no
        \\> OK
        \\1 CLIENT TRACKINGINFO
        \\> [flags [on optout caching-no] redirect 0 prefixes []]
        \\1 GET a
        \\> 1
        \\1 GET b
        \\> 1
        \\2 MSET a 1 b 1
        \\> OK
        \\1 recv
        \\> [invalidate [b]]
        \\1 CLIENT CACHING yes
        \\> ERR CLIENT CACHING YES is only valid when tracking is enabled in OPTIN mode.
    );
}

test "options of CLIENT TRACKING that do not fit together" {
    try expectAnswers(
        \\2 PING
        \\> PONG
        \\1 CLIENT TRACKING on OPTOUT
        \\> OK
        \\1 CLIENT TRACKING on OPTIN OPTOUT
        \\> ERR You can't specify both OPTIN mode and OPTOUT mode
        \\1 CLIENT TRACKING on BCAST OPTIN
        \\> ERR You can't switch BCAST mode on/off before disabling tracking for this client ...
        \\1 CLIENT TRACKING off
        \\> OK
        \\1 CLIENT TRACKING on BCAST OPTIN
        \\> ERR OPTIN and OPTOUT are not compatible with BCAST
        \\1 CLIENT TRACKING on PREFIX a
        \\> ERR PREFIX option requires BCAST mode to be enabled
        \\1 CLIENT TRACKING maybe
        \\> ERR syntax error
        \\1 CLIENT TRACKING on nope
        \\> ERR syntax error
        \\1 CLIENT TRACKING on PREFIX
        \\> ERR syntax error
        \\1 CLIENT TRACKING on REDIRECT 999999
        \\> ERR The client ID you want redirect to does not exist
        \\1 CLIENT TRACKING on REDIRECT x
        \\> ERR value is not an integer or out of range
        \\1 CLIENT TRACKING on REDIRECT ID2 REDIRECT ID2
        \\> ERR A client can only redirect to a single other client
        \\1 CLIENT TRACKING on REDIRECT 0
        \\> ERR The client ID you want redirect to does not exist
        \\1 CLIENT TRACKING on REDIRECT -1
        \\> ERR The client ID you want redirect to does not exist
        \\1 CLIENT TRACKING
        \\> ERR wrong number of arguments for 'client|tracking' command
        \\1 CLIENT CACHING
        \\> ERR wrong number of arguments for 'client|caching' command
        \\1 CLIENT TRACKINGINFO x
        \\> ERR wrong number of arguments for 'client|trackinginfo' command
        \\1 CLIENT GETREDIR x
        \\> ERR wrong number of arguments for 'client|getredir' command
    );
}

test "REDIRECT tells another client" {
    try expectAnswers(
        \\2 SUBSCRIBE __redis__:invalidate
        \\> [subscribe __redis__:invalidate 1]
        \\2 recv
        \\> nothing
        \\1 CLIENT TRACKING on REDIRECT ID2
        \\> OK
        \\1 CLIENT TRACKINGINFO
        \\> [flags [on] redirect ID2 prefixes []]
        \\1 CLIENT GETREDIR
        \\> ID2
        \\1 GET a
        \\> nil
        \\3 SET a 1
        \\> OK
        \\2 recv
        \\> [message __redis__:invalidate [a]]
        \\3 SET a 2
        \\> OK
        \\2 recv
        \\> nothing
        \\1 GET a
        \\> 2
        \\1 SET a 3
        \\> OK
        \\2 recv
        \\> [message __redis__:invalidate [a]]
        \\1 recv
        \\> nothing
        \\3 FLUSHALL
        \\> OK
        \\2 recv
        \\> [message __redis__:invalidate nil]
        \\2 UNSUBSCRIBE
        \\> [unsubscribe __redis__:invalidate 0]
        \\1 GET a
        \\> nil
        \\3 SET a 1
        \\> OK
        \\2 recv
        \\> nothing
        \\2 HELLO 3
        \\> [server ...
        \\1 GET a
        \\> 1
        \\3 SET a 1
        \\> OK
        \\2 recv
        \\> [invalidate [a]]
        \\2 QUIT
        \\> OK
        \\1 HELLO 3
        \\> [server ...
        \\1 GET a
        \\> 1
        \\3 SET a 1
        \\> OK
        \\1 recv
        \\> [tracking-redir-broken ID2]
        \\1 CLIENT TRACKINGINFO
        \\> [flags [on broken_redirect] redirect ID2 prefixes []]
        \\1 CLIENT GETREDIR
        \\> ID2
        \\1 GET a
        \\> 1
        \\3 SET a 1
        \\> OK
        \\1 recv
        \\> [tracking-redir-broken ID2]
        \\1 RESET
        \\> RESET
        \\1 CLIENT TRACKINGINFO
        \\> [flags [off] redirect -1 prefixes []]
        \\1 CLIENT GETREDIR
        \\> -1
    );
}

test "reading is what counts, wherever a command does it" {
    try expectAnswers(
        \\1 HELLO 3
        \\> [server ...
        \\1 CLIENT TRACKING on
        \\> OK
        \\2 MSET a 1 b 2 c 3
        \\> OK
        \\2 SADD s 1 2
        \\> 2
        \\1 EVAL return^redis.call('GET',KEYS[1]) 1 a
        \\> 1
        \\2 SET a 1
        \\> OK
        \\1 recv
        \\> [invalidate [a]]
        \\1 EVAL_RO return^redis.call('GET',KEYS[1]) 1 a
        \\> 1
        \\2 SET a 1
        \\> OK
        \\1 recv
        \\> [invalidate [a]]
        \\1 MULTI
        \\> OK
        \\1 GET a
        \\> QUEUED
        \\1 GET b
        \\> QUEUED
        \\1 EXEC
        \\> [1 2]
        \\2 SET b 1
        \\> OK
        \\1 recv
        \\> [invalidate [b]]
        \\2 DEL a
        \\> 1
        \\1 recv
        \\> [invalidate [a]]
        \\1 SMEMBERS s
        \\> [1 2]
        \\1 KEYS s
        \\> [s]
        \\2 SADD s 1
        \\> 0
        \\1 recv
        \\> nothing
        \\2 SADD s 9
        \\> 1
        \\1 recv
        \\> [invalidate [s]]
        \\1 GET nokey
        \\> nil
        \\2 SET nokey 1
        \\> OK
        \\1 recv
        \\> [invalidate [nokey]]
        \\1 SET c 5
        \\> OK
        \\2 SET c 6
        \\> OK
        \\1 recv
        \\> nothing
        \\1 GETDEL c
        \\> 6
        \\2 SET c 6
        \\> OK
        \\1 recv
        \\> nothing
        \\1 EXISTS c
        \\> 1
        \\2 EXPIRE c 100
        \\> 1
        \\1 recv
        \\> [invalidate [c]]
        \\1 TTL c
        \\> 100
        \\2 PERSIST c
        \\> 1
        \\1 recv
        \\> [invalidate [c]]
        \\1 DBSIZE
        \\> 4
        \\1 SORT s
        \\> [1 2 9]
        \\2 SREM s 1 2 9
        \\> 3
        \\1 recv
        \\> nothing
        \\1 GET c
        \\> 6
        \\1 SELECT 1
        \\> OK
        \\2 SET c 1
        \\> OK
        \\1 recv
        \\> [invalidate [c]]
        \\1 GET c
        \\> nil
        \\2 SWAPDB 0 1
        \\> OK
        \\1 recv
        \\> nothing
        \\1 GET a1
        \\> nil
        \\2 COPY c a1
        \\> 0
        \\1 recv
        \\> nothing
        \\2 RENAME a1 a2
        \\> ERR no such key
        \\1 recv
        \\> nothing
        \\1 MGET x y z
        \\> [nil nil nil]
        \\1 CLIENT TRACKING off
        \\> OK
        \\2 MSET x 1 y 1
        \\> OK
        \\1 recv
        \\> nothing
        // What a client has read before it starts anew is forgotten if nobody else tracks keys
        \\1 CLIENT TRACKING on
        \\> OK
        \\2 MSET x 1 z 1
        \\> OK
        \\1 recv
        \\> nothing
        \\1 GET b
        \\> 1
        \\2 MULTI
        \\> OK
        \\2 SET b 1
        \\> QUEUED
        \\2 SET b 2
        \\> QUEUED
        \\2 EXEC
        \\> [OK OK]
        \\1 recv
        \\> [invalidate [b]]
        \\1 GET b
        \\> 1
        \\1 MULTI
        \\> OK
        \\1 SET b 3
        \\> QUEUED
        \\1 GET b
        \\> QUEUED
        \\1 EXEC
        \\> [OK 3]
        \\1 recv
        \\> [invalidate [b]]
    );
}

test "CLIENT tells about clients and ends them" {
    try expectAnswers(
        \\1 CLIENT ID
        \\> ID1
        \\1 CLIENT ID x
        \\> ERR wrong number of arguments for 'client|id' command
        \\1 CLIENT GETNAME
        \\> nil
        \\1 CLIENT SETNAME me
        \\> OK
        \\1 CLIENT GETNAME
        \\> me
        \\1 CLIENT SETNAME a^b
        \\> ERR Client names cannot contain spaces, newlines or special characters.
        \\1 CLIENT GETNAME
        \\> me
        \\1 CLIENT SETNAME ''
        \\> OK
        \\1 CLIENT GETNAME
        \\> nil
        \\1 CLIENT SETNAME
        \\> ERR wrong number of arguments for 'client|setname' command
        \\1 CLIENT nope
        \\> ERR unknown subcommand 'nope'. Try CLIENT HELP.
        \\1 CLIENT INFO x
        \\> ERR wrong number of arguments for 'client|info' command
        \\1 CLIENT LIST TYPE nope
        \\> ERR Unknown client type 'nope'
        \\1 CLIENT LIST TYPE
        \\> ERR syntax error
        \\1 CLIENT LIST ID
        \\> ERR syntax error
        \\1 CLIENT LIST ID x
        \\> ERR Invalid client ID
        \\1 CLIENT LIST ID 0
        \\> 
        \\1 CLIENT LIST ID 999999
        \\> 
        \\1 CLIENT LIST nope 1
        \\> ERR syntax error
        \\1 CLIENT LIST ID ID1
        \\> id= ...
        \\1 CLIENT LIST TYPE normal
        \\> id= ...
        \\1 CLIENT LIST TYPE master
        \\> 
        \\1 CLIENT LIST TYPE replica
        \\> 
        \\1 CLIENT LIST TYPE pubsub
        \\> 
        \\1 CLIENT NO-EVICT on
        \\> OK
        \\1 CLIENT NO-EVICT off
        \\> OK
        \\1 CLIENT NO-EVICT x
        \\> ERR syntax error
        \\1 CLIENT NO-EVICT
        \\> ERR wrong number of arguments for 'client|no-evict' command
        \\1 CLIENT UNBLOCK ID2
        \\> 0
        \\1 CLIENT UNBLOCK x
        \\> ERR value is not an integer or out of range
        \\1 CLIENT UNBLOCK 99999
        \\> 0
        \\1 CLIENT UNBLOCK ID1 nope
        \\> ERR CLIENT UNBLOCK reason should be TIMEOUT or ERROR
        \\2 CLIENT ID
        \\> ID2
        \\1 CLIENT UNBLOCK ID2
        \\> 0
        \\1 CLIENT PAUSE
        \\> ERR wrong number of arguments for 'client|pause' command
        \\1 CLIENT PAUSE x
        \\> ERR timeout is not an integer or out of range
        \\1 CLIENT PAUSE -1
        \\> ERR timeout is negative
        \\1 CLIENT PAUSE 1 nope
        \\> ERR CLIENT PAUSE mode must be WRITE or ALL
        \\1 CLIENT PAUSE 1 WRITE x
        \\> ERR unknown subcommand or wrong number of arguments for 'PAUSE'. Try CLIENT HELP.
        \\1 CLIENT UNPAUSE x
        \\> ERR wrong number of arguments for 'client|unpause' command
        \\1 CLIENT UNPAUSE
        \\> OK
        \\1 CLIENT KILL
        \\> ERR wrong number of arguments for 'client|kill' command
        \\1 CLIENT KILL 1.2.3.4:5
        \\> ERR No such client
        \\1 CLIENT KILL ID
        \\> ERR No such client
        \\1 CLIENT KILL ID x
        \\> ERR client-id should be greater than 0
        \\1 CLIENT KILL ID 0
        \\> ERR client-id should be greater than 0
        \\1 CLIENT KILL ID 99999
        \\> 0
        \\1 CLIENT KILL TYPE nope
        \\> ERR Unknown client type 'nope'
        \\1 CLIENT KILL TYPE master
        \\> 0
        \\1 CLIENT KILL USER nobody
        \\> ERR No such user 'nobody'
        \\1 CLIENT KILL USER default SKIPME nope
        \\> ERR syntax error
        \\1 CLIENT KILL ADDR 1.2.3.4:5
        \\> 0
        \\1 CLIENT KILL LADDR 1.2.3.4:5
        \\> 0
        \\1 CLIENT KILL nope 1
        \\> ERR syntax error
        \\1 CLIENT KILL ID 1 ID
        \\> ERR syntax error
        // Redis 7.0 does not know MAXAGE
        \\1 CLIENT KILL MAXAGE 100
        \\> 0
        \\1 CLIENT KILL MAXAGE 0
        \\> ERR maxage should be greater than 0
        \\1 CLIENT KILL ID ID2
        \\> 1
        \\2 closed
        \\> closed
        \\2 PING
        \\> PONG
        // Whoever has been ended is gone at once
        \\1 MULTI
        \\> OK
        \\1 CLIENT KILL ID ID2
        \\> QUEUED
        \\1 CLIENT KILL ID ID2
        \\> QUEUED
        \\1 CLIENT LIST ID ID2
        \\> QUEUED
        \\1 EXEC
        \\> [1 0 ]
        \\2 closed
        \\> closed
        \\2 PING
        \\> PONG
        \\1 CLIENT KILL TYPE normal
        \\> 1
        \\2 closed
        \\> closed
        \\1 PING
        \\> PONG
        \\1 CLIENT KILL TYPE normal SKIPME no
        \\> 1
        \\1 closed
        \\> closed
    );
}

test "a client without replies" {
    try expectAnswers(
        \\1 CLIENT REPLY nope
        \\> ERR syntax error
        \\1 CLIENT REPLY
        \\> ERR wrong number of arguments for 'client|reply' command
        \\1 CLIENT REPLY on x
        \\> ERR wrong number of arguments for 'client|reply' command
        \\1 CLIENT REPLY ON
        \\> OK
        \\1 send CLIENT REPLY SKIP
        \\> sent
        \\1 send SET a 1
        \\> sent
        \\1 GET a
        \\> 1
        \\1 send CLIENT REPLY OFF
        \\> sent
        \\1 send SET a 2
        \\> sent
        \\1 send CLIENT REPLY SKIP
        \\> sent
        \\1 send CLIENT REPLY nope
        \\> sent
        \\1 CLIENT REPLY ON
        \\> OK
        \\1 GET a
        \\> 2
        \\1 send CLIENT REPLY OFF
        \\> sent
        \\1 RESET
        \\> RESET
        \\1 send CLIENT REPLY SKIP
        \\> sent
        \\1 send CLIENT REPLY SKIP
        \\> sent
        \\1 send GET a
        \\> sent
        \\1 GET a
        \\> 2
        // What others cause still arrives, and so does what tells to what the client listens
        \\1 HELLO 3
        \\> [server ...
        \\1 CLIENT TRACKING on
        \\> OK
        \\1 GET a
        \\> 2
        \\1 send CLIENT REPLY OFF
        \\> sent
        \\1 send GET a
        \\> sent
        \\1 SUBSCRIBE c
        \\> [subscribe c 1]
        \\2 PUBLISH c 1
        \\> 1
        \\2 SET a 3
        \\> OK
        \\1 CLIENT REPLY ON
        \\> [message c 1]
        \\1 recv
        \\> [invalidate [a]] OK
        \\1 CLIENT TRACKING off
        \\> OK
        \\1 EVAL return^redis.call('CLIENT','REPLY','OFF') 0
        \\> ERR This Redis command is not allowed from script script: 363f4f7a8b19200001e0a9 ...
        // A transaction gives no reply either if replies are off at its end. Redis sends half of one
        \\1 MULTI
        \\> OK
        \\1 CLIENT REPLY OFF
        \\> QUEUED
        \\1 GET a
        \\> QUEUED
        \\1 send EXEC
        \\> sent
        \\1 CLIENT REPLY ON
        \\> OK
        \\1 GET a
        \\> 3
    );
}

test "CLIENT PAUSE holds back what writes, or everything" {
    try expectAnswers(
        \\1 SET a 1
        \\> OK
        \\1 CLIENT PAUSE 60000 WRITE
        \\> OK
        \\2 GET a
        \\> 1
        \\2 send SET a 2
        \\> sent
        \\3 send EVAL return^redis.call('SET','b',2) 0
        \\> sent
        \\4 send PUBLISH c 1
        \\> sent
        \\5 send PFCOUNT x
        \\> sent
        \\6 EVAL_RO return^redis.call('GET','a') 1 a
        \\> 1
        \\6 sleep 0.05
        \\> slept
        \\6 MGET a b
        \\> [1 nil]
        // The longer pause counts, and the one that holds back more
        \\6 CLIENT PAUSE 1 WRITE
        \\> OK
        \\6 MGET a b
        \\> [1 nil]
        \\6 CLIENT UNPAUSE
        \\> OK
        \\2 recv
        \\> OK
        \\3 recv
        \\> OK
        \\4 recv
        \\> 0
        \\5 recv
        \\> 0
        \\6 MGET a b
        \\> [2 2]
        // A transaction waits if anything in it writes
        \\1 MULTI
        \\> OK
        \\1 SET a 3
        \\> QUEUED
        \\2 MULTI
        \\> OK
        \\2 GET a
        \\> QUEUED
        \\3 CLIENT PAUSE 60000 WRITE
        \\> OK
        \\2 EXEC
        \\> [2]
        \\1 send EXEC
        \\> sent
        \\4 GET a
        \\> 2
        \\3 CLIENT UNPAUSE
        \\> OK
        \\1 recv
        \\> [OK]
        \\4 GET a
        \\> 3
        \\3 CLIENT PAUSE 60 WRITE
        \\> OK
        \\1 SET a 4
        \\> OK
        \\3 CLIENT PAUSE 60 ALL
        \\> OK
        \\1 GET a
        \\> 4
        // What has expired is gone for whoever reads it, though nobody may say so before the pause ends
        \\4 HELLO 3
        \\> [server ...
        \\4 CLIENT TRACKING on BCAST PREFIX e
        \\> OK
        \\1 SET e 1 PX 10
        \\> OK
        \\4 recv
        \\> [invalidate [e]]
        \\3 CLIENT PAUSE 60000 WRITE
        \\> OK
        \\1 sleep 0.02
        \\> slept
        \\1 GET e
        \\> nil
        \\4 recv
        \\> nothing
        \\3 CLIENT UNPAUSE
        \\> OK
        \\1 GET e
        \\> nil
        \\4 recv
        \\> [invalidate [e]]
    );
}

test "a client is described by a line, which is a text for people in RESP3" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    var buffer: [1024]u8 = undefined;
    var reader = client.reader(testing.io, &buffer);
    try running_server.exchange(client, "CLIENT SETNAME bee\r\nSELECT 3\r\n", "+OK\r\n+OK\r\n");
    const cases = [_]struct { hello: []const u8, start: []const u8, protocol: []const u8 }{
        .{ .hello = "HELLO 2", .start = "$", .protocol = " resp=2 " },
        .{ .hello = "HELLO 3", .start = "=", .protocol = " resp=3 " },
    };
    for (cases) |case| {
        try running_server.run_unread(client, case.hello);
        for ([_][]const u8{ "CLIENT INFO\r\n", "CLIENT LIST\r\n" }) |command| {
            try running_server.write_all(client, command);
            const head = try reader.interface.takeDelimiterInclusive('\n');
            try testing.expectEqualStrings(case.start, head[0..1]);
            const len = try std.fmt.parseInt(usize, head[1 .. head.len - "\r\n".len], 10);
            var line = try reader.interface.take(len);
            if (case.start[0] == '=') line = line["txt:".len..];
            try testing.expect(std.mem.startsWith(u8, line, "id="));
            try testing.expect(std.mem.endsWith(u8, line, "\n"));
            for ([_][]const u8{ " name=bee ", " db=3 ", " flags=N ", case.protocol }) |field| {
                try testing.expect(std.mem.find(u8, line, field) != null);
            }
            try reader.interface.discardAll("\r\n".len);
        }
    }
}

test "the line of a client tells to how much it listens" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    var listener: Peer = undefined;
    try listener.start(&running);
    defer listener.stream.close(testing.io);
    var peer: Peer = undefined;
    try peer.start(&running);
    defer peer.stream.close(testing.io);
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const listeners = "CLIENT LIST TYPE pubsub";
    try testing.expectEqualStrings("", try peer.ask(arena, listeners));
    for ([_][2][]const u8{
        .{ "SUBSCRIBE a", " flags=P db=0 sub=1 psub=0 ssub=0 " },
        .{ "SUBSCRIBE b", " flags=P db=0 sub=2 psub=0 ssub=0 " },
        .{ "PSUBSCRIBE c*", " flags=P db=0 sub=2 psub=1 ssub=0 " },
        .{ "SSUBSCRIBE d", " flags=P db=0 sub=2 psub=1 ssub=1 " },
        .{ "UNSUBSCRIBE b", " flags=P db=0 sub=1 psub=1 ssub=1 " },
    }) |case| {
        _ = try listener.ask(arena, case[0]);
        const line = try peer.ask(arena, listeners);
        errdefer std.debug.print("after {s}: {s}", .{ case[0], line });
        try testing.expect(std.mem.find(u8, line, case[1]) != null);
        try testing.expectEqual(1, std.mem.countScalar(u8, line, '\n'));
    }
    const others = try peer.ask(arena, "CLIENT LIST TYPE normal");
    try testing.expect(std.mem.find(u8, others, " flags=N db=0 sub=0 psub=0 ssub=0 ") != null);
    try testing.expectEqual(1, std.mem.countScalar(u8, others, '\n'));
}

test "MONITOR shows what clients send, but no passwords" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    var watcher: Peer = undefined;
    try watcher.start(&running);
    defer watcher.stream.close(testing.io);
    var peer: Peer = undefined;
    try peer.start(&running);
    defer peer.stream.close(testing.io);
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    _ = try watcher.ask(arena, "MONITOR");
    for ([_][]const u8{
        "SET a^b 1",                          "AUTH me secret",
        "CONFIG GET port",                    "SELECT 1",
        "MULTI",                              "GET k",
        "EXEC",                               "GET",
        "EVAL redis.call('GET',KEYS[1]) 1 k",
    }) |line| _ = try peer.ask(arena, line);
    for ([_][]const u8{
        \\[0 ADDR] "SET" "a b" "1"
        ,
        \\[0 ADDR] "AUTH" "(redacted)" "(redacted)"
        ,
        \\[0 ADDR] "SELECT" "1"
        ,
        \\[1 ADDR] "MULTI"
        ,
        \\[1 ADDR] "GET" "k"
        ,
        \\[1 ADDR] "EXEC"
        ,
        \\[1 ADDR] "EVAL" "redis.call('GET',KEYS[1])" "1" "k"
        ,
        \\[1 lua] "GET" "k"
    }) |expected| {
        var line: Io.Writer.Allocating = .init(arena);
        try watcher.read(&line.writer);
        const time, const text = std.mem.cutScalar(u8, line.written(), ' ').?;
        try testing.expect(try std.fmt.parseFloat(f64, time) > 1.7e9);
        // The address ends with a port, which is another every time
        const source, const command = std.mem.cutScalar(u8, text, ']').?;
        const address = std.mem.find(u8, source, "127.0.0.1:") orelse source.len;
        const name = if (address < source.len) "ADDR" else "";
        const shown = try std.fmt.allocPrint(arena, "{s}{s}]{s}", .{
            source[0..address], name, command,
        });
        try testing.expectEqualStrings(expected, shown);
    }
}

/// Lines with a client and what it sends, each followed by the answer. `ID2` stands for the number
/// of client 2, or 0 before it has connected. In place of a command there may be:
/// - `send` and a command: the answer is not read, but comes before the next one.
/// - `recv`: all that has arrived without being read, with those answers.
/// - `closed`: the server has to end the connection.
/// - `sleep` and seconds.
fn expectAnswers(text: []const u8) !void {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    var peers: [7]Peer = undefined;
    for (&peers) |*peer| peer.is_connected = false;
    defer for (&peers) |*peer| if (peer.is_connected) peer.stream.close(testing.io);
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();

    var wrong_count: usize = 0;
    var lines = std.mem.splitScalar(u8, text, '\n');
    while (lines.next()) |line| {
        defer _ = arena_state.reset(.retain_capacity);
        const arena = arena_state.allocator();
        const peer = &peers[line[0] - '0'];
        if (!peer.is_connected) try peer.start(&running);
        const answer = try peer.ask(arena, try withIds(arena, &peers, line[2..]));
        const expected = try withIds(arena, &peers, lines.next().?["> ".len..]);
        if (std.mem.eql(u8, line[2..], "closed")) {
            peer.stream.close(testing.io);
            peer.is_connected = false;
        }
        if (std.mem.cutSuffix(u8, expected, " ...")) |start| {
            if (std.mem.startsWith(u8, answer, start)) continue;
        } else if (std.mem.eql(u8, expected, answer)) continue;
        wrong_count += 1;
        std.debug.print("{s}\n  {s}\n  and not {s}\n", .{ line, answer, expected });
    }
    try testing.expectEqual(0, wrong_count);
}

fn withIds(arena: std.mem.Allocator, peers: []const Peer, text: []const u8) ![]const u8 {
    var result = text;
    for (peers, 0..) |*peer, index| {
        const name = try std.fmt.allocPrint(arena, "ID{d}", .{index});
        const id = if (peer.is_connected) peer.id[0..peer.id_len] else "0";
        result = try std.mem.replaceOwned(u8, arena, result, name, id);
    }
    return result;
}

const Peer = struct {
    is_connected: bool,
    stream: Io.net.Stream,
    buffer: [4096]u8,
    reader: Io.net.Stream.Reader,
    id: [20]u8,
    id_len: usize,

    fn start(self: *Peer, running: *Running) !void {
        self.stream = try running.connect();
        self.is_connected = true;
        self.reader = self.stream.reader(testing.io, &self.buffer);
        try running_server.write_all(self.stream, "CLIENT ID\r\n");
        var id: Io.Writer = .fixed(&self.id);
        try self.read(&id);
        self.id_len = id.end;
    }

    fn ask(self: *Peer, arena: std.mem.Allocator, line: []const u8) ![]const u8 {
        var answer: Io.Writer.Allocating = .init(arena);
        if (std.mem.cutPrefix(u8, line, "sleep ")) |seconds| {
            const duration_ms: i64 = @trunc(try std.fmt.parseFloat(f64, seconds) * 1000);
            try testing.io.sleep(.fromMilliseconds(duration_ms), .awake);
            return "slept";
        } else if (std.mem.eql(u8, line, "closed")) {
            const byte = self.reader.interface.takeByte();
            return if (byte == error.EndOfStream or byte == error.ReadFailed) line else "open";
        } else if (std.mem.eql(u8, line, "recv")) {
            try running_server.write_all(self.stream, "PING ~\r\n");
            while (true) {
                const start_len = answer.written().len;
                if (start_len > 0) try answer.writer.writeByte(' ');
                try self.read(&answer.writer);
                if (!std.mem.endsWith(u8, std.mem.trimEnd(u8, answer.written(), "]"), "~")) continue;
                return if (start_len == 0) "nothing" else answer.written()[0..start_len];
            }
        } else if (std.mem.cutPrefix(u8, line, "send ")) |command| {
            try self.send(arena, command);
            return "sent";
        }
        try self.send(arena, line);
        try self.read(&answer.writer);
        return answer.written();
    }

    fn send(self: *Peer, arena: std.mem.Allocator, line: []const u8) !void {
        var request: Io.Writer.Allocating = .init(arena);
        try request.writer.print("*{d}\r\n", .{std.mem.countScalar(u8, line, ' ') + 1});
        var words = std.mem.splitScalar(u8, line, ' ');
        while (words.next()) |part| {
            const word = try arena.dupe(u8, if (std.mem.eql(u8, part, "''")) "" else part);
            std.mem.replaceScalar(u8, word, '^', ' ');
            try request.writer.print("${d}\r\n{s}\r\n", .{ word.len, word });
        }
        try running_server.write_all(self.stream, request.written());
    }

    /// Write the next thing that arrives as text: an array as `[a b]`, and null as `nil`.
    fn read(self: *Peer, writer: *Io.Writer) !void {
        const reader = &self.reader.interface;
        const line = std.mem.trimEnd(u8, try reader.takeDelimiterInclusive('\n'), "\r\n");
        const len = std.fmt.parseInt(i64, line[1..], 10) catch 0;
        switch (line[0]) {
            '$', '=' => if (len < 0) try writer.writeAll("nil") else {
                // A text for people starts with its kind
                const kind_len = if (line[0] == '=') "txt:".len else 0;
                try reader.discardAll(kind_len);
                try reader.streamExact(writer, @as(usize, @intCast(len)) - kind_len);
                try reader.discardAll("\r\n".len);
            },
            '*', '>', '~', '%' => |kind| if (len < 0) try writer.writeAll("nil") else {
                try writer.writeByte('[');
                const count = @as(usize, @intCast(len)) * @as(usize, if (kind == '%') 2 else 1);
                for (0..count) |index| {
                    if (index > 0) try writer.writeByte(' ');
                    try self.read(writer);
                }
                try writer.writeByte(']');
            },
            '_' => try writer.writeAll("nil"),
            else => try writer.writeAll(line[1..]),
        }
    }
};
