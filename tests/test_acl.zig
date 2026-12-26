//! Users and what they may do, compared with redis-server 7.0.15.

const std = @import("std");
const testing = std.testing;
const answers = @import("answers.zig");
const running_server = @import("running_server.zig");
const stored_data = @import("stored_data.zig");

const Io = std.Io;
const Running = running_server.Running;

test "a user may run what the rules allow, and the last rule counts" {
    try expectAnswers(
        \\1 ACL SETUSER u
        \\> OK
        \\1 ACL DRYRUN u GET a
        \\> This user has no permissions to run the 'get' command
        \\1 ACL SETUSER u allkeys +get
        \\> OK
        \\1 ACL DRYRUN u GET a
        \\> OK
        \\1 ACL DRYRUN u SET a 1
        \\> This user has no permissions to run the 'set' command
        \\1 ACL SETUSER u -@all +@read -mget
        \\> OK
        \\1 ACL DRYRUN u GET a
        \\> OK
        \\1 ACL DRYRUN u MGET a
        \\> This user has no permissions to run the 'mget' command
        \\1 ACL DRYRUN u SET a 1
        \\> This user has no permissions to run the 'set' command
        \\1 ACL DRYRUN u CONFIG GET a
        \\> This user has no permissions to run the 'config|get' command
        \\1 ACL SETUSER u +config|get
        \\> OK
        \\1 ACL DRYRUN u CONFIG GET a
        \\> OK
        \\1 ACL DRYRUN u CONFIG SET a 1
        \\> This user has no permissions to run the 'config|set' command
        \\1 ACL SETUSER u +config -config|set
        \\> OK
        \\1 ACL DRYRUN u CONFIG RESETSTAT
        \\> OK
        \\1 ACL DRYRUN u CONFIG SET a 1
        \\> This user has no permissions to run the 'config|set' command
        \\1 ACL SETUSER u -@all +select|0
        \\> OK
        \\1 ACL DRYRUN u SELECT 0
        \\> OK
        \\1 ACL DRYRUN u SELECT 1
        \\> This user has no permissions to run the 'select' command
        \\1 ACL SETUSER u +@all -@dangerous
        \\> OK
        \\1 ACL DRYRUN u FLUSHALL
        \\> This user has no permissions to run the 'flushall' command
        \\1 ACL DRYRUN u KEYS *
        \\> This user has no permissions to run the 'keys' command
        \\1 ACL DRYRUN u ACL WHOAMI
        \\> OK
        \\1 ACL DRYRUN u ACL LIST
        \\> This user has no permissions to run the 'acl|list' command
        \\1 ACL DRYRUN u INCR a
        \\> OK
        \\1 ACL SETUSER u nocommands
        \\> OK
        \\1 ACL DRYRUN u INCR a
        \\> This user has no permissions to run the 'incr' command
        // Whoever is let in may say who they are, and nobody needs a permission for that
        \\1 ACL DRYRUN u AUTH a b
        \\> OK
        \\1 ACL DRYRUN u HELLO 3
        \\> OK
        \\1 ACL DRYRUN u PING
        \\> This user has no permissions to run the 'ping' command
        \\1 ACL DRYRUN u nope
        \\> ERR Command 'nope' not found
        \\1 ACL DRYRUN u GET
        \\> ERR wrong number of arguments for 'get' command
        \\1 ACL DRYRUN u CONFIG nope
        \\> ERR Command 'CONFIG' not found
        \\1 ACL DRYRUN nobody GET a
        \\> ERR User 'nobody' not found
    );
}

test "keys are allowed by pattern, and apart for reading and for changing" {
    try expectAnswers(
        \\1 ACL SETUSER u +@all ~a:* %R~r:* %W~w:*
        \\> OK
        \\1 ACL DRYRUN u GET a:1
        \\> OK
        \\1 ACL DRYRUN u SET a:1 1
        \\> OK
        \\1 ACL DRYRUN u GET b
        \\> This user has no permissions to access the 'b' key
        \\1 ACL DRYRUN u GET r:1
        \\> OK
        \\1 ACL DRYRUN u SET r:1 1
        \\> This user has no permissions to access the 'r:1' key
        \\1 ACL DRYRUN u SET w:1 1
        \\> OK
        \\1 ACL DRYRUN u GET w:1
        \\> This user has no permissions to access the 'w:1' key
        \\1 ACL DRYRUN u SET w:1 1 GET
        \\> This user has no permissions to access the 'w:1' key
        \\1 ACL DRYRUN u GETDEL w:1
        \\> This user has no permissions to access the 'w:1' key
        \\1 ACL DRYRUN u INCR w:1
        \\> This user has no permissions to access the 'w:1' key
        \\1 ACL DRYRUN u COPY r:1 w:1
        \\> OK
        \\1 ACL DRYRUN u COPY w:1 r:1
        \\> This user has no permissions to access the 'w:1' key
        \\1 ACL DRYRUN u RENAME r:1 w:1
        \\> This user has no permissions to access the 'r:1' key
        \\1 ACL DRYRUN u MSET a:1 1 b 2
        \\> This user has no permissions to access the 'b' key
        \\1 ACL DRYRUN u MGET a:1 r:1 b
        \\> This user has no permissions to access the 'b' key
        \\1 ACL DRYRUN u ZUNIONSTORE w:1 2 r:1 r:2
        \\> OK
        \\1 ACL DRYRUN u ZUNIONSTORE w:1 2 r:1 w:2
        \\> This user has no permissions to access the 'w:2' key
        \\1 ACL DRYRUN u XREAD STREAMS r:1 w:1 0 0
        \\> This user has no permissions to access the 'w:1' key
        \\1 ACL DRYRUN u BITFIELD r:1 GET u8 0
        \\> OK
        \\1 ACL DRYRUN u BITFIELD r:1 SET u8 0 1
        \\> This user has no permissions to access the 'r:1' key
        \\1 ACL DRYRUN u EVAL x 1 b
        \\> This user has no permissions to access the 'b' key
        \\1 ACL DRYRUN u MEMORY USAGE w:1
        \\> OK
        \\1 ACL DRYRUN u OBJECT ENCODING w:1
        \\> OK
        // To learn whether a key is there and how long it is, any pattern will do
        \\1 ACL DRYRUN u EXISTS w:1
        \\> OK
        \\1 ACL DRYRUN u EXISTS b
        \\> This user has no permissions to access the 'b' key
        \\1 ACL DRYRUN u TYPE w:1
        \\> OK
        \\1 ACL DRYRUN u STRLEN w:1
        \\> OK
        \\1 ACL DRYRUN u KEYS *
        \\> OK
        \\1 ACL DRYRUN u SORT r:1
        \\> OK
        \\1 ACL DRYRUN u SORT r:1 STORE r:2
        \\> This user has no permissions to access the 'r:2' key
        \\1 ACL SETUSER u resetkeys
        \\> OK
        \\1 ACL DRYRUN u GET a:1
        \\> This user has no permissions to access the 'a:1' key
    );
}

test "a selector has to allow all that a command does" {
    try expectAnswers(
        // One set of permissions has to allow all of a command
        \\1 ACL SETUSER u +get ~a (+set ~b) (+@all %R~c &n)
        \\> OK
        \\1 ACL DRYRUN u GET a
        \\> OK
        \\1 ACL DRYRUN u SET a 1
        \\> This user has no permissions to access the 'a' key
        \\1 ACL DRYRUN u SET b 1
        \\> OK
        \\1 ACL DRYRUN u GET b
        \\> This user has no permissions to access the 'b' key
        \\1 ACL DRYRUN u GET c
        \\> OK
        \\1 ACL DRYRUN u DEL c
        \\> This user has no permissions to access the 'c' key
        \\1 ACL DRYRUN u PUBLISH n 1
        \\> OK
        \\1 ACL DRYRUN u PUBLISH m 1
        \\> This user has no permissions to access the 'm' channel
        \\1 ACL LIST
        \\> [user default on nopass ~* &* +@all user u off ~a resetchannels -@all +get (~b r ...
        \\1 ACL GETUSER u
        \\> [flags [off] passwords [] commands -@all +get keys ~a channels  selectors [[comm ...
        \\1 ACL SETUSER u clearselectors
        \\> OK
        \\1 ACL DRYRUN u SET b 1
        \\> This user has no permissions to run the 'set' command
        \\1 ACL DRYRUN u DEL c
        \\> This user has no permissions to run the 'del' command
        \\1 ACL SETUSER u (+set
        \\> ERR Unmatched parenthesis in acl selector starting at '(+set'.
        \\1 ACL SETUSER u (nope)
        \\> ERR Error in ACL SETUSER modifier '(nope)': Syntax error
        \\1 ACL SETUSER u (+@all^on)
        \\> ERR Error in ACL SETUSER modifier '(+@all on)': Syntax error
    );
}

test "channels are allowed by pattern, and who loses one while listening is sent away" {
    try expectAnswers(
        \\1 ACL SETUSER u on nopass +@all ~* &news.* &chat
        \\> OK
        \\2 AUTH u x
        \\> OK
        \\2 PUBLISH news.a 1
        \\> 0
        \\2 PUBLISH other 1
        \\> NOPERM this user has no permissions to access one of the channels used as arguments
        \\2 SPUBLISH chat 1
        \\> 0
        \\2 SPUBLISH other 1
        \\> NOPERM this user has no permissions to access one of the channels used as arguments
        \\2 SUBSCRIBE other
        \\> NOPERM this user has no permissions to access one of the channels used as arguments
        \\2 SUBSCRIBE news.a other
        \\> NOPERM this user has no permissions to access one of the channels used as arguments
        \\2 PSUBSCRIBE news.a
        \\> NOPERM this user has no permissions to access one of the channels used as arguments
        \\2 PSUBSCRIBE news.*
        \\> [psubscribe news.* 1]
        \\2 SUBSCRIBE news.a
        \\> [subscribe news.a 2]
        \\2 SSUBSCRIBE chat
        \\> [ssubscribe chat 1]
        // Whoever listens to a channel that is not theirs any more is sent away
        \\1 ACL SETUSER u &chat2
        \\> OK
        \\1 PUBSUB NUMPAT
        \\> 1
        \\1 ACL SETUSER u resetchannels &news.*
        \\> OK
        \\2 closed
        \\> closed
        \\1 PUBSUB NUMPAT
        \\> 0
        \\3 AUTH u x
        \\> OK
        \\3 SUBSCRIBE chat
        \\> NOPERM this user has no permissions to access one of the channels used as arguments
        \\3 SUBSCRIBE news.b
        \\> [subscribe news.b 1]
        \\1 ACL SETUSER u resetchannels &news.*
        \\> OK
        \\1 PUBLISH news.b 1
        \\> 1
        \\1 ACL SETUSER u allchannels
        \\> OK
        \\1 PUBLISH news.b 1
        \\> 1
        \\1 ACL SETUSER u &x
        \\> ERR Error in ACL SETUSER modifier '&x': Adding a pattern after the * pattern (or ...
    );
}

test "a password lets a user in, and the end of a user ends the connections" {
    try expectAnswers(
        \\1 AUTH x
        \\> ERR AUTH <password> called without any password configured for the default user. ...
        \\1 AUTH default x
        \\> OK
        \\1 AUTH nobody x
        \\> WRONGPASS invalid username-password pair or user is disabled.
        \\1 AUTH a b c
        \\> ERR syntax error
        \\1 ACL SETUSER u >one >two ~* +@all
        \\> OK
        // A user that is not on cannot log in
        \\2 AUTH u one
        \\> WRONGPASS invalid username-password pair or user is disabled.
        \\1 ACL SETUSER u on
        \\> OK
        \\2 AUTH u three
        \\> WRONGPASS invalid username-password pair or user is disabled.
        \\2 AUTH u one
        \\> OK
        \\2 ACL WHOAMI
        \\> u
        \\2 AUTH u two
        \\> OK
        \\1 ACL SETUSER u <one
        \\> OK
        \\2 AUTH u one
        \\> WRONGPASS invalid username-password pair or user is disabled.
        \\2 ACL WHOAMI
        \\> u
        \\2 AUTH u two
        \\> OK
        \\1 ACL SETUSER u #2c26b46b68ffc68ff99b453c1d30413413422d706483bfa0f98a5e886266e7ae
        \\> OK
        \\2 AUTH u foo
        \\> OK
        \\1 ACL SETUSER u !2c26b46b68ffc68ff99b453c1d30413413422d706483bfa0f98a5e886266e7ae
        \\> OK
        \\2 AUTH u foo
        \\> WRONGPASS invalid username-password pair or user is disabled.
        \\1 ACL SETUSER u nopass
        \\> OK
        \\2 AUTH u anything
        \\> OK
        \\1 ACL SETUSER u resetpass
        \\> OK
        \\2 AUTH u anything
        \\> WRONGPASS invalid username-password pair or user is disabled.
        \\2 ACL WHOAMI
        \\> u
        \\1 ACL SETUSER u off
        \\> OK
        \\2 PING
        \\> PONG
        \\2 RESET
        \\> RESET
        \\2 ACL WHOAMI
        \\> default
        \\2 AUTH u two
        \\> WRONGPASS invalid username-password pair or user is disabled.
        \\1 ACL SETUSER u on >two
        \\> OK
        \\2 AUTH u two
        \\> OK
        \\1 ACL DELUSER nobody default
        \\> ERR The 'default' user cannot be removed
        \\1 ACL DELUSER u nobody
        \\> 1
        \\2 closed
        \\> closed
        \\1 ACL USERS
        \\> [default]
        \\1 ACL WHOAMI
        \\> default
    );
}

test "with requirepass a new client has to log in" {
    try expectAnswers(
        \\1 CONFIG SET requirepass pw
        \\> OK
        // Whoever was here before stays
        \\1 PING
        \\> PONG
        \\2 PING
        \\> NOAUTH Authentication required.
        \\2 GET a
        \\> NOAUTH Authentication required.
        \\2 nope
        \\> ERR unknown command 'nope', with args beginning with: 
        \\2 GET
        \\> ERR wrong number of arguments for 'get' command
        \\2 HELLO 3
        \\> NOAUTH HELLO must be called with the client already authenticated, otherwise the ...
        \\2 AUTH wrong
        \\> WRONGPASS invalid username-password pair or user is disabled.
        \\2 AUTH pw
        \\> OK
        \\2 GET a
        \\> nil
        \\2 ACL WHOAMI
        \\> default
        \\2 RESET
        \\> RESET
        \\2 GET a
        \\> NOAUTH Authentication required.
        \\2 HELLO 2 AUTH default wrong
        \\> WRONGPASS invalid username-password pair or user is disabled.
        \\2 HELLO 2 AUTH default pw SETNAME me
        \\> [server zoltraak version ...
        \\2 CLIENT GETNAME
        \\> me
        \\1 ACL LIST
        \\> [user default on #30c952fab122c3f9759f02a6d95c3758b246b4fee239957b2d4fee46e26170 ...
        \\1 CONFIG GET requirepass
        \\> [requirepass pw]
        \\1 CONFIG SET requirepass ''
        \\> OK
        \\3 GET a
        \\> nil
        \\1 ACL LIST
        \\> [user default on nopass ~* &* +@all]
        \\1 AUTH pw
        \\> ERR AUTH <password> called without any password configured for the default user. ...
    );
}

test "transactions and scripts need the permissions too" {
    try expectAnswers(
        \\1 ACL SETUSER u on nopass ~a +@all -incr
        \\> OK
        \\2 AUTH u x
        \\> OK
        \\2 MULTI
        \\> OK
        \\2 SET b 1
        \\> NOPERM this user has no permissions to access one of the keys used as arguments
        \\2 EXEC
        \\> EXECABORT Transaction discarded because of previous errors.
        \\2 MULTI
        \\> OK
        \\2 SET a 1
        \\> QUEUED
        \\2 INCR a
        \\> NOPERM this user has no permissions to run the 'incr' command
        \\2 EXEC
        \\> EXECABORT Transaction discarded because of previous errors.
        \\2 GET a
        \\> nil
        \\2 MULTI
        \\> OK
        \\2 SET a 2
        \\> QUEUED
        \\2 GET a
        \\> QUEUED
        \\1 ACL SETUSER u -set
        \\> OK
        \\2 EXEC
        \\> [NOPERM ACLs rules changed between the moment the transaction was accumulated an ...
        \\1 ACL SETUSER u +set -exec
        \\> OK
        \\2 MULTI
        \\> OK
        \\2 SET a 3
        \\> QUEUED
        \\2 EXEC
        \\> EXECABORT Transaction discarded because of: NOPERM this user has no permissions ...
        \\2 GET a
        \\> nil
        \\1 ACL SETUSER u +exec
        \\> OK
        \\2 EVAL return^redis.call('SET','a',4) 0
        \\> OK
        \\2 EVAL return^redis.call('SET','b',4) 0
        \\> ERR The user executing the script can't access at least one of the keys mentione ...
        \\2 EVAL return^redis.call('INCR','a') 0
        \\> ERR The user executing the script can't run this command or subcommand script: d ...
        \\2 EVAL return^redis.pcall('INCR','a').err 0
        \\> ERR The user executing the script can't run this command or subcommand
        \\2 EVAL return^redis.call('PUBLISH','n','1') 0
        \\> ERR The user executing the script can't publish to the channel mentioned in the ...
        \\2 EVAL return^{redis.acl_check_cmd('INCR','a'),redis.acl_check_cmd('GET','a')} 0
        \\> [nil 1]
        \\2 EVAL return^redis.acl_check_cmd('nope') 0
        \\> ERR Invalid command passed to redis.acl_check_cmd() script: 77c8b6c32d6c843f504d ...
        \\2 EVAL return^1 1 b
        \\> NOPERM this user has no permissions to access one of the keys used as arguments
        \\2 SORT a BY w_*
        \\> ERR BY option of SORT denied due to insufficient ACL permissions.
        \\2 SORT a GET w_*
        \\> ERR GET option of SORT denied due to insufficient ACL permissions.
        \\2 SORT a BY nosort
        \\> WRONGTYPE Operation against a key holding the wrong kind of value
        \\1 ACL LOG 1
        \\> [[count 1 reason key context toplevel object b username u age-seconds ...
    );
}

test "ACL LOG tells what was refused" {
    try expectAnswers(
        \\1 ACL LOG
        \\> []
        \\1 ACL SETUSER u on >pw ~a +get
        \\> OK
        \\2 GET a
        \\> nil
        \\2 AUTH u wrong
        \\> WRONGPASS invalid username-password pair or user is disabled.
        \\2 AUTH u wrong
        \\> WRONGPASS invalid username-password pair or user is disabled.
        \\1 ACL LOG
        \\> [[count 2 reason auth context toplevel object AUTH username u age-seconds ...
        \\2 AUTH nobody pw
        \\> WRONGPASS invalid username-password pair or user is disabled.
        \\1 ACL LOG 1
        \\> [[count 1 reason auth context toplevel object AUTH username nobody age-seconds ...
        \\2 AUTH u pw
        \\> OK
        \\2 GET b
        \\> NOPERM this user has no permissions to access one of the keys used as arguments
        \\2 GET b
        \\> NOPERM this user has no permissions to access one of the keys used as arguments
        \\1 ACL LOG 1
        \\> [[count 2 reason key context toplevel object b username u age-seconds ...
        \\2 SET a 1
        \\> NOPERM this user has no permissions to run the 'set' command
        \\1 ACL LOG 1
        \\> [[count 1 reason command context toplevel object set username u age-seconds ...
        \\2 CONFIG GET a
        \\> NOPERM this user has no permissions to run the 'config|get' command
        \\1 ACL LOG 1
        \\> [[count 1 reason command context toplevel object config|get username u age-secon ...
        \\1 ACL SETUSER u +multi +exec +subscribe +eval
        \\> OK
        \\2 SUBSCRIBE n
        \\> NOPERM this user has no permissions to access one of the channels used as arguments
        \\1 ACL LOG 1
        \\> [[count 1 reason channel context toplevel object n username u age-seconds ...
        \\2 MULTI
        \\> OK
        \\2 SET a 1
        \\> NOPERM this user has no permissions to run the 'set' command
        \\1 ACL LOG 1
        \\> [[count 1 reason command context multi object set username u age-seconds ...
        \\2 EVAL return^redis.call('SET','a',1) 0
        \\> QUEUED
        \\1 ACL LOG 0
        \\> []
        \\1 ACL LOG -1
        \\> []
        \\1 ACL LOG x
        \\> ERR value is not an integer or out of range
        \\1 ACL LOG RESET
        \\> OK
        \\1 ACL LOG
        \\> []
        \\1 CONFIG SET acllog-max-len 1
        \\> OK
        \\2 EVAL return^redis.call('SET','a',1) 0
        \\> QUEUED
        \\1 ACL LOG
        \\> []
        \\2 GET c
        \\> NOPERM this user has no permissions to access one of the keys used as arguments
        \\1 ACL LOG
        \\> [[count 1 reason key context multi object c username u age-seconds ...
    );
}

test "the rules of an ACL SETUSER count together or not at all" {
    try expectAnswers(
        // Either all rules count or none
        \\1 ACL SETUSER u +get +nope ~a
        \\> ERR Error in ACL SETUSER modifier '+nope': Unknown command or category name in ACL
        \\1 ACL SETUSER u +get ~a
        \\> OK
        \\1 ACL SETUSER u +set ~b on -get|x
        \\> ERR Error in ACL SETUSER modifier '-get|x': Unknown command or category name in ACL
        \\1 ACL GETUSER u
        \\> [flags [off] passwords [] commands -@all +get keys ~a channels  selectors []]
        \\1 ACL GETUSER nobody
        \\> nil
        \\1 ACL SETUSER u nope
        \\> ERR Error in ACL SETUSER modifier 'nope': Syntax error
        \\1 ACL SETUSER u +@nope
        \\> ERR Error in ACL SETUSER modifier '+@nope': Unknown command or category name in ACL
        \\1 ACL SETUSER u +config|nope
        \\> ERR Error in ACL SETUSER modifier '+config|nope': Unknown command or category na ...
        \\1 ACL SETUSER u +config|get|a
        \\> ERR Error in ACL SETUSER modifier '+config|get|a': Allowing first-arg of a subco ...
        \\1 ACL SETUSER u #abc
        \\> ERR Error in ACL SETUSER modifier '#abc': The password hash must be exactly 64 c ...
        \\1 ACL SETUSER u <nope
        \\> ERR Error in ACL SETUSER modifier '<nope': The password you are trying to remove ...
        \\1 ACL SETUSER u ~a^b
        \\> ERR Error in ACL SETUSER modifier '~a b': Syntax error
        \\1 ACL SETUSER u %X~a
        \\> ERR Error in ACL SETUSER modifier '%X~a': Syntax error
        \\1 ACL SETUSER u%x on
        \\> OK
        \\1 ACL SETUSER u ~* ~a
        \\> ERR Error in ACL SETUSER modifier '~a': Adding a pattern after the * pattern (or ...
        \\1 ACL SETUSER u &* &a
        \\> ERR Error in ACL SETUSER modifier '&a': Adding a pattern after the * pattern (or ...
        \\1 ACL SETUSER u^v on
        \\> ERR Usernames can't contain spaces or null characters
        \\1 ACL SETUSER u reset
        \\> OK
        \\1 ACL LIST
        \\> [user default on nopass ~* &* +@all user u off sanitize-payload resetchannels -@ ...
        \\1 ACL SETUSER
        \\> ERR wrong number of arguments for 'acl|setuser' command
        \\1 ACL nope
        \\> ERR unknown subcommand 'nope'. Try ACL HELP.
        \\1 ACL CAT nope
        \\> ERR Unknown category 'nope'
        \\1 ACL GENPASS 0
        \\> ERR ACL GENPASS argument must be the number of bits for the output password, a p ...
        \\1 ACL GENPASS 4097
        \\> ERR ACL GENPASS argument must be the number of bits for the output password, a p ...
        \\1 ACL GENPASS x
        \\> ERR value is not an integer or out of range
        \\1 ACL GENPASS 5 5
        \\> ERR unknown subcommand or wrong number of arguments for 'GENPASS'. Try ACL HELP.
        \\1 ACL DELUSER default
        \\> ERR The 'default' user cannot be removed
    );
}

test "a command that finds keys by itself needs a permission to read all of them" {
    try expectAnswers(
        \\1 ACL SETUSER u on nopass +@all ~a* %W~*
        \\> OK
        \\1 ACL DRYRUN u FT.SEARCH a *
        \\> This user has no permissions to access the 'FT.SEARCH' key
        \\1 TS.ADD t 1 2 LABELS kind x
        \\> 1
        \\2 AUTH u x
        \\> OK
        \\2 TS.GET t
        \\> NOPERM this user has no permissions to access one of the keys used as arguments
        \\2 TS.MRANGE 0 5 FILTER kind=x
        \\> NOPERM this user has no permissions to access one of the keys used as arguments
        \\1 ACL SETUSER u %R~*
        \\> OK
        \\2 TS.MRANGE 0 5 FILTER kind=x
        \\> [[t [] [[1 2]]]]
        \\1 ACL DRYRUN u FT.SEARCH a *
        \\> OK
    );
}

/// Every command follows the number of the client that sends it, with `^` for a space inside a
/// word, and its answer comes in the line after it. An answer that ends with ` ...` starts like
/// this. `closed` is not sent: it waits until the server has ended the connection.
fn expectAnswers(text: []const u8) !void {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    var clients: [4]?Io.net.Stream = @splat(null);
    defer for (clients) |client| if (client) |open| open.close(testing.io);
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();

    var wrong_count: usize = 0;
    var lines = std.mem.splitScalar(u8, text, '\n');
    while (lines.next()) |line| {
        defer _ = arena_state.reset(.retain_capacity);
        const client = &clients[line[0] - '0'];
        if (client.* == null) client.* = try running.connect();
        const answer = try ask(client, arena_state.allocator(), line[2..]);
        const expected = lines.next().?["> ".len..];
        if (std.mem.cutSuffix(u8, expected, " ...")) |start| {
            if (std.mem.startsWith(u8, answer, start)) continue;
        } else if (std.mem.eql(u8, expected, answer)) continue;
        wrong_count += 1;
        std.debug.print("{s}\n  {s}\n  and not {s}\n", .{ line, answer, expected });
    }
    try testing.expectEqual(0, wrong_count);
}

fn ask(client: *?Io.net.Stream, arena: std.mem.Allocator, line: []const u8) ![]const u8 {
    if (std.mem.eql(u8, line, "closed")) {
        defer client.* = null;
        defer client.*.?.close(testing.io);
        var buf: [256]u8 = undefined;
        var reader = client.*.?.reader(testing.io, &buf);
        _ = reader.interface.discardRemaining() catch 0;
        return line;
    }
    var words = std.ArrayList([]const u8).empty;
    var parts = std.mem.splitScalar(u8, line, ' ');
    while (parts.next()) |part| {
        const word = try arena.dupe(u8, if (std.mem.eql(u8, part, "''")) "" else part);
        std.mem.replaceScalar(u8, word, '^', ' ');
        try words.append(arena, word);
    }
    var answer: Io.Writer.Allocating = .init(arena);
    const reply = try stored_data.sendWords(client.*.?, arena, words.items);
    try answers.write(&answer.writer, reply);
    return answer.written();
}
