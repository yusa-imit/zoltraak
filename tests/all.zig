//! All tests of the server that `zig build test` runs, as one program. What each file is about
//! stands at its top. A file that is not in this list is not built.

test {
    _ = @import("test_acl.zig");
    _ = @import("test_aof.zig");
    _ = @import("test_arena_escape.zig");
    _ = @import("test_bad_input.zig");
    _ = @import("test_bits.zig");
    _ = @import("test_cli.zig");
    _ = @import("test_client.zig");
    _ = @import("test_cluster.zig");
    _ = @import("test_cluster_leave.zig");
    _ = @import("test_cluster_messages.zig");
    _ = @import("test_cluster_moves.zig");
    _ = @import("test_cluster_table.zig");
    _ = @import("test_command_table.zig");
    _ = @import("test_command_turn.zig");
    _ = @import("test_config.zig");
    _ = @import("test_connections.zig");
    _ = @import("test_databases.zig");
    _ = @import("test_events.zig");
    _ = @import("test_expired_keys.zig");
    _ = @import("test_functions.zig");
    _ = @import("test_follow_redis.zig");
    _ = @import("test_geo.zig");
    _ = @import("test_group.zig");
    _ = @import("test_hashes.zig");
    _ = @import("test_hyperloglogs.zig");
    _ = @import("test_info.zig");
    _ = @import("test_json.zig");
    _ = @import("test_keys.zig");
    _ = @import("test_lists_and_sets.zig");
    _ = @import("test_many_keys.zig");
    _ = @import("test_maxmemory.zig");
    _ = @import("test_migrate.zig");
    _ = @import("test_persistence.zig");
    _ = @import("test_power.zig");
    _ = @import("test_pubsub.zig");
    _ = @import("test_redis_file.zig");
    _ = @import("test_repair.zig");
    _ = @import("test_replication.zig");
    _ = @import("test_replies.zig");
    _ = @import("test_requests.zig");
    _ = @import("test_restart.zig");
    _ = @import("test_saves.zig");
    _ = @import("test_scans.zig");
    _ = @import("test_scripts.zig");
    _ = @import("test_server_lifecycle.zig");
    _ = @import("test_slowlog.zig");
    _ = @import("test_sort.zig");
    _ = @import("test_sorted_sets.zig");
    _ = @import("test_streams.zig");
    _ = @import("test_strings.zig");
    _ = @import("test_sync.zig");
    _ = @import("test_tracking.zig");
    _ = @import("test_value_codec.zig");
}
