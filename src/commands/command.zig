const std = @import("std");
const client_mod = @import("./client.zig");
const command_keys = @import("command_keys.zig");
const command_table = @import("command_table.zig");
const RespProtocol = client_mod.RespProtocol;

/// COMMAND - Return all commands
pub fn cmdCommand(allocator: std.mem.Allocator, protocol_version: RespProtocol) ![]const u8 {
    var buf = std.ArrayList(u8).empty;
    errdefer buf.deinit(allocator);

    try buf.append(allocator, '*');
    try buf.print(allocator, "{d}", .{command_table.all.len});
    try buf.appendSlice(allocator, "\r\n");

    for (command_table.all) |cmd| {
        try writeCommandInfo(allocator, &buf, &cmd, protocol_version);
    }

    return buf.toOwnedSlice(allocator);
}

/// COMMAND COUNT - Return number of commands
pub fn cmdCommandCount(allocator: std.mem.Allocator) ![]const u8 {
    var buf = std.ArrayList(u8).empty;
    errdefer buf.deinit(allocator);

    try buf.append(allocator, ':');
    try buf.print(allocator, "{d}", .{command_table.all.len});
    try buf.appendSlice(allocator, "\r\n");

    return buf.toOwnedSlice(allocator);
}

/// COMMAND INFO - Return specific command info
pub fn cmdCommandInfo(allocator: std.mem.Allocator, args: []const []const u8, protocol_version: RespProtocol) ![]const u8 {
    var buf = std.ArrayList(u8).empty;
    errdefer buf.deinit(allocator);

    try buf.append(allocator, '*');
    try buf.print(allocator, "{d}", .{args.len});
    try buf.appendSlice(allocator, "\r\n");

    for (args) |name| {
        if (command_table.find(name)) |command| {
            try writeCommandInfo(allocator, &buf, command, protocol_version);
        } else {
            try buf.appendSlice(allocator, "$-1\r\n");
        }
    }

    return buf.toOwnedSlice(allocator);
}

/// COMMAND GETKEYS command [arg ...]
pub fn cmdCommandGetKeys(gpa: std.mem.Allocator, args: []const []const u8) ![]const u8 {
    return replyKeys(gpa, "getkeys", args);
}

/// COMMAND GETKEYSANDFLAGS command [arg ...]
pub fn cmdCommandGetKeysAndFlags(gpa: std.mem.Allocator, args: []const []const u8) ![]const u8 {
    return replyKeys(gpa, "getkeysandflags", args);
}

fn replyKeys(gpa: std.mem.Allocator, subcommand: []const u8, args: []const []const u8) ![]const u8 {
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    if (args.len < 2) {
        const message = "-ERR wrong number of arguments for 'command|{s}' command\r\n";
        return std.fmt.allocPrint(gpa, message, .{subcommand});
    }
    const info = command_table.find(args[0]) orelse
        return gpa.dupe(u8, "-ERR Invalid command specified\r\n");
    if (!info.takes(args.len)) {
        return gpa.dupe(u8, "-ERR Invalid number of arguments specified for command\r\n");
    }
    const keys = try command_keys.find(arena, args);
    if (keys.len == 0 and !info.hasFlag("no_mandatory_keys")) {
        return gpa.dupe(u8, if (info.first_key == 0 and !info.hasFlag("movablekeys"))
            "-ERR The command has no key arguments\r\n"
        else
            "-ERR Invalid arguments specified for command\r\n");
    }

    var reply = std.ArrayList(u8).empty;
    try reply.print(arena, "*{d}\r\n", .{keys.len});
    const with_flags = std.mem.eql(u8, subcommand, "getkeysandflags");
    for (keys) |key| {
        if (with_flags) try reply.appendSlice(arena, "*2\r\n");
        try writeBulkString(arena, &reply, args[key.index]);
        if (!with_flags) continue;
        try reply.print(arena, "*{d}\r\n", .{std.mem.countScalar(u8, key.flags, ' ') + 1});
        var it = std.mem.splitScalar(u8, key.flags, ' ');
        while (it.next()) |flag| try reply.print(arena, "+{s}\r\n", .{flag});
    }
    return gpa.dupe(u8, reply.items);
}

/// `category` is with or without the `@` in front.
fn isInCategory(command: *const command_table.Command, category: []const u8) bool {
    const name = std.mem.cutPrefix(u8, category, "@") orelse category;
    for (command.categories) |candidate| {
        if (std.ascii.eqlIgnoreCase(candidate[1..], name)) return true;
    }
    return std.ascii.eqlIgnoreCase(name, "all");
}

/// COMMAND LIST [FILTERBY (ACLCAT category | PATTERN pattern | MODULE module)] (Redis 7.0+)
/// filter_type: "ACLCAT", "PATTERN", or "MODULE" (case-insensitive, null = no filter)
/// filter_value: the category name, glob pattern, or module name
pub fn cmdCommandList(
    allocator: std.mem.Allocator,
    filter_type: ?[]const u8,
    filter_value: ?[]const u8,
) ![]const u8 {
    var buf = std.ArrayList(u8).empty;
    errdefer buf.deinit(allocator);

    const ft = if (filter_type) |t| t else null;

    // MODULE filter: built-in commands don't belong to any module → return empty list
    if (ft != null and std.ascii.eqlIgnoreCase(ft.?, "MODULE")) {
        try buf.appendSlice(allocator, "*0\r\n");
        return buf.toOwnedSlice(allocator);
    }

    // Collect matching command names
    var matching = std.ArrayList([]const u8).empty;
    defer matching.deinit(allocator);

    for (command_table.all) |cmd| {
        if (ft != null) {
            if (std.ascii.eqlIgnoreCase(ft.?, "PATTERN")) {
                const pat = filter_value orelse "*";
                if (!matchesPattern(cmd.name, pat)) continue;
            } else if (std.ascii.eqlIgnoreCase(ft.?, "ACLCAT")) {
                const cat = filter_value orelse "";
                if (!isInCategory(&cmd, cat)) continue;
            }
        }
        try matching.append(allocator, cmd.name);
    }

    try buf.print(allocator, "*{d}\r\n", .{matching.items.len});
    for (matching.items) |name| {
        try writeBulkString(allocator, &buf, name);
    }

    return buf.toOwnedSlice(allocator);
}

/// Documentation entry for COMMAND DOCS
pub const CommandDoc = struct {
    name: []const u8,
    summary: []const u8,
    since: []const u8,
    group: []const u8,
    complexity: []const u8,
    doc_flags: []const u8 = "",
    replaced_by: []const u8 = "",
};

/// Command documentation database (Redis 7.0+ COMMAND DOCS)
pub const COMMAND_DOCS = [_]CommandDoc{
    // String commands
    .{ .name = "set", .summary = "Set the string value of a key", .since = "1.0.0", .group = "string", .complexity = "O(1)" },
    .{ .name = "get", .summary = "Get the value of a key", .since = "1.0.0", .group = "string", .complexity = "O(1)" },
    .{ .name = "del", .summary = "Delete a key", .since = "1.0.0", .group = "generic", .complexity = "O(N) where N is the number of keys" },
    .{ .name = "exists", .summary = "Determine if a key exists", .since = "1.0.0", .group = "generic", .complexity = "O(N) where N is the number of keys" },
    .{ .name = "append", .summary = "Append a value to a key", .since = "2.0.0", .group = "string", .complexity = "O(1)" },
    .{ .name = "strlen", .summary = "Get the length of the value stored in a key", .since = "2.2.0", .group = "string", .complexity = "O(1)" },
    .{ .name = "incr", .summary = "Increment the integer value of a key by one", .since = "1.0.0", .group = "string", .complexity = "O(1)" },
    .{ .name = "incrby", .summary = "Increment the integer value of a key by the given amount", .since = "1.0.0", .group = "string", .complexity = "O(1)" },
    .{ .name = "incrbyfloat", .summary = "Increment the float value of a key by the given amount", .since = "2.6.0", .group = "string", .complexity = "O(1)" },
    .{ .name = "decr", .summary = "Decrement the integer value of a key by one", .since = "1.0.0", .group = "string", .complexity = "O(1)" },
    .{ .name = "decrby", .summary = "Decrement the integer value of a key by the given number", .since = "1.0.0", .group = "string", .complexity = "O(1)" },
    .{ .name = "mget", .summary = "Get the values of all the given keys", .since = "1.0.0", .group = "string", .complexity = "O(N) where N is the number of keys" },
    .{ .name = "mset", .summary = "Set multiple keys to multiple values", .since = "1.0.1", .group = "string", .complexity = "O(N) where N is the number of keys" },
    .{ .name = "msetnx", .summary = "Set multiple keys to multiple values, only if none of the keys exist", .since = "1.0.1", .group = "string", .complexity = "O(N) where N is the number of keys" },
    .{ .name = "getset", .summary = "Set the string value of a key and return its old value", .since = "1.0.0", .group = "string", .complexity = "O(1)", .doc_flags = "deprecated", .replaced_by = "set with get" },
    .{ .name = "getdel", .summary = "Get the value of a key and delete the key", .since = "6.2.0", .group = "string", .complexity = "O(1)" },
    .{ .name = "getex", .summary = "Get the value of a key and optionally set its expiration", .since = "6.2.0", .group = "string", .complexity = "O(1)" },
    .{ .name = "setnx", .summary = "Set the value of a key, only if the key does not exist", .since = "1.0.0", .group = "string", .complexity = "O(1)", .doc_flags = "deprecated", .replaced_by = "set with nx" },
    .{ .name = "setex", .summary = "Set the value and expiration of a key", .since = "1.0.0", .group = "string", .complexity = "O(1)", .doc_flags = "deprecated", .replaced_by = "set with ex" },
    .{ .name = "psetex", .summary = "Set the value and expiration in milliseconds of a key", .since = "2.6.0", .group = "string", .complexity = "O(1)", .doc_flags = "deprecated", .replaced_by = "set with px" },
    .{ .name = "getrange", .summary = "Get a substring of the string stored at a key", .since = "2.4.0", .group = "string", .complexity = "O(N) where N is the length of the returned string" },
    .{ .name = "setrange", .summary = "Overwrite part of a string at key starting at the specified offset", .since = "2.2.0", .group = "string", .complexity = "O(1)" },
    .{ .name = "substr", .summary = "Get a substring of the string stored at a key", .since = "1.0.0", .group = "string", .complexity = "O(N)", .doc_flags = "deprecated", .replaced_by = "getrange" },
    .{ .name = "lcs", .summary = "Find longest common substring", .since = "7.0.0", .group = "string", .complexity = "O(N*M) where N and M are the lengths of s1 and s2" },
    // List commands
    .{ .name = "lpush", .summary = "Prepend one or multiple elements to a list", .since = "1.0.0", .group = "list", .complexity = "O(N) where N is the number of elements" },
    .{ .name = "rpush", .summary = "Append one or multiple elements to a list", .since = "1.0.0", .group = "list", .complexity = "O(N) where N is the number of elements" },
    .{ .name = "lpop", .summary = "Remove and get the first elements in a list", .since = "1.0.0", .group = "list", .complexity = "O(N) where N is the number of elements returned" },
    .{ .name = "rpop", .summary = "Remove and get the last elements in a list", .since = "1.0.0", .group = "list", .complexity = "O(N) where N is the number of elements returned" },
    .{ .name = "lrange", .summary = "Get a range of elements from a list", .since = "1.0.0", .group = "list", .complexity = "O(S+N) where S is the distance of start and N is the number of elements" },
    .{ .name = "llen", .summary = "Get the length of a list", .since = "1.0.0", .group = "list", .complexity = "O(1)" },
    .{ .name = "lindex", .summary = "Get an element from a list by its index", .since = "1.0.0", .group = "list", .complexity = "O(N) where N is the number of elements to traverse" },
    .{ .name = "lset", .summary = "Set the value of an element in a list by its index", .since = "1.0.0", .group = "list", .complexity = "O(N) where N is the length of the list" },
    .{ .name = "linsert", .summary = "Insert an element before or after another element in a list", .since = "2.2.0", .group = "list", .complexity = "O(N) where N is the number of elements to traverse" },
    .{ .name = "lrem", .summary = "Remove elements from a list", .since = "1.0.0", .group = "list", .complexity = "O(N+M) where N is the length of the list and M is the number of elements removed" },
    .{ .name = "ltrim", .summary = "Trim a list to the specified range", .since = "1.0.0", .group = "list", .complexity = "O(N) where N is the number of elements removed" },
    .{ .name = "lpos", .summary = "Return the index of matching elements on a list", .since = "6.0.6", .group = "list", .complexity = "O(N) where N is the number of elements in the list" },
    .{ .name = "lmove", .summary = "Pop an element from one list, push and return it to another list", .since = "6.2.0", .group = "list", .complexity = "O(1)" },
    .{ .name = "lmpop", .summary = "Pop elements from a list", .since = "7.0.0", .group = "list", .complexity = "O(K)+(N) where K is the number of provided keys and N is the number of elements returned" },
    .{ .name = "blpop", .summary = "Remove and get the first element in a list, or block until one is available", .since = "2.0.0", .group = "list", .complexity = "O(N) where N is the number of provided keys" },
    .{ .name = "brpop", .summary = "Remove and get the last element in a list, or block until one is available", .since = "2.0.0", .group = "list", .complexity = "O(N) where N is the number of provided keys" },
    .{ .name = "blmove", .summary = "Pop an element from one list, push and return it to another list, block until the source is non-empty", .since = "6.2.0", .group = "list", .complexity = "O(1)" },
    .{ .name = "blmpop", .summary = "Pop elements from a list, or block until one is available", .since = "7.0.0", .group = "list", .complexity = "O(K)+(N) where K is the number of provided keys" },
    .{ .name = "rpoplpush", .summary = "Remove the last element in a list, prepend it to another list and return it", .since = "1.2.0", .group = "list", .complexity = "O(1)", .doc_flags = "deprecated", .replaced_by = "lmove" },
    .{ .name = "brpoplpush", .summary = "Pop an element from a list, push it to another list and return it; or block until one is available", .since = "2.2.0", .group = "list", .complexity = "O(1)", .doc_flags = "deprecated", .replaced_by = "blmove" },
    // Hash commands
    .{ .name = "hset", .summary = "Set the string value of a hash field", .since = "2.0.0", .group = "hash", .complexity = "O(N) where N is the number of fields being set" },
    .{ .name = "hget", .summary = "Get the value of a hash field", .since = "2.0.0", .group = "hash", .complexity = "O(1)" },
    .{ .name = "hdel", .summary = "Delete one or more hash fields", .since = "2.0.0", .group = "hash", .complexity = "O(N) where N is the number of fields to be deleted" },
    .{ .name = "hexists", .summary = "Determine if a hash field exists", .since = "2.0.0", .group = "hash", .complexity = "O(1)" },
    .{ .name = "hgetall", .summary = "Get all the fields and values in a hash", .since = "2.0.0", .group = "hash", .complexity = "O(N) where N is the size of the hash" },
    .{ .name = "hkeys", .summary = "Get all the fields in a hash", .since = "2.0.0", .group = "hash", .complexity = "O(N) where N is the size of the hash" },
    .{ .name = "hvals", .summary = "Get all the values in a hash", .since = "2.0.0", .group = "hash", .complexity = "O(N) where N is the size of the hash" },
    .{ .name = "hlen", .summary = "Get the number of fields in a hash", .since = "2.0.0", .group = "hash", .complexity = "O(1)" },
    .{ .name = "hmget", .summary = "Get the values of all the given hash fields", .since = "2.0.0", .group = "hash", .complexity = "O(N) where N is the number of fields" },
    .{ .name = "hmset", .summary = "Set multiple hash fields to multiple values", .since = "2.0.0", .group = "hash", .complexity = "O(N) where N is the number of fields", .doc_flags = "deprecated", .replaced_by = "hset" },
    .{ .name = "hincrby", .summary = "Increment the integer value of a hash field by the given number", .since = "2.0.0", .group = "hash", .complexity = "O(1)" },
    .{ .name = "hincrbyfloat", .summary = "Increment the float value of a hash field by the given amount", .since = "2.6.0", .group = "hash", .complexity = "O(1)" },
    .{ .name = "hsetnx", .summary = "Set the value of a hash field, only if the field does not exist", .since = "2.0.0", .group = "hash", .complexity = "O(1)" },
    .{ .name = "hscan", .summary = "Incrementally iterate hash fields and associated values", .since = "2.8.0", .group = "hash", .complexity = "O(1) for every call. O(N) for a complete iteration" },
    .{ .name = "hrandfield", .summary = "Get one or multiple random fields from a hash", .since = "6.2.0", .group = "hash", .complexity = "O(N) where N is the number of fields returned" },
    .{ .name = "hgetdel", .summary = "Get the value of a field and delete it", .since = "8.0.0", .group = "hash", .complexity = "O(N) where N is the number of fields" },
    .{ .name = "hgetex", .summary = "Get the value of a field and set its expiration", .since = "8.0.0", .group = "hash", .complexity = "O(N) where N is the number of fields" },
    .{ .name = "hsetex", .summary = "Set the value of a field with expiration", .since = "8.0.0", .group = "hash", .complexity = "O(N) where N is the number of fields" },
    .{ .name = "hstrlen", .summary = "Get the length of the value of a hash field", .since = "3.2.0", .group = "hash", .complexity = "O(1)" },
    .{ .name = "hexpire", .summary = "Set expiry for hash field using relative time to expire (seconds)", .since = "7.4.0", .group = "hash", .complexity = "O(N) where N is the number of specified fields" },
    .{ .name = "hpexpire", .summary = "Set expiry for hash field using relative time to expire (milliseconds)", .since = "7.4.0", .group = "hash", .complexity = "O(N) where N is the number of specified fields" },
    .{ .name = "hexpireat", .summary = "Set expiry for hash field using an absolute Unix timestamp (seconds)", .since = "7.4.0", .group = "hash", .complexity = "O(N) where N is the number of specified fields" },
    .{ .name = "hpexpireat", .summary = "Set expiry for hash field using an absolute Unix timestamp (milliseconds)", .since = "7.4.0", .group = "hash", .complexity = "O(N) where N is the number of specified fields" },
    .{ .name = "hpersist", .summary = "Remove the expiration of a hash field", .since = "7.4.0", .group = "hash", .complexity = "O(N) where N is the number of specified fields" },
    .{ .name = "httl", .summary = "Get the TTL for hash fields in seconds", .since = "7.4.0", .group = "hash", .complexity = "O(N) where N is the number of specified fields" },
    .{ .name = "hpttl", .summary = "Get the TTL for hash fields in milliseconds", .since = "7.4.0", .group = "hash", .complexity = "O(N) where N is the number of specified fields" },
    .{ .name = "hexpiretime", .summary = "Get the expiration Unix timestamp for hash fields in seconds", .since = "7.4.0", .group = "hash", .complexity = "O(N) where N is the number of specified fields" },
    .{ .name = "hpexpiretime", .summary = "Get the expiration Unix timestamp for hash fields in milliseconds", .since = "7.4.0", .group = "hash", .complexity = "O(N) where N is the number of specified fields" },
    // Set commands
    .{ .name = "sadd", .summary = "Add one or more members to a set", .since = "1.0.0", .group = "set", .complexity = "O(N) where N is the number of elements added" },
    .{ .name = "srem", .summary = "Remove one or more members from a set", .since = "1.0.0", .group = "set", .complexity = "O(N) where N is the number of members" },
    .{ .name = "sismember", .summary = "Determine if a given value is a member of a set", .since = "1.0.0", .group = "set", .complexity = "O(1)" },
    .{ .name = "smismember", .summary = "Returns the membership associated with the given elements for a set", .since = "6.2.0", .group = "set", .complexity = "O(N) where N is the number of elements" },
    .{ .name = "smembers", .summary = "Get all the members in a set", .since = "1.0.0", .group = "set", .complexity = "O(N) where N is the set cardinality" },
    .{ .name = "scard", .summary = "Get the number of members in a set", .since = "1.0.0", .group = "set", .complexity = "O(1)" },
    .{ .name = "sunion", .summary = "Add multiple sets", .since = "1.0.0", .group = "set", .complexity = "O(N) where N is the total number of elements in all sets" },
    .{ .name = "sinter", .summary = "Intersect multiple sets", .since = "1.0.0", .group = "set", .complexity = "O(N*M) where N is smallest set and M is the number of sets" },
    .{ .name = "sdiff", .summary = "Subtract multiple sets", .since = "1.0.0", .group = "set", .complexity = "O(N) where N is the total number of elements in all sets" },
    .{ .name = "sunionstore", .summary = "Add multiple sets and store the resulting set in a key", .since = "1.0.0", .group = "set", .complexity = "O(N) where N is the total number of elements in all sets" },
    .{ .name = "sinterstore", .summary = "Intersect multiple sets and store the resulting set in a key", .since = "1.0.0", .group = "set", .complexity = "O(N*M) where N is smallest set and M is the number of sets" },
    .{ .name = "sdiffstore", .summary = "Subtract multiple sets and store the resulting set in a key", .since = "1.0.0", .group = "set", .complexity = "O(N) where N is the total number of elements in all sets" },
    .{ .name = "smove", .summary = "Move a member from one set to another", .since = "1.0.0", .group = "set", .complexity = "O(1)" },
    .{ .name = "spop", .summary = "Remove and return one or multiple random members from a set", .since = "1.0.0", .group = "set", .complexity = "O(N) where N is the count value" },
    .{ .name = "srandmember", .summary = "Get one or multiple random members from a set", .since = "1.0.0", .group = "set", .complexity = "O(N) where N is the count" },
    .{ .name = "sscan", .summary = "Incrementally iterate Set elements", .since = "2.8.0", .group = "set", .complexity = "O(1) for every call. O(N) for a complete iteration" },
    .{ .name = "sintercard", .summary = "Intersect multiple sets and return the cardinality of the result", .since = "7.0.0", .group = "set", .complexity = "O(N*M) where N is smallest set and M is the number of sets" },
    // Sorted set commands
    .{ .name = "zadd", .summary = "Add one or more members to a sorted set, or update its score if it already exists", .since = "1.2.0", .group = "sorted_set", .complexity = "O(log(N)) for each item added" },
    .{ .name = "zrem", .summary = "Remove one or more members from a sorted set", .since = "1.2.0", .group = "sorted_set", .complexity = "O(M*log(N)) where N is the number of elements and M is the number removed" },
    .{ .name = "zscore", .summary = "Get the score associated with the given member in a sorted set", .since = "1.2.0", .group = "sorted_set", .complexity = "O(1)" },
    .{ .name = "zrank", .summary = "Determine the index of a member in a sorted set", .since = "2.0.0", .group = "sorted_set", .complexity = "O(log(N))" },
    .{ .name = "zrevrank", .summary = "Determine the index of a member in a sorted set, with scores ordered from high to low", .since = "2.0.0", .group = "sorted_set", .complexity = "O(log(N))" },
    .{ .name = "zcard", .summary = "Get the number of members in a sorted set", .since = "1.2.0", .group = "sorted_set", .complexity = "O(1)" },
    .{ .name = "zcount", .summary = "Count the members in a sorted set with scores within the given values", .since = "2.0.0", .group = "sorted_set", .complexity = "O(log(N)) where N is the number of elements" },
    .{ .name = "zlexcount", .summary = "Count the number of members in a sorted set between a given lexicographical range", .since = "2.8.9", .group = "sorted_set", .complexity = "O(log(N)) where N is the number of elements" },
    .{ .name = "zincrby", .summary = "Increment the score of a member in a sorted set", .since = "1.2.0", .group = "sorted_set", .complexity = "O(log(N)) where N is the number of elements" },
    .{ .name = "zrange", .summary = "Return a range of members in a sorted set", .since = "1.2.0", .group = "sorted_set", .complexity = "O(log(N)+M) where N is the number of elements and M is the number returned" },
    .{ .name = "zrangebyscore", .summary = "Return a range of members in a sorted set, by score", .since = "1.0.5", .group = "sorted_set", .complexity = "O(log(N)+M) where N is the number of elements and M is the number returned", .doc_flags = "deprecated", .replaced_by = "zrange with byscore" },
    .{ .name = "zrevrangebyscore", .summary = "Return a range of members in a sorted set, by score, with scores ordered from high to low", .since = "2.2.0", .group = "sorted_set", .complexity = "O(log(N)+M) where N is the number of elements and M is the number returned", .doc_flags = "deprecated", .replaced_by = "zrange with byscore rev" },
    .{ .name = "zrangebylex", .summary = "Return a range of members in a sorted set, by lexicographical range", .since = "2.8.9", .group = "sorted_set", .complexity = "O(log(N)+M) where N is the number of elements and M is the number returned", .doc_flags = "deprecated", .replaced_by = "zrange with bylex" },
    .{ .name = "zrevrangebylex", .summary = "Return a range of members in a sorted set, by lexicographical range, ordered from higher to lower strings", .since = "2.8.9", .group = "sorted_set", .complexity = "O(log(N)+M) where N is the number of elements and M is the number returned", .doc_flags = "deprecated", .replaced_by = "zrange with bylex rev" },
    .{ .name = "zrevrange", .summary = "Return a range of members in a sorted set, by index, with scores ordered from high to low", .since = "1.2.0", .group = "sorted_set", .complexity = "O(log(N)+M) where N is the number of elements and M is the number returned", .doc_flags = "deprecated", .replaced_by = "zrange with rev" },
    .{ .name = "zrangestore", .summary = "Store a range of members from sorted set into another key", .since = "6.2.0", .group = "sorted_set", .complexity = "O(log(N)+M) where N is the number of elements and M is the number of elements returned" },
    .{ .name = "zremrangebyrank", .summary = "Remove all members in a sorted set within the given indexes", .since = "2.0.0", .group = "sorted_set", .complexity = "O(log(N)+M) where N is the number of elements and M is the number removed" },
    .{ .name = "zremrangebyscore", .summary = "Remove all members in a sorted set within the given scores", .since = "1.2.0", .group = "sorted_set", .complexity = "O(log(N)+M) where N is the number of elements and M is the number removed" },
    .{ .name = "zremrangebylex", .summary = "Remove all members in a sorted set between the given lexicographical range", .since = "2.8.9", .group = "sorted_set", .complexity = "O(log(N)+M) where N is the number of elements and M is the number removed" },
    .{ .name = "zmscore", .summary = "Get the score associated with the given members in a sorted set", .since = "6.2.0", .group = "sorted_set", .complexity = "O(N) where N is the number of members" },
    .{ .name = "zpopmin", .summary = "Remove and return members with the lowest scores in a sorted set", .since = "5.0.0", .group = "sorted_set", .complexity = "O(log(N)*M) where N is the number of elements and M is the number popped" },
    .{ .name = "zpopmax", .summary = "Remove and return members with the highest scores in a sorted set", .since = "5.0.0", .group = "sorted_set", .complexity = "O(log(N)*M) where N is the number of elements and M is the number popped" },
    .{ .name = "bzpopmin", .summary = "Remove and return the member with the lowest score from one or more sorted sets, or block until one is available", .since = "5.0.0", .group = "sorted_set", .complexity = "O(log(N)) where N is the number of elements" },
    .{ .name = "bzpopmax", .summary = "Remove and return the member with the highest score from one or more sorted sets, or block until one is available", .since = "5.0.0", .group = "sorted_set", .complexity = "O(log(N)) where N is the number of elements" },
    .{ .name = "bzmpop", .summary = "Remove and return members with scores in a sorted set or block until one is available", .since = "7.0.0", .group = "sorted_set", .complexity = "O(K)+(M*log(N)) where K is the number of provided keys" },
    .{ .name = "zmpop", .summary = "Remove and return members with scores in a sorted set", .since = "7.0.0", .group = "sorted_set", .complexity = "O(K)+(M*log(N)) where K is the number of provided keys" },
    .{ .name = "zunionstore", .summary = "Add multiple sorted sets and store the resulting sorted set in a new key", .since = "2.0.0", .group = "sorted_set", .complexity = "O(N)+O(M log(M)) where N is the sum of sizes of the input sorted sets and M is the number of elements in the resulting sorted set" },
    .{ .name = "zinterstore", .summary = "Intersect multiple sorted sets and store the resulting sorted set in a new key", .since = "2.0.0", .group = "sorted_set", .complexity = "O(N*K)+O(M*log(M)) where N is the smallest input sorted set and M is the number of elements in the resulting sorted set and K is the number of sorted sets" },
    .{ .name = "zdiffstore", .summary = "Subtract multiple sorted sets and store the resulting sorted set in a new key", .since = "6.2.0", .group = "sorted_set", .complexity = "O(L + (K-1)*M*log(M)) where L is the total number of elements in all the sets, K is the number of sets, M is the number of elements in the result" },
    .{ .name = "zunion", .summary = "Add multiple sorted sets", .since = "6.2.0", .group = "sorted_set", .complexity = "O(N)+O(M*log(M)) where N is the sum of sizes of the input sorted sets and M is the number of elements in the resulting sorted set" },
    .{ .name = "zinter", .summary = "Intersect multiple sorted sets", .since = "6.2.0", .group = "sorted_set", .complexity = "O(N*K)+O(M*log(M)) where N is the smallest input sorted set, K is the number of input sorted sets, and M is the number of elements in the resulting sorted set" },
    .{ .name = "zdiff", .summary = "Subtract multiple sorted sets", .since = "6.2.0", .group = "sorted_set", .complexity = "O(L + (K-1)*M*log(M)) where L is the total number of elements in all the sets, K is the number of sets, M is the number of elements in the result" },
    .{ .name = "zintercard", .summary = "Intersect multiple sorted sets and return the cardinality of the result", .since = "7.0.0", .group = "sorted_set", .complexity = "O(N*K) worst case where N is the smallest input sorted set, K is the number of input sorted sets" },
    .{ .name = "zrandmember", .summary = "Get one or multiple random elements from a sorted set", .since = "6.2.0", .group = "sorted_set", .complexity = "O(N) where N is the number of elements returned" },
    .{ .name = "zscan", .summary = "Incrementally iterate sorted sets elements and associated scores", .since = "2.8.0", .group = "sorted_set", .complexity = "O(1) for every call. O(N) for a complete iteration" },
    // Key management
    .{ .name = "expire", .summary = "Set a key's time to live in seconds", .since = "1.0.0", .group = "generic", .complexity = "O(1)" },
    .{ .name = "expireat", .summary = "Set the expiration for a key as a UNIX timestamp", .since = "1.2.0", .group = "generic", .complexity = "O(1)" },
    .{ .name = "pexpire", .summary = "Set a key's time to live in milliseconds", .since = "2.6.0", .group = "generic", .complexity = "O(1)" },
    .{ .name = "pexpireat", .summary = "Set the expiration for a key as a UNIX timestamp specified in milliseconds", .since = "2.6.0", .group = "generic", .complexity = "O(1)" },
    .{ .name = "ttl", .summary = "Get the time to live for a key in seconds", .since = "1.0.0", .group = "generic", .complexity = "O(1)" },
    .{ .name = "pttl", .summary = "Get the time to live for a key in milliseconds", .since = "2.6.0", .group = "generic", .complexity = "O(1)" },
    .{ .name = "expiretime", .summary = "Get the expiration Unix timestamp for a key", .since = "7.0.0", .group = "generic", .complexity = "O(1)" },
    .{ .name = "pexpiretime", .summary = "Get the expiration Unix timestamp for a key in milliseconds", .since = "7.0.0", .group = "generic", .complexity = "O(1)" },
    .{ .name = "persist", .summary = "Remove the expiration from a key", .since = "2.2.0", .group = "generic", .complexity = "O(1)" },
    .{ .name = "keys", .summary = "Find all keys matching the given pattern", .since = "1.0.0", .group = "generic", .complexity = "O(N) where N is the number of keys in the database" },
    .{ .name = "scan", .summary = "Incrementally iterate the keys space", .since = "2.8.0", .group = "generic", .complexity = "O(1) for every call. O(N) for a complete iteration" },
    .{ .name = "type", .summary = "Determine the type stored at key", .since = "1.0.0", .group = "generic", .complexity = "O(1)" },
    .{ .name = "rename", .summary = "Rename a key", .since = "1.0.0", .group = "generic", .complexity = "O(1)" },
    .{ .name = "renamenx", .summary = "Rename a key, only if the new key does not exist", .since = "1.0.0", .group = "generic", .complexity = "O(1)" },
    .{ .name = "randomkey", .summary = "Return a random key from the keyspace", .since = "1.0.0", .group = "generic", .complexity = "O(N) where N is the number of keys" },
    .{ .name = "unlink", .summary = "Delete a key asynchronously in another thread. Otherwise it is just as DEL, but non blocking", .since = "4.0.0", .group = "generic", .complexity = "O(1) for each key removed" },
    .{ .name = "copy", .summary = "Copy a key", .since = "6.2.0", .group = "generic", .complexity = "O(N) where N is the number of nested values" },
    .{ .name = "move", .summary = "Move a key to another database", .since = "1.0.0", .group = "generic", .complexity = "O(1)" },
    .{ .name = "dump", .summary = "Return a serialized version of the value stored at the specified key", .since = "2.6.0", .group = "generic", .complexity = "O(1) to access the key and additional O(N*M) to serialize" },
    .{ .name = "restore", .summary = "Create a key using the provided serialized value, previously obtained using DUMP", .since = "2.6.0", .group = "generic", .complexity = "O(1) to create the new key and additional O(N*M) to reconstruct the serialized value" },
    .{ .name = "touch", .summary = "Alters the last access time of a key(s)", .since = "3.2.1", .group = "generic", .complexity = "O(N) where N is the number of keys" },
    .{ .name = "object", .summary = "A container for object introspection commands", .since = "2.2.3", .group = "generic", .complexity = "O(1)" },
    .{ .name = "sort", .summary = "Sort the elements in a list, set or sorted set", .since = "1.0.0", .group = "generic", .complexity = "O(N+M*log(M)) where N is the number of elements and M the number of returned elements" },
    .{ .name = "sort_ro", .summary = "Sort the elements in a list, set or sorted set. Read-only variant of SORT", .since = "7.0.0", .group = "generic", .complexity = "O(N+M*log(M)) where N is the number of elements and M the number of returned elements" },
    .{ .name = "wait", .summary = "Wait for the synchronous replication of all the write commands sent in the context of the current connection", .since = "3.0.0", .group = "generic", .complexity = "O(1)" },
    .{ .name = "waitaof", .summary = "Wait until writes are synced to AOF and fsync'd to the disk", .since = "7.2.0", .group = "generic", .complexity = "O(1)" },
    // Pub/Sub
    .{ .name = "subscribe", .summary = "Listen for messages published to the given channels", .since = "2.0.0", .group = "pubsub", .complexity = "O(N) where N is the number of channels to subscribe" },
    .{ .name = "unsubscribe", .summary = "Stop listening for messages posted to the given channels", .since = "2.0.0", .group = "pubsub", .complexity = "O(N) where N is the number of clients to be unsubscribed" },
    .{ .name = "publish", .summary = "Post a message to a channel", .since = "2.0.0", .group = "pubsub", .complexity = "O(N+M) where N is the number of clients subscribed to the receiving channel and M is the total number of subscribed patterns" },
    .{ .name = "psubscribe", .summary = "Listen for messages published to channels matching the given patterns", .since = "2.0.0", .group = "pubsub", .complexity = "O(N) where N is the number of patterns the client is already subscribed to" },
    .{ .name = "punsubscribe", .summary = "Stop listening for messages posted to channels matching the given patterns", .since = "2.0.0", .group = "pubsub", .complexity = "O(N+M) where N is the number of patterns the client is already subscribed to and M is the number of total patterns subscribed in the system" },
    .{ .name = "pubsub", .summary = "A container for Pub/Sub commands", .since = "2.8.0", .group = "pubsub", .complexity = "O(N)" },
    .{ .name = "ssubscribe", .summary = "Listen for messages published to the given shard channels", .since = "7.0.0", .group = "pubsub", .complexity = "O(N) where N is the number of shard channels to subscribe" },
    .{ .name = "sunsubscribe", .summary = "Stop listening for messages posted to the given shard channels", .since = "7.0.0", .group = "pubsub", .complexity = "O(N) where N is the number of shard channels to unsubscribe" },
    .{ .name = "spublish", .summary = "Post a message to a shard channel", .since = "7.0.0", .group = "pubsub", .complexity = "O(N) where N is the number of clients subscribed to the receiving shard channel" },
    // Transactions
    .{ .name = "multi", .summary = "Mark the start of a transaction block", .since = "1.2.0", .group = "transactions", .complexity = "O(1)" },
    .{ .name = "exec", .summary = "Execute all commands issued after MULTI", .since = "1.2.0", .group = "transactions", .complexity = "Depends on commands in the transaction" },
    .{ .name = "discard", .summary = "Discard all commands issued after MULTI", .since = "2.0.0", .group = "transactions", .complexity = "O(N) where N is the number of commands in the transaction" },
    .{ .name = "watch", .summary = "Watch the given keys to determine execution of the MULTI/EXEC block", .since = "2.2.0", .group = "transactions", .complexity = "O(1) for every key" },
    .{ .name = "unwatch", .summary = "Forget about all watched keys", .since = "2.2.0", .group = "transactions", .complexity = "O(1)" },
    // Connection
    .{ .name = "ping", .summary = "Ping the server", .since = "1.0.0", .group = "connection", .complexity = "O(1)" },
    .{ .name = "echo", .summary = "Echo the given string", .since = "1.0.0", .group = "connection", .complexity = "O(1)" },
    .{ .name = "quit", .summary = "Close the connection", .since = "1.0.0", .group = "connection", .complexity = "O(1)", .doc_flags = "deprecated" },
    .{ .name = "select", .summary = "Change the selected database for the current connection", .since = "1.0.0", .group = "connection", .complexity = "O(1)" },
    .{ .name = "auth", .summary = "Authenticate to the server", .since = "1.0.0", .group = "connection", .complexity = "O(N) where N is the password length" },
    .{ .name = "reset", .summary = "Reset the connection", .since = "6.2.0", .group = "connection", .complexity = "O(1)" },
    .{ .name = "hello", .summary = "Handshake with Redis", .since = "6.0.0", .group = "connection", .complexity = "O(1)" },
    // Server
    .{ .name = "info", .summary = "Get information and statistics about the server", .since = "1.0.0", .group = "server", .complexity = "O(1)" },
    .{ .name = "dbsize", .summary = "Return the number of keys in the selected database", .since = "1.0.0", .group = "server", .complexity = "O(1)" },
    .{ .name = "flushdb", .summary = "Remove all keys from the current database", .since = "1.0.0", .group = "server", .complexity = "O(N) where N is the number of keys in the database" },
    .{ .name = "flushall", .summary = "Remove all keys from all databases", .since = "1.0.0", .group = "server", .complexity = "O(N) where N is the total number of keys in all databases" },
    .{ .name = "bgsave", .summary = "Asynchronously save the dataset to disk", .since = "1.0.0", .group = "server", .complexity = "O(1)" },
    .{ .name = "bgrewriteaof", .summary = "Asynchronously rewrite the append-only file", .since = "1.0.0", .group = "server", .complexity = "O(1)" },
    .{ .name = "save", .summary = "Synchronously save the dataset to disk", .since = "1.0.0", .group = "server", .complexity = "O(N)" },
    .{ .name = "lastsave", .summary = "Get the UNIX time stamp of the last successful save to disk", .since = "1.0.0", .group = "server", .complexity = "O(1)" },
    .{ .name = "shutdown", .summary = "Synchronously save the dataset to disk and then shut down the server", .since = "1.0.0", .group = "server", .complexity = "O(N)" },
    .{ .name = "time", .summary = "Return the current server time", .since = "2.6.0", .group = "server", .complexity = "O(1)" },
    .{ .name = "command", .summary = "Get array of Redis command details", .since = "2.8.13", .group = "server", .complexity = "O(N) where N is the total number of Redis commands" },
    .{ .name = "client", .summary = "A container for client connection commands", .since = "2.4.0", .group = "server", .complexity = "O(1)" },
    .{ .name = "config", .summary = "A container for server configuration commands", .since = "2.0.0", .group = "server", .complexity = "O(N) when called with a value" },
    .{ .name = "debug", .summary = "A container for debugging commands", .since = "1.0.0", .group = "server", .complexity = "Depends on subcommand" },
    .{ .name = "slowlog", .summary = "A container for slow log commands", .since = "2.2.12", .group = "server", .complexity = "O(1)" },
    .{ .name = "memory", .summary = "A container for memory introspection commands", .since = "4.0.0", .group = "server", .complexity = "Depends on subcommand" },
    .{ .name = "latency", .summary = "A container for latency diagnostics commands", .since = "2.8.13", .group = "server", .complexity = "O(1)" },
    .{ .name = "monitor", .summary = "Listen for all requests received by the server in real time", .since = "1.0.0", .group = "server", .complexity = "O(1)" },
    .{ .name = "acl", .summary = "A container for Access Control List commands", .since = "6.0.0", .group = "server", .complexity = "Depends on subcommand" },
    .{ .name = "module", .summary = "A container for module commands", .since = "4.0.0", .group = "server", .complexity = "O(1)" },
    .{ .name = "lolwut", .summary = "Display some computer art and the Redis version", .since = "5.0.0", .group = "server", .complexity = "Depends on version" },
    .{ .name = "swapdb", .summary = "Swaps two Redis databases", .since = "4.0.0", .group = "server", .complexity = "O(N) where N is the count of clients watching or blocking on keys from both databases" },
    .{ .name = "replicaof", .summary = "Make the server a replica of another instance, or promote it as master", .since = "5.0.0", .group = "server", .complexity = "O(1)" },
    .{ .name = "slaveof", .summary = "Make the server a replica of another instance, or promote it as master", .since = "1.0.0", .group = "server", .complexity = "O(1)", .doc_flags = "deprecated", .replaced_by = "replicaof" },
    .{ .name = "failover", .summary = "Start a coordinated failover between this server and one of its replicas", .since = "6.2.0", .group = "server", .complexity = "O(1)" },
    .{ .name = "role", .summary = "Return the role of the server in the context of replication", .since = "2.8.12", .group = "server", .complexity = "O(1)" },
    .{ .name = "cluster", .summary = "A container for cluster commands", .since = "3.0.0", .group = "cluster", .complexity = "O(1)" },
    .{ .name = "sentinel", .summary = "A container for Sentinel commands", .since = "2.8.4", .group = "server", .complexity = "O(1)" },
    // Scripting
    .{ .name = "eval", .summary = "Execute a Lua script server side", .since = "2.6.0", .group = "scripting", .complexity = "Depends on the script" },
    .{ .name = "evalsha", .summary = "Execute a Lua script server side", .since = "2.6.0", .group = "scripting", .complexity = "Depends on the script" },
    .{ .name = "eval_ro", .summary = "Execute a read-only Lua script server side", .since = "7.0.0", .group = "scripting", .complexity = "Depends on the script" },
    .{ .name = "evalsha_ro", .summary = "Execute a read-only Lua script server side", .since = "7.0.0", .group = "scripting", .complexity = "Depends on the script" },
    .{ .name = "script", .summary = "A container for Lua scripts management commands", .since = "2.6.0", .group = "scripting", .complexity = "Depends on subcommand" },
    .{ .name = "fcall", .summary = "Invoke a function", .since = "7.0.0", .group = "scripting", .complexity = "Depends on the function" },
    .{ .name = "fcall_ro", .summary = "Read-only variant of FCALL that cannot execute commands that modify data", .since = "7.0.0", .group = "scripting", .complexity = "Depends on the function" },
    .{ .name = "function", .summary = "A container for function commands", .since = "7.0.0", .group = "scripting", .complexity = "Depends on subcommand" },
    // Streams
    .{ .name = "xadd", .summary = "Appends a new entry to a stream", .since = "5.0.0", .group = "stream", .complexity = "O(1) when adding a new entry" },
    .{ .name = "xlen", .summary = "Return the number of entries in a stream", .since = "5.0.0", .group = "stream", .complexity = "O(1)" },
    .{ .name = "xrange", .summary = "Return a range of elements in a stream, with IDs matching the specified IDs interval", .since = "5.0.0", .group = "stream", .complexity = "O(N) where N is the number of elements" },
    .{ .name = "xrevrange", .summary = "Return a range of elements in a stream, with IDs matching the specified IDs interval, in reverse order", .since = "5.0.0", .group = "stream", .complexity = "O(N) where N is the number of elements returned" },
    .{ .name = "xread", .summary = "Return never seen elements in multiple streams, with IDs greater than the ones reported by the caller for each stream", .since = "5.0.0", .group = "stream", .complexity = "O(N) where N is the total number of elements returned" },
    .{ .name = "xdel", .summary = "Removes the specified entries from the stream", .since = "5.0.0", .group = "stream", .complexity = "O(1) for each single item to delete in the stream" },
    .{ .name = "xtrim", .summary = "Trims the stream to a given number of items, evicting older items", .since = "5.0.0", .group = "stream", .complexity = "O(N) where N is the number of evicted entries" },
    .{ .name = "xinfo", .summary = "A container for stream introspection commands", .since = "5.0.0", .group = "stream", .complexity = "O(N) where N is the number of entries for some subcommands" },
    .{ .name = "xgroup", .summary = "A container for consumer groups commands", .since = "5.0.0", .group = "stream", .complexity = "Depends on subcommand" },
    .{ .name = "xack", .summary = "Marks a pending message as correctly processed, effectively removing it from the pending entries list of the consumer group", .since = "5.0.0", .group = "stream", .complexity = "O(1) for each message ID processed" },
    .{ .name = "xclaim", .summary = "Changes the ownership of a pending message, so that the new owner is the consumer specified as the command argument", .since = "5.0.0", .group = "stream", .complexity = "O(log(N)) with N being the number of messages in the PEL" },
    .{ .name = "xautoclaim", .summary = "Changes the ownership of pending messages, so that the new owner is the consumer specified as the command argument", .since = "6.2.0", .group = "stream", .complexity = "O(1) if COUNT is small" },
    .{ .name = "xpending", .summary = "Return information and entries from a stream consumer group pending entries list", .since = "5.0.0", .group = "stream", .complexity = "O(N) with N being the number of elements returned" },
    .{ .name = "xreadgroup", .summary = "Return new or history entries from a stream consumer group", .since = "5.0.0", .group = "stream", .complexity = "O(M) with M being the number of elements returned per call" },
    .{ .name = "xsetid", .summary = "An internal command for replicating stream values", .since = "5.0.0", .group = "stream", .complexity = "O(1)" },
    // Bitmap
    .{ .name = "setbit", .summary = "Sets or clears the bit at offset in the string value stored at key", .since = "2.2.0", .group = "bitmap", .complexity = "O(1)" },
    .{ .name = "getbit", .summary = "Returns the bit value at offset in the string value stored at key", .since = "2.2.0", .group = "bitmap", .complexity = "O(1)" },
    .{ .name = "bitcount", .summary = "Count set bits in a string", .since = "2.6.0", .group = "bitmap", .complexity = "O(N)" },
    .{ .name = "bitop", .summary = "Perform bitwise operations between strings", .since = "2.6.0", .group = "bitmap", .complexity = "O(N)" },
    .{ .name = "bitpos", .summary = "Find first bit set or clear in a string", .since = "2.8.7", .group = "bitmap", .complexity = "O(N)" },
    .{ .name = "bitfield", .summary = "Perform arbitrary bitfield integer operations on strings", .since = "3.2.0", .group = "bitmap", .complexity = "O(1) for each subcommand specified" },
    .{ .name = "bitfield_ro", .summary = "Perform arbitrary bitfield integer operations on strings, read-only variant", .since = "6.0.0", .group = "bitmap", .complexity = "O(1) for each subcommand specified" },
    // HyperLogLog
    .{ .name = "pfadd", .summary = "Adds the specified elements to the specified HyperLogLog", .since = "2.8.9", .group = "hyperloglog", .complexity = "O(1) to add every element" },
    .{ .name = "pfcount", .summary = "Return the approximated cardinality of the set(s) observed by the HyperLogLog at key(s)", .since = "2.8.9", .group = "hyperloglog", .complexity = "O(1) for single key, O(N) for multiple keys" },
    .{ .name = "pfmerge", .summary = "Merge N different HyperLogLogs into a single one", .since = "2.8.9", .group = "hyperloglog", .complexity = "O(N) to merge N HyperLogLogs" },
    // Geospatial
    .{ .name = "geoadd", .summary = "Add one or more geospatial items in the geospatial index represented using a sorted set", .since = "3.2.0", .group = "geo", .complexity = "O(log(N)) for each item added" },
    .{ .name = "geodist", .summary = "Returns the distance between two members in the geospatial index represented by the sorted set", .since = "3.2.0", .group = "geo", .complexity = "O(log(N))" },
    .{ .name = "geohash", .summary = "Returns members of a geospatial index as standard geohash strings", .since = "3.2.0", .group = "geo", .complexity = "O(log(N)) for each member requested" },
    .{ .name = "geopos", .summary = "Returns longitude and latitude of members of a geospatial index", .since = "3.2.0", .group = "geo", .complexity = "O(N) where N is the number of members requested" },
    .{ .name = "georadius", .summary = "Query a sorted set representing a geospatial index to fetch members matching a given maximum distance from a point", .since = "3.2.0", .group = "geo", .complexity = "O(N+log(M)) where M is the number of elements inside the bounding box and N is the number of elements", .doc_flags = "deprecated", .replaced_by = "geosearch" },
    .{ .name = "georadiusbymember", .summary = "Query a sorted set representing a geospatial index to fetch members matching a given maximum distance from a member", .since = "3.2.0", .group = "geo", .complexity = "O(N+log(M)) where M is the number of elements inside the bounding box and N is the number of elements", .doc_flags = "deprecated", .replaced_by = "geosearch" },
    .{ .name = "geosearch", .summary = "Query a sorted set representing a geospatial index to fetch members inside an area of a box or a circle", .since = "6.2.0", .group = "geo", .complexity = "O(N+log(M)) where M is the number of elements in the geo index and N is the number of items being returned" },
    .{ .name = "geosearchstore", .summary = "Query a sorted set representing a geospatial index to fetch members inside an area of a box or a circle, and store the result in another key", .since = "6.2.0", .group = "geo", .complexity = "O(N+log(M)) where M is the number of elements in the geo index and N is the number of items being stored" },
    .{ .name = "georadius_ro", .summary = "A read-only variant for GEORADIUS", .since = "3.2.10", .group = "geo", .complexity = "O(N+log(M)) where M is the number of elements inside the bounding box and N is the number of elements", .doc_flags = "deprecated", .replaced_by = "geosearch" },
    .{ .name = "georadiusbymember_ro", .summary = "A read-only variant for GEORADIUSBYMEMBER", .since = "3.2.10", .group = "geo", .complexity = "O(N+log(M)) where M is the number of elements inside the bounding box and N is the number of elements", .doc_flags = "deprecated", .replaced_by = "geosearch" },
    // Cluster commands (additional)
    .{ .name = "asking", .summary = "Sent by cluster clients after an ASK redirect", .since = "3.0.0", .group = "cluster", .complexity = "O(1)" },
    .{ .name = "migrate", .summary = "Atomically transfer a key from a Redis instance to another one", .since = "2.6.0", .group = "generic", .complexity = "O(N) serialization complexity per key transferred" },
    .{ .name = "readonly", .summary = "Enables read queries for a connection to a cluster replica node", .since = "3.0.0", .group = "cluster", .complexity = "O(1)" },
    .{ .name = "readwrite", .summary = "Resets the connection cluster node to default read/write mode", .since = "3.0.0", .group = "cluster", .complexity = "O(1)" },
    // Generic key commands (Redis 8.x)
    .{ .name = "delex", .summary = "Conditionally delete a key based on value or digest comparison", .since = "8.4.0", .group = "generic", .complexity = "O(1) for IFEQ/IFNE, O(N) for IFDEQ/IFDNE" },
    .{ .name = "digest", .summary = "Get the hash digest for the value stored in a key", .since = "8.4.0", .group = "generic", .complexity = "O(N) where N is the size of the value" },
    .{ .name = "hotkeys", .summary = "Track and retrieve the hottest keys accessed by the server", .since = "8.0.0", .group = "server", .complexity = "O(N) for GET where N is the number of hot keys tracked" },
    .{ .name = "msetex", .summary = "Set multiple keys with a shared expiration time", .since = "8.0.0", .group = "string", .complexity = "O(N) where N is the number of keys to set" },
    // Vector Set commands (Redis 8.0+)
    .{ .name = "vadd", .summary = "Add a vector element to a vector set", .since = "8.0.0", .group = "vector_set", .complexity = "O(log(N))" },
    .{ .name = "vcard", .summary = "Return the number of elements in a vector set", .since = "8.0.0", .group = "vector_set", .complexity = "O(1)" },
    .{ .name = "vdim", .summary = "Return the dimension of vectors in a vector set", .since = "8.0.0", .group = "vector_set", .complexity = "O(1)" },
    .{ .name = "vemb", .summary = "Return the vector embedding for a given element", .since = "8.0.0", .group = "vector_set", .complexity = "O(1)" },
    .{ .name = "vgetattr", .summary = "Return an attribute of a vector set element", .since = "8.0.0", .group = "vector_set", .complexity = "O(1)" },
    .{ .name = "vinfo", .summary = "Return information about a vector set", .since = "8.0.0", .group = "vector_set", .complexity = "O(1)" },
    .{ .name = "vismember", .summary = "Determine if an element is a member of a vector set", .since = "8.0.0", .group = "vector_set", .complexity = "O(1)" },
    .{ .name = "vlinks", .summary = "Return the HNSW graph neighbors for a given element", .since = "8.0.0", .group = "vector_set", .complexity = "O(M) where M is the number of neighbors" },
    .{ .name = "vrandmember", .summary = "Return one or more random elements from a vector set", .since = "8.0.0", .group = "vector_set", .complexity = "O(N) where N is the number of elements returned" },
    .{ .name = "vrange", .summary = "Return elements from a vector set sorted by similarity", .since = "8.0.0", .group = "vector_set", .complexity = "O(N*log(N))" },
    .{ .name = "vrem", .summary = "Remove one or more elements from a vector set", .since = "8.0.0", .group = "vector_set", .complexity = "O(M*log(N)) where M is the number of elements removed" },
    .{ .name = "vsetattr", .summary = "Set the attribute blob for a vector set element", .since = "8.0.0", .group = "vector_set", .complexity = "O(1)" },
    .{ .name = "vsim", .summary = "Return elements similar to a given vector or element", .since = "8.0.0", .group = "vector_set", .complexity = "O(log(N))" },
    // Stream commands (Redis 8.x)
    .{ .name = "xackdel", .summary = "Acknowledge and delete entries from a stream consumer group", .since = "8.2.0", .group = "stream", .complexity = "O(M) where M is the number of IDs being acknowledged and deleted" },
    .{ .name = "xcfgset", .summary = "Set configuration parameters for a stream", .since = "8.6.0", .group = "stream", .complexity = "O(1)" },
    .{ .name = "xdelex", .summary = "Delete stream entries with consumer group reference handling", .since = "8.2.0", .group = "stream", .complexity = "O(M) where M is the number of IDs deleted" },
    // Bloom Filter commands (RedisBloom module)
    .{ .name = "bf.reserve", .summary = "Creates a Bloom Filter with the given parameters", .since = "1.0.0", .group = "bloom_filter", .complexity = "O(1)" },
    .{ .name = "bf.add", .summary = "Adds an item to a Bloom Filter", .since = "1.0.0", .group = "bloom_filter", .complexity = "O(k) where k is the number of hash functions" },
    .{ .name = "bf.madd", .summary = "Adds one or more items to a Bloom Filter and creates it if it does not exist", .since = "1.0.0", .group = "bloom_filter", .complexity = "O(k*n) where k is the number of hash functions and n is the number of items" },
    .{ .name = "bf.exists", .summary = "Determines whether a given item was added to a Bloom Filter", .since = "1.0.0", .group = "bloom_filter", .complexity = "O(k) where k is the number of hash functions" },
    .{ .name = "bf.mexists", .summary = "Determines whether one or more items were added to a Bloom Filter", .since = "1.0.0", .group = "bloom_filter", .complexity = "O(k*n) where k is the number of hash functions and n is the number of items" },
    .{ .name = "bf.insert", .summary = "Adds one or more items to a Bloom Filter", .since = "1.0.0", .group = "bloom_filter", .complexity = "O(k*n) where k is the number of hash functions and n is the number of items" },
    .{ .name = "bf.info", .summary = "Returns information about a Bloom Filter", .since = "1.0.0", .group = "bloom_filter", .complexity = "O(1)" },
    .{ .name = "bf.card", .summary = "Returns the cardinality of a Bloom filter", .since = "2.7.7", .group = "bloom_filter", .complexity = "O(1)" },
    .{ .name = "bf.scandump", .summary = "Begins an incremental save of the Bloom filter", .since = "1.0.0", .group = "bloom_filter", .complexity = "O(n) where n is the capacity" },
    .{ .name = "bf.loadchunk", .summary = "Restores a filter previously saved using SCANDUMP", .since = "1.0.0", .group = "bloom_filter", .complexity = "O(n) where n is the capacity" },
    // Cuckoo Filter commands (RedisBloom module)
    .{ .name = "cf.reserve", .summary = "Creates an empty Cuckoo Filter with the specified capacity", .since = "1.0.0", .group = "cuckoo_filter", .complexity = "O(1)" },
    .{ .name = "cf.add", .summary = "Adds an item to a Cuckoo Filter", .since = "1.0.0", .group = "cuckoo_filter", .complexity = "O(k) where k is the number of hash functions" },
    .{ .name = "cf.addnx", .summary = "Adds an item to a Cuckoo Filter only if it does not exist", .since = "1.0.0", .group = "cuckoo_filter", .complexity = "O(k) where k is the number of hash functions" },
    .{ .name = "cf.exists", .summary = "Checks if an item was added to a Cuckoo Filter", .since = "1.0.0", .group = "cuckoo_filter", .complexity = "O(k) where k is the number of hash functions" },
    .{ .name = "cf.mexists", .summary = "Checks if one or more items were added to a Cuckoo Filter", .since = "1.0.0", .group = "cuckoo_filter", .complexity = "O(k*n) where k is the number of hash functions and n is the number of items" },
    .{ .name = "cf.del", .summary = "Deletes an item from a Cuckoo Filter", .since = "1.0.0", .group = "cuckoo_filter", .complexity = "O(k) where k is the number of hash functions" },
    .{ .name = "cf.count", .summary = "Returns the number of times an item may be in the filter", .since = "1.0.0", .group = "cuckoo_filter", .complexity = "O(k) where k is the number of hash functions" },
    .{ .name = "cf.insert", .summary = "Adds one or more items to a Cuckoo Filter", .since = "1.0.0", .group = "cuckoo_filter", .complexity = "O(n*k) where n is the number of items and k is the number of hash functions" },
    .{ .name = "cf.insertnx", .summary = "Adds one or more items to a Cuckoo Filter only if they do not exist", .since = "1.0.0", .group = "cuckoo_filter", .complexity = "O(n*k) where n is the number of items and k is the number of hash functions" },
    .{ .name = "cf.info", .summary = "Returns information about a Cuckoo Filter", .since = "1.0.0", .group = "cuckoo_filter", .complexity = "O(1)" },
    .{ .name = "cf.scandump", .summary = "Begins an incremental save of the Cuckoo filter", .since = "1.0.0", .group = "cuckoo_filter", .complexity = "O(n) where n is the filter size" },
    .{ .name = "cf.loadchunk", .summary = "Restores a filter previously saved using SCANDUMP", .since = "1.0.0", .group = "cuckoo_filter", .complexity = "O(n) where n is the filter size" },
    // Count-Min Sketch commands (RedisBloom module)
    .{ .name = "cms.initbydim", .summary = "Initializes a Count-Min Sketch to dimensions specified by user", .since = "2.0.0", .group = "cms", .complexity = "O(1)" },
    .{ .name = "cms.initbyprob", .summary = "Initializes a Count-Min Sketch to accommodate requested tolerances", .since = "2.0.0", .group = "cms", .complexity = "O(1)" },
    .{ .name = "cms.incrby", .summary = "Increases the count of one or more items by increment", .since = "2.0.0", .group = "cms", .complexity = "O(n*k) where n is the number of items and k is the number of hash functions" },
    .{ .name = "cms.query", .summary = "Returns the count for one or more items in a sketch", .since = "2.0.0", .group = "cms", .complexity = "O(n*k) where n is the number of items and k is the number of hash functions" },
    .{ .name = "cms.merge", .summary = "Merges several sketches into one sketch", .since = "2.0.0", .group = "cms", .complexity = "O(n*k) where n is the number of sketches and k is the number of hash functions" },
    .{ .name = "cms.info", .summary = "Returns width, depth and total count of the sketch", .since = "2.0.0", .group = "cms", .complexity = "O(1)" },
    // TopK commands (RedisBloom module)
    .{ .name = "topk.reserve", .summary = "Initializes a TopK with the specified number of top occurring items to keep", .since = "2.0.0", .group = "topk", .complexity = "O(k) where k is the number of top occurring items to keep" },
    .{ .name = "topk.add", .summary = "Adds one or more items to a TopK Filter", .since = "2.0.0", .group = "topk", .complexity = "O(n*k) where n is the number of items and k is the number of hash functions" },
    .{ .name = "topk.incrby", .summary = "Increases the count of one or more items by increment", .since = "2.0.0", .group = "topk", .complexity = "O(n*k) where n is the number of items and k is the number of hash functions" },
    .{ .name = "topk.query", .summary = "Checks whether an item is one of TopK items", .since = "2.0.0", .group = "topk", .complexity = "O(k) where k is the number of top occurring items" },
    .{ .name = "topk.count", .summary = "Returns count for one or more items in a TopK sketch", .since = "2.0.0", .group = "topk", .complexity = "O(n) where n is the number of items" },
    .{ .name = "topk.list", .summary = "Return full list of items in Top K list", .since = "2.0.0", .group = "topk", .complexity = "O(k) where k is the number of top occurring items" },
    .{ .name = "topk.info", .summary = "Returns number of required items (k), width, depth and decay values", .since = "2.0.0", .group = "topk", .complexity = "O(1)" },
    // T-Digest commands (RedisBloom module)
    .{ .name = "tdigest.create", .summary = "Allocate the memory and initialize the t-digest", .since = "2.4.0", .group = "tdigest", .complexity = "O(1)" },
    .{ .name = "tdigest.add", .summary = "Adds one or more samples to a t-digest sketch", .since = "2.4.0", .group = "tdigest", .complexity = "O(N) where N is the number of samples to add" },
    .{ .name = "tdigest.reset", .summary = "Reset the sketch to zero - as if it was just created", .since = "2.4.0", .group = "tdigest", .complexity = "O(1)" },
    .{ .name = "tdigest.merge", .summary = "Merges multiple t-digest sketches into one", .since = "2.4.0", .group = "tdigest", .complexity = "O(N) where N is the number of samples across all sketches" },
    .{ .name = "tdigest.quantile", .summary = "Returns, for each input fraction, an estimation of the value with that fraction of all observations equal or less than it", .since = "2.4.0", .group = "tdigest", .complexity = "O(1)" },
    .{ .name = "tdigest.cdf", .summary = "Returns the fraction of all observations which are less than or equal to the passed value", .since = "2.4.0", .group = "tdigest", .complexity = "O(1)" },
    .{ .name = "tdigest.min", .summary = "Returns the minimum observation value from the sketch", .since = "2.4.0", .group = "tdigest", .complexity = "O(1)" },
    .{ .name = "tdigest.max", .summary = "Returns the maximum observation value from the sketch", .since = "2.4.0", .group = "tdigest", .complexity = "O(1)" },
    .{ .name = "tdigest.rank", .summary = "Retrieve the estimated rank of value (the number of observations in the sketch that are smaller than value + half the number of observations that are equal to value)", .since = "2.4.0", .group = "tdigest", .complexity = "O(1)" },
    .{ .name = "tdigest.revrank", .summary = "Retrieve the estimated rank of value from the right side (the number of observations in the sketch that are larger than value + half the number of observations that are equal to value)", .since = "2.4.0", .group = "tdigest", .complexity = "O(1)" },
    .{ .name = "tdigest.byrank", .summary = "Retrieve an estimation of the value with the given rank", .since = "2.4.0", .group = "tdigest", .complexity = "O(1)" },
    .{ .name = "tdigest.byrevrank", .summary = "Retrieve an estimation of the value with the given reverse rank", .since = "2.4.0", .group = "tdigest", .complexity = "O(1)" },
    .{ .name = "tdigest.info", .summary = "Returns information and statistics about a t-digest sketch", .since = "2.4.0", .group = "tdigest", .complexity = "O(1)" },
    .{ .name = "tdigest.trimmed_mean", .summary = "Returns an estimation of the mean value from the sketch, excluding observation values outside the low and high cutoff quantiles", .since = "2.4.0", .group = "tdigest", .complexity = "O(1)" },
    // JSON commands (RedisJSON module)
    .{ .name = "json.set", .summary = "Sets the JSON value at path in each key", .since = "1.0.0", .group = "json", .complexity = "O(M+N) where M is the original size and N is the new size" },
    .{ .name = "json.get", .summary = "Return the value at path in JSON serialized form", .since = "1.0.0", .group = "json", .complexity = "O(N) when path is evaluated to a single value, O(N) when path is evaluated to multiple values" },
    .{ .name = "json.del", .summary = "Delete a value", .since = "1.0.0", .group = "json", .complexity = "O(N) where N is the size of the deleted value" },
    .{ .name = "json.forget", .summary = "Delete a value (alias for JSON.DEL)", .since = "1.0.0", .group = "json", .complexity = "O(N) where N is the size of the deleted value", .doc_flags = "deprecated", .replaced_by = "json.del" },
    .{ .name = "json.type", .summary = "Report the type of JSON value at path", .since = "1.0.0", .group = "json", .complexity = "O(1) when path is evaluated to a single value, O(N) when path is evaluated to multiple values" },
    .{ .name = "json.mget", .summary = "Returns the values at path from multiple key arguments", .since = "1.0.0", .group = "json", .complexity = "O(M*N) where M is the number of keys and N is the size of the value" },
    .{ .name = "json.mset", .summary = "Sets or updates the JSON value of one or more keys", .since = "2.6.0", .group = "json", .complexity = "O(M+N) where M is the original size and N is the new size" },
    .{ .name = "json.numincrby", .summary = "Increment the number value stored at path by a value", .since = "1.0.0", .group = "json", .complexity = "O(1) when path is evaluated to a single value, O(N) when path is evaluated to multiple values" },
    .{ .name = "json.nummultby", .summary = "Multiply the number value stored at path by a value", .since = "1.0.0", .group = "json", .complexity = "O(1) when path is evaluated to a single value, O(N) when path is evaluated to multiple values", .doc_flags = "deprecated", .replaced_by = "json.numincrby" },
    .{ .name = "json.strappend", .summary = "Append a string to the string values at path", .since = "1.0.0", .group = "json", .complexity = "O(1) when path is evaluated to a single value, O(N) when path is evaluated to multiple values" },
    .{ .name = "json.strlen", .summary = "Report the length of the JSON String at path in each path", .since = "1.0.0", .group = "json", .complexity = "O(1) when path is evaluated to a single value, O(N) when path is evaluated to multiple values" },
    .{ .name = "json.toggle", .summary = "Toggle a Boolean value stored at path", .since = "2.0.0", .group = "json", .complexity = "O(1) when path is evaluated to a single value, O(N) when path is evaluated to multiple values" },
    .{ .name = "json.clear", .summary = "Clear container values (arrays/objects) and set numeric values to 0", .since = "2.0.0", .group = "json", .complexity = "O(N) where N is the number of values in the key" },
    .{ .name = "json.arrappend", .summary = "Append the json values into the array at path after the last element in it", .since = "1.0.0", .group = "json", .complexity = "O(1) when path is evaluated to a single value, O(N) when path is evaluated to multiple values" },
    .{ .name = "json.arrindex", .summary = "Search for the first occurrence of a JSON scalar value in an array", .since = "1.0.0", .group = "json", .complexity = "O(N) where N is the size of the array" },
    .{ .name = "json.arrinsert", .summary = "Insert the json-values into the array at path before the index", .since = "1.0.0", .group = "json", .complexity = "O(N) where N is the size of the array" },
    .{ .name = "json.arrlen", .summary = "Report the length of the JSON Array at path in each path", .since = "1.0.0", .group = "json", .complexity = "O(1) when path is evaluated to a single value, O(N) when path is evaluated to multiple values" },
    .{ .name = "json.arrpop", .summary = "Remove and return element from the index in the array", .since = "1.0.0", .group = "json", .complexity = "O(N) where N is the size of the array" },
    .{ .name = "json.arrtrim", .summary = "Trim an array so that it contains only the specified inclusive range of elements", .since = "1.0.0", .group = "json", .complexity = "O(N) where N is the size of the array" },
    .{ .name = "json.objkeys", .summary = "Return the keys in the object that's referenced by path", .since = "1.0.0", .group = "json", .complexity = "O(1) when path is evaluated to a single value, O(N) when path is evaluated to multiple values" },
    .{ .name = "json.objlen", .summary = "Report the number of keys in the JSON Object at path in each path", .since = "1.0.0", .group = "json", .complexity = "O(1) when path is evaluated to a single value, O(N) when path is evaluated to multiple values" },
    .{ .name = "json.resp", .summary = "Return the JSON in path in Redis Serialization Protocol (RESP)", .since = "1.0.0", .group = "json", .complexity = "O(N) where N is the size of the JSON value" },
    .{ .name = "json.merge", .summary = "Merge a given JSON value into matching paths", .since = "2.6.0", .group = "json", .complexity = "O(M+N) where M is the size of the original value and N is the size of the value to merge" },
    .{ .name = "json.debug", .summary = "A container for JSON DEBUG commands", .since = "1.0.0", .group = "json", .complexity = "O(1)" },
    // Search commands (RediSearch module)
    .{ .name = "ft.create", .summary = "Create an index with the given spec", .since = "1.0.0", .group = "search", .complexity = "O(1)" },
    .{ .name = "ft._list", .summary = "Return a list of all existing indexes", .since = "2.0.0", .group = "search", .complexity = "O(1)" },
    .{ .name = "ft.dropindex", .summary = "Delete an index", .since = "2.0.0", .group = "search", .complexity = "O(1) or O(N) if DD option is used" },
    .{ .name = "ft.info", .summary = "Return information and statistics on the index", .since = "1.0.0", .group = "search", .complexity = "O(1)" },
    .{ .name = "ft.alter", .summary = "Add a new field to the index", .since = "1.0.0", .group = "search", .complexity = "O(1)" },
    .{ .name = "ft.search", .summary = "Search the index with a textual query, returning either documents or just ids", .since = "1.0.0", .group = "search", .complexity = "O(N)" },
    .{ .name = "ft.aggregate", .summary = "Run a search query on an index, and perform aggregate transformations on the results", .since = "1.1.0", .group = "search", .complexity = "O(1)" },
    .{ .name = "ft.explain", .summary = "Return the execution plan for a complex query", .since = "1.0.0", .group = "search", .complexity = "O(1)" },
    .{ .name = "ft.explaincli", .summary = "Return the execution plan for a complex query but formatted for display", .since = "1.0.0", .group = "search", .complexity = "O(1)" },
    .{ .name = "ft.profile", .summary = "Apply FT.SEARCH or FT.AGGREGATE command to collect performance details", .since = "2.2.0", .group = "search", .complexity = "O(N)" },
    .{ .name = "ft.spellcheck", .summary = "Perform spelling correction on a query", .since = "1.4.0", .group = "search", .complexity = "O(1)" },
    .{ .name = "ft.cursor", .summary = "A container for cursor management commands", .since = "1.1.0", .group = "search", .complexity = "O(1)" },
    .{ .name = "ft.aliasadd", .summary = "Add an alias to an index", .since = "1.0.0", .group = "search", .complexity = "O(1)" },
    .{ .name = "ft.aliasdel", .summary = "Remove an alias from an index", .since = "1.0.0", .group = "search", .complexity = "O(1)" },
    .{ .name = "ft.aliasupdate", .summary = "Add or update an alias to an index", .since = "2.0.0", .group = "search", .complexity = "O(1)" },
    .{ .name = "ft.dictadd", .summary = "Add terms to a dictionary", .since = "1.4.0", .group = "search", .complexity = "O(1)" },
    .{ .name = "ft.dictdel", .summary = "Delete terms from a dictionary", .since = "1.4.0", .group = "search", .complexity = "O(1)" },
    .{ .name = "ft.dictdump", .summary = "Dump all terms in the given dictionary", .since = "1.4.0", .group = "search", .complexity = "O(N) where N is the size of the dictionary" },
    .{ .name = "ft.syndump", .summary = "Dump the contents of a synonym group", .since = "1.2.0", .group = "search", .complexity = "O(1)" },
    .{ .name = "ft.synupdate", .summary = "Update a synonym group", .since = "1.2.0", .group = "search", .complexity = "O(1)" },
    .{ .name = "ft.sugadd", .summary = "Add a suggestion string to an auto-complete suggestion dictionary", .since = "1.0.0", .group = "search", .complexity = "O(1)" },
    .{ .name = "ft.sugget", .summary = "Get completion suggestions for a prefix", .since = "1.0.0", .group = "search", .complexity = "O(1)" },
    .{ .name = "ft.suglen", .summary = "Get the size of an auto-complete suggestion dictionary", .since = "1.0.0", .group = "search", .complexity = "O(1)" },
    .{ .name = "ft.sugdel", .summary = "Delete a string from a suggestion index", .since = "1.0.0", .group = "search", .complexity = "O(1)" },
    .{ .name = "ft.tagvals", .summary = "Return a list of all distinct values indexed in a Tag field", .since = "1.0.0", .group = "search", .complexity = "O(N)" },
    .{ .name = "ft.config", .summary = "A container for FT configuration commands", .since = "1.0.0", .group = "search", .complexity = "O(1)" },
    .{ .name = "ft.hybrid", .summary = "Search an index with both vector and text/tag/numeric criteria", .since = "2.4.0", .group = "search", .complexity = "O(N)" },
    // Time Series commands (RedisTimeSeries module)
    .{ .name = "ts.create", .summary = "Create a new time series", .since = "1.0.0", .group = "timeseries", .complexity = "O(1)" },
    .{ .name = "ts.alter", .summary = "Update the retention, chunk size, duplicate policy, and labels of an existing time series", .since = "1.0.0", .group = "timeseries", .complexity = "O(N) where N is the number of labels" },
    .{ .name = "ts.add", .summary = "Append a sample to a time series", .since = "1.0.0", .group = "timeseries", .complexity = "O(M) where M is the number of compaction rules or O(R) where R is the number of downsampled time series" },
    .{ .name = "ts.madd", .summary = "Append new samples to one or more time series", .since = "1.0.0", .group = "timeseries", .complexity = "O(N*M) where N is the number of samples and M is the number of compaction rules" },
    .{ .name = "ts.incrby", .summary = "Increase the value of the sample with the maximum existing timestamp, or create a new sample with a value equal to the value of the sample with the maximum existing timestamp with a given increment", .since = "1.0.0", .group = "timeseries", .complexity = "O(M) where M is the number of compaction rules" },
    .{ .name = "ts.decrby", .summary = "Decrease the value of the sample with the maximum existing timestamp, or create a new sample with a value equal to the value of the sample with the maximum existing timestamp with a given decrement", .since = "1.0.0", .group = "timeseries", .complexity = "O(M) where M is the number of compaction rules" },
    .{ .name = "ts.del", .summary = "Delete all samples between two timestamps for a given time series", .since = "1.6.0", .group = "timeseries", .complexity = "O(N) where N is the number of data points that lie within the range" },
    .{ .name = "ts.get", .summary = "Get the sample with the highest timestamp from a given time series", .since = "1.0.0", .group = "timeseries", .complexity = "O(1)" },
    .{ .name = "ts.info", .summary = "Return information and statistics on the time series", .since = "1.0.0", .group = "timeseries", .complexity = "O(1)" },
    .{ .name = "ts.mget", .summary = "Return the last samples matching the specific filter", .since = "1.0.0", .group = "timeseries", .complexity = "O(N) where N is the number of time-series that match the filters" },
    .{ .name = "ts.range", .summary = "Query a range in forward direction", .since = "1.0.0", .group = "timeseries", .complexity = "O(T/C) where T is the number of data points and C is the chunk size" },
    .{ .name = "ts.revrange", .summary = "Query a range in reverse direction", .since = "1.1.0", .group = "timeseries", .complexity = "O(T/C) where T is the number of data points and C is the chunk size" },
    .{ .name = "ts.mrange", .summary = "Query a range across multiple time series by filters in forward direction", .since = "1.0.0", .group = "timeseries", .complexity = "O(N) where N is the number of data points" },
    .{ .name = "ts.mrevrange", .summary = "Query a range across multiple time series by filters in reverse direction", .since = "1.1.0", .group = "timeseries", .complexity = "O(N) where N is the number of data points" },
    .{ .name = "ts.queryindex", .summary = "Query all time series keys matching a filter list", .since = "1.0.0", .group = "timeseries", .complexity = "O(N) where N is the number of time-series that match the filters" },
    .{ .name = "ts.createrule", .summary = "Create a compaction rule", .since = "1.0.0", .group = "timeseries", .complexity = "O(1)" },
    .{ .name = "ts.deleterule", .summary = "Delete a compaction rule", .since = "1.0.0", .group = "timeseries", .complexity = "O(1)" },
};

/// COMMAND DOCS [command-name [command-name ...]] — Return documentation for commands (Redis 7.0+)
/// RESP2: flat array *N (name, doc_entry alternating).
/// RESP3: map %N (name → doc_entry map).
pub fn cmdCommandDocs(allocator: std.mem.Allocator, args: []const []const u8, protocol_version: RespProtocol) ![]const u8 {
    const resp3 = protocol_version == .RESP3;
    var buf = std.ArrayList(u8).empty;
    errdefer buf.deinit(allocator);

    if (args.len == 0) {
        // Return docs for all commands
        const count = COMMAND_DOCS.len;
        if (resp3) {
            try buf.print(allocator, "%{d}\r\n", .{count});
        } else {
            try buf.print(allocator, "*{d}\r\n", .{count * 2});
        }
        for (COMMAND_DOCS) |doc| {
            try writeBulkString(allocator, &buf, doc.name);
            try writeDocEntry(allocator, &buf, doc, resp3);
        }
    } else {
        // Count found commands
        var found_count: usize = 0;
        for (args) |arg| {
            for (COMMAND_DOCS) |doc| {
                if (std.ascii.eqlIgnoreCase(doc.name, arg)) {
                    found_count += 1;
                    break;
                }
            }
        }
        if (resp3) {
            try buf.print(allocator, "%{d}\r\n", .{found_count});
        } else {
            try buf.print(allocator, "*{d}\r\n", .{found_count * 2});
        }
        for (args) |arg| {
            for (COMMAND_DOCS) |doc| {
                if (std.ascii.eqlIgnoreCase(doc.name, arg)) {
                    try writeBulkString(allocator, &buf, doc.name);
                    try writeDocEntry(allocator, &buf, doc, resp3);
                    break;
                }
            }
        }
    }

    return buf.toOwnedSlice(allocator);
}

/// Write a single command doc entry.
/// RESP2: flat array *N (2 elements per field-value pair).
/// RESP3: map %M (M = number of field-value pairs).
fn writeDocEntry(allocator: std.mem.Allocator, buf: *std.ArrayList(u8), doc: CommandDoc, resp3: bool) !void {
    // Count pairs (summary, since, group, complexity always; doc_flags, replaced_by optional; arguments always)
    var pair_count: usize = 5; // summary, since, group, complexity, arguments
    if (doc.doc_flags.len > 0) pair_count += 1;
    if (doc.replaced_by.len > 0) pair_count += 1;

    if (resp3) {
        try buf.print(allocator, "%{d}\r\n", .{pair_count});
    } else {
        try buf.print(allocator, "*{d}\r\n", .{pair_count * 2});
    }

    // summary
    try writeBulkString(allocator, buf, "summary");
    try writeBulkString(allocator, buf, doc.summary);
    // since
    try writeBulkString(allocator, buf, "since");
    try writeBulkString(allocator, buf, doc.since);
    // group
    try writeBulkString(allocator, buf, "group");
    try writeBulkString(allocator, buf, doc.group);
    // complexity
    try writeBulkString(allocator, buf, "complexity");
    try writeBulkString(allocator, buf, doc.complexity);
    // doc_flags (optional)
    if (doc.doc_flags.len > 0) {
        try writeBulkString(allocator, buf, "doc_flags");
        try writeBulkString(allocator, buf, doc.doc_flags);
    }
    // replaced_by (optional)
    if (doc.replaced_by.len > 0) {
        try writeBulkString(allocator, buf, "replaced_by");
        try writeBulkString(allocator, buf, doc.replaced_by);
    }
    // arguments (empty array — full argument spec is complex)
    try writeBulkString(allocator, buf, "arguments");
    try buf.appendSlice(allocator, "*0\r\n");
}

/// COMMAND HELP - Show help for COMMAND
pub fn cmdCommandHelp(allocator: std.mem.Allocator) ![]const u8 {
    var buf = std.ArrayList(u8).empty;
    errdefer buf.deinit(allocator);

    const help_lines = [_][]const u8{
        "COMMAND - Return all commands",
        "COMMAND COUNT - Return number of commands",
        "COMMAND INFO <command> [<command> ...] - Return command details",
        "COMMAND GETKEYS <command> [<arg> ...] - Extract keys from command",
        "COMMAND GETKEYSANDFLAGS <command> [<arg> ...] - Extract keys and access flags (Redis 7.0+)",
        "COMMAND LIST [FILTERBY (ACLCAT <cat> | PATTERN <pat> | MODULE <mod>)] - List command names (Redis 7.0+)",
        "COMMAND DOCS [<command> ...] - Return documentation for commands (Redis 7.0+)",
        "COMMAND HELP - This help message",
    };

    try buf.append(allocator, '*');
    try buf.print(allocator, "{d}", .{help_lines.len});
    try buf.appendSlice(allocator, "\r\n");

    for (help_lines) |line| {
        try writeBulkString(allocator, &buf, line);
    }

    return buf.toOwnedSlice(allocator);
}

/// The description that COMMAND INFO gives: name, arity, flags, places of the keys, categories, and
/// then tips, key specifications and subcommands, which this server does not tell.
fn writeCommandInfo(
    gpa: std.mem.Allocator,
    reply: *std.ArrayList(u8),
    command: *const command_table.Command,
    protocol: RespProtocol,
) !void {
    try reply.appendSlice(gpa, "*10\r\n");
    try writeBulkString(gpa, reply, command.name);
    try reply.print(gpa, ":{d}\r\n", .{command.arity});
    try writeWords(gpa, reply, command.flags, protocol);
    for ([_]i32{ command.first_key, command.last_key, command.step }) |place| {
        try reply.print(gpa, ":{d}\r\n", .{place});
    }
    try writeWords(gpa, reply, command.categories, protocol);
    for (0..3) |_| try reply.appendSlice(gpa, "*0\r\n");
}

fn writeWords(
    gpa: std.mem.Allocator,
    reply: *std.ArrayList(u8),
    words: []const []const u8,
    protocol: RespProtocol,
) !void {
    const kind: u8 = if (protocol == .RESP3) '~' else '*';
    try reply.print(gpa, "{c}{d}\r\n", .{ kind, words.len });
    for (words) |word| try reply.print(gpa, "+{s}\r\n", .{word});
}

/// Write a bulk string to buffer
fn writeBulkString(allocator: std.mem.Allocator, buf: *std.ArrayList(u8), str: []const u8) !void {
    try buf.append(allocator, '$');
    try buf.print(allocator, "{d}", .{str.len});
    try buf.appendSlice(allocator, "\r\n");
    try buf.appendSlice(allocator, str);
    try buf.appendSlice(allocator, "\r\n");
}

/// Simple glob pattern matching (supports * only)
fn matchesPattern(name: []const u8, pattern: []const u8) bool {
    if (std.mem.find(u8, pattern, "*") == null) {
        return std.ascii.eqlIgnoreCase(name, pattern);
    }

    var pat_idx: usize = 0;
    var name_idx: usize = 0;

    while (pat_idx < pattern.len and name_idx < name.len) {
        if (pattern[pat_idx] == '*') {
            if (pat_idx == pattern.len - 1) return true;
            pat_idx += 1;
            while (name_idx < name.len) {
                if (matchesPattern(name[name_idx..], pattern[pat_idx..])) return true;
                name_idx += 1;
            }
            return false;
        }
        if (std.ascii.toLower(pattern[pat_idx]) != std.ascii.toLower(name[name_idx])) {
            return false;
        }
        pat_idx += 1;
        name_idx += 1;
    }

    return pat_idx == pattern.len and name_idx == name.len;
}

// Unit tests
test "command metadata" {
    const expect = std.testing.expect;

    // Verify all commands have valid metadata
    for (command_table.all) |cmd| {
        try expect(cmd.name.len > 0);
        try expect(cmd.arity != 0);
    }
}

test "COMMAND INFO - returns 10-element format for Redis 7.0+" {
    const allocator = std.testing.allocator;

    const args = [_][]const u8{"get"};
    const result = try cmdCommandInfo(allocator, &args, .RESP2);
    defer allocator.free(result);

    // Outer array: *1 (one command result)
    try std.testing.expect(std.mem.startsWith(u8, result, "*1\r\n"));
    // Inner: *10 (10 elements per command)
    try std.testing.expect(std.mem.find(u8, result, "*10\r\n") != null);
    // Element 1: name as bulk string
    try std.testing.expect(std.mem.find(u8, result, "$3\r\nget\r\n") != null);
    // Element 8-10: trailing empty arrays for tips/key_specs/subcommands
    try std.testing.expect(std.mem.find(u8, result, "*0\r\n") != null);
}

test "COMMAND INFO - flags as simple strings with + prefix" {
    const allocator = std.testing.allocator;

    const args = [_][]const u8{"get"};
    const result = try cmdCommandInfo(allocator, &args, .RESP2);
    defer allocator.free(result);

    // Flags should use simple string format (+readonly, +fast)
    try std.testing.expect(std.mem.find(u8, result, "+readonly\r\n") != null);
    try std.testing.expect(std.mem.find(u8, result, "+fast\r\n") != null);
}

test "COMMAND INFO - acl_categories populated" {
    const allocator = std.testing.allocator;

    // GET command should have @read and @string categories
    const get_args = [_][]const u8{"get"};
    const get_result = try cmdCommandInfo(allocator, &get_args, .RESP2);
    defer allocator.free(get_result);
    try std.testing.expect(std.mem.find(u8, get_result, "@read") != null);
    try std.testing.expect(std.mem.find(u8, get_result, "@string") != null);

    // SET command should have @write
    const set_args = [_][]const u8{"set"};
    const set_result = try cmdCommandInfo(allocator, &set_args, .RESP2);
    defer allocator.free(set_result);
    try std.testing.expect(std.mem.find(u8, set_result, "@write") != null);
}

test "COMMAND INFO - write command has @write category" {
    const allocator = std.testing.allocator;

    const args = [_][]const u8{"hset"};
    const result = try cmdCommandInfo(allocator, &args, .RESP2);
    defer allocator.free(result);

    try std.testing.expect(std.mem.find(u8, result, "@write") != null);
    try std.testing.expect(std.mem.find(u8, result, "@hash") != null);
}

test "COMMAND INFO - unknown command returns nil bulk string" {
    const allocator = std.testing.allocator;

    const args = [_][]const u8{"nonexistent_xyz_command"};
    const result = try cmdCommandInfo(allocator, &args, .RESP2);
    defer allocator.free(result);

    // Should return *1\r\n$-1\r\n (nil bulk string for unknown command)
    try std.testing.expect(std.mem.find(u8, result, "$-1\r\n") != null);
}

test "COMMAND INFO - list commands returns multiple 10-element entries" {
    const allocator = std.testing.allocator;

    const args = [_][]const u8{ "get", "set" };
    const result = try cmdCommandInfo(allocator, &args, .RESP2);
    defer allocator.free(result);

    // Outer array: *2 (two command results)
    try std.testing.expect(std.mem.startsWith(u8, result, "*2\r\n"));
    // Both should have 10-element format
    var count: usize = 0;
    var remaining = result;
    while (std.mem.find(u8, remaining, "*10\r\n")) |pos| {
        count += 1;
        remaining = remaining[pos + 5 ..];
    }
    try std.testing.expect(count == 2);
}

test "pattern matching" {
    const expect = std.testing.expect;

    try expect(matchesPattern("set", "set"));
    try expect(matchesPattern("SET", "set"));
    try expect(matchesPattern("set", "s*"));
    try expect(matchesPattern("set", "*et"));
    try expect(matchesPattern("sadd", "s*"));
    try expect(!matchesPattern("get", "s*"));
    try expect(matchesPattern("hset", "*set"));
}

test "COMMAND DOCS - all docs have required fields" {
    for (COMMAND_DOCS) |doc| {
        try std.testing.expect(doc.name.len > 0);
        try std.testing.expect(doc.summary.len > 0);
        try std.testing.expect(doc.since.len > 0);
        try std.testing.expect(doc.group.len > 0);
        try std.testing.expect(doc.complexity.len > 0);
    }
}

test "COMMAND DOCS - specific command lookup" {
    const allocator = std.testing.allocator;

    const args = [_][]const u8{"get"};
    const result = try cmdCommandDocs(allocator, &args, .RESP2);
    defer allocator.free(result);

    // Should contain "get" and "summary"
    try std.testing.expect(result.len > 0);
    try std.testing.expect(std.mem.find(u8, result, "get") != null);
    try std.testing.expect(std.mem.find(u8, result, "summary") != null);
    try std.testing.expect(std.mem.find(u8, result, "string") != null);
}

test "COMMAND DOCS - unknown command returns empty" {
    const allocator = std.testing.allocator;

    const args = [_][]const u8{"nonexistent_command_xyz"};
    const result = try cmdCommandDocs(allocator, &args, .RESP2);
    defer allocator.free(result);

    // Should return empty array *0\r\n
    try std.testing.expect(std.mem.startsWith(u8, result, "*0\r\n"));
}

test "COMMAND DOCS - deprecated command has doc_flags" {
    const allocator = std.testing.allocator;

    const args = [_][]const u8{"getset"};
    const result = try cmdCommandDocs(allocator, &args, .RESP2);
    defer allocator.free(result);

    try std.testing.expect(std.mem.find(u8, result, "deprecated") != null);
    try std.testing.expect(std.mem.find(u8, result, "replaced_by") != null);
}

test "COMMAND DOCS - no args returns all commands" {
    const allocator = std.testing.allocator;

    const result = try cmdCommandDocs(allocator, &.{}, .RESP2);
    defer allocator.free(result);

    // Should be a large response covering many commands
    try std.testing.expect(result.len > 1000);
    try std.testing.expect(std.mem.find(u8, result, "summary") != null);
}

test "COMMAND DOCS - multiple commands" {
    const allocator = std.testing.allocator;

    const args = [_][]const u8{ "set", "get", "hset" };
    const result = try cmdCommandDocs(allocator, &args, .RESP2);
    defer allocator.free(result);

    try std.testing.expect(std.mem.find(u8, result, "set") != null);
    try std.testing.expect(std.mem.find(u8, result, "get") != null);
    try std.testing.expect(std.mem.find(u8, result, "hash") != null);
}

test "COMMAND HELP - includes GETKEYSANDFLAGS" {
    const allocator = std.testing.allocator;

    const result = try cmdCommandHelp(allocator);
    defer allocator.free(result);

    try std.testing.expect(std.mem.find(u8, result, "GETKEYSANDFLAGS") != null);
}

test "COMMAND LIST - no filter returns all commands" {
    const allocator = std.testing.allocator;
    const result = try cmdCommandList(allocator, null, null);
    defer allocator.free(result);
    // Should start with a large array
    try std.testing.expect(std.mem.startsWith(u8, result, "*"));
    // Should include "get" and "set"
    try std.testing.expect(std.mem.find(u8, result, "get") != null);
    try std.testing.expect(std.mem.find(u8, result, "set") != null);
}

test "COMMAND LIST FILTERBY ACLCAT string - returns string commands" {
    const allocator = std.testing.allocator;
    const result = try cmdCommandList(allocator, "ACLCAT", "string");
    defer allocator.free(result);
    // Should contain string commands like "get", "set"
    try std.testing.expect(std.mem.find(u8, result, "get") != null);
    try std.testing.expect(std.mem.find(u8, result, "set") != null);
    // Should NOT contain list commands like "lpush"
    try std.testing.expect(std.mem.find(u8, result, "$5\r\nlpush") == null);
}

test "COMMAND LIST FILTERBY ACLCAT list - returns list commands" {
    const allocator = std.testing.allocator;
    const result = try cmdCommandList(allocator, "ACLCAT", "list");
    defer allocator.free(result);
    // Should contain list commands
    try std.testing.expect(std.mem.find(u8, result, "lpush") != null);
    try std.testing.expect(std.mem.find(u8, result, "lrange") != null);
    // Should NOT contain string commands like "append"
    try std.testing.expect(std.mem.find(u8, result, "$6\r\nappend") == null);
}

test "COMMAND LIST FILTERBY ACLCAT hash - returns hash commands" {
    const allocator = std.testing.allocator;
    const result = try cmdCommandList(allocator, "ACLCAT", "hash");
    defer allocator.free(result);
    try std.testing.expect(std.mem.find(u8, result, "hset") != null);
    try std.testing.expect(std.mem.find(u8, result, "hget") != null);
}

test "COMMAND LIST FILTERBY ACLCAT @sortedset - returns zset commands (with @ prefix)" {
    const allocator = std.testing.allocator;
    const result = try cmdCommandList(allocator, "ACLCAT", "@sortedset");
    defer allocator.free(result);
    try std.testing.expect(std.mem.find(u8, result, "zadd") != null);
    try std.testing.expect(std.mem.find(u8, result, "zrange") != null);
}

test "COMMAND LIST FILTERBY PATTERN z* - returns commands starting with z" {
    const allocator = std.testing.allocator;
    const result = try cmdCommandList(allocator, "PATTERN", "z*");
    defer allocator.free(result);
    // Should contain zadd, zrange, etc.
    try std.testing.expect(std.mem.find(u8, result, "zadd") != null);
    // Should NOT contain "set" (no z prefix)
    try std.testing.expect(std.mem.find(u8, result, "$3\r\nset") == null);
}

test "COMMAND LIST FILTERBY PATTERN *get* - returns commands with 'get' substring" {
    const allocator = std.testing.allocator;
    const result = try cmdCommandList(allocator, "PATTERN", "*get*");
    defer allocator.free(result);
    // "get", "getset", "getdel", "getex" should all match
    try std.testing.expect(std.mem.find(u8, result, "getset") != null or std.mem.find(u8, result, "get") != null);
}

test "COMMAND LIST FILTERBY MODULE - returns empty (built-in commands have no module)" {
    const allocator = std.testing.allocator;
    const result = try cmdCommandList(allocator, "MODULE", "any_module");
    defer allocator.free(result);
    try std.testing.expectEqualStrings("*0\r\n", result);
}

