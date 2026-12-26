const std = @import("std");
const numbers = @import("../utils/numbers.zig");
const Allocator = std.mem.Allocator;
const Writer = @import("../protocol/writer.zig").Writer;
const MapPair = @import("../protocol/writer.zig").MapPair;
const RespValue = @import("../protocol/parser.zig").RespValue;
const CommandRegistry = @import("command_registry.zig");
const ACLStorage = @import("../storage/acl.zig");
const Storage = @import("../storage/memory.zig").Storage;
const client_mod = @import("./client.zig");
const clock = @import("../utils/clock.zig");
const ClientRegistry = client_mod.ClientRegistry;
const RespProtocol = client_mod.RespProtocol;
const CommandCategory = CommandRegistry.CommandCategory;

/// ACL WHOAMI - Returns current connection username
pub fn cmdACLWhoami(
    allocator: Allocator,
    _: []const RespValue,
    client_registry: *ClientRegistry,
    client_id: u64,
) ![]const u8 {
    var w = Writer.init(allocator);
    defer w.deinit();
    const username = try client_registry.getAuthenticatedUser(client_id, allocator);
    defer allocator.free(username);
    return w.writeBulkString(username);
}

/// ACL LIST - List all ACL rules
pub fn cmdACLList(
    allocator: Allocator,
    _: []const RespValue,
    storage: *Storage,
) ![]const u8 {
    if (storage.acl) |acl_store| {
        const rules = try acl_store.getACLList(allocator);
        defer {
            for (rules) |rule| allocator.free(rule);
            allocator.free(rules);
        }

        var buffer = std.ArrayList(u8).empty;
        errdefer buffer.deinit(allocator);

        try buffer.print(allocator, "*{d}\r\n", .{rules.len});
        for (rules) |rule| {
            try buffer.print(allocator, "${d}\r\n{s}\r\n", .{ rule.len, rule });
        }
        return buffer.toOwnedSlice(allocator);
    }

    // Fallback: no ACL store
    var w = Writer.init(allocator);
    defer w.deinit();
    return w.writeArray(&[_]RespValue{});
}

/// ACL USERS - List all usernames
pub fn cmdACLUsers(
    allocator: Allocator,
    _: []const RespValue,
    storage: *Storage,
) ![]const u8 {
    if (storage.acl) |acl_store| {
        const usernames = try acl_store.listUsernames(allocator);
        defer {
            for (usernames) |name| allocator.free(name);
            allocator.free(usernames);
        }

        var buffer = std.ArrayList(u8).empty;
        errdefer buffer.deinit(allocator);

        try buffer.print(allocator, "*{d}\r\n", .{usernames.len});
        for (usernames) |name| {
            try buffer.print(allocator, "${d}\r\n{s}\r\n", .{ name.len, name });
        }
        return buffer.toOwnedSlice(allocator);
    }

    // Fallback: return just "default"
    var w = Writer.init(allocator);
    defer w.deinit();
    const default_user = [_]RespValue{.{ .bulk_string = "default" }};
    return w.writeArray(&default_user);
}

/// Build ACL GETUSER response for a user from the ACL store.
/// RESP2: flat 12-element array (flags, passwords, commands, keys, channels, selectors).
/// RESP3: 6-pair map, matching Redis 7.0+ behavior (same split as CONFIG GET, iteration 284).
fn buildGetUserResponse(allocator: Allocator, user: *const ACLStorage.User, protocol_version: RespProtocol) ![]const u8 {
    if (protocol_version == .RESP3) {
        return buildGetUserResponseResp3(allocator, user);
    }
    return buildGetUserResponseResp2(allocator, user);
}

/// Build the RESP3 map form of ACL GETUSER.
fn buildGetUserResponseResp3(allocator: Allocator, user: *const ACLStorage.User) ![]const u8 {
    var w = Writer.init(allocator);
    defer w.deinit();

    const has_nopass = user.password == null;
    var flags_list = std.ArrayList(RespValue).empty;
    defer flags_list.deinit(allocator);
    try flags_list.append(allocator, .{ .bulk_string = if (user.enabled) "on" else "off" });
    if (has_nopass) try flags_list.append(allocator, .{ .bulk_string = "nopass" });

    var passwords_list = std.ArrayList(RespValue).empty;
    defer passwords_list.deinit(allocator);
    var hash_repr: ?[]const u8 = null;
    defer if (hash_repr) |h| allocator.free(h);
    if (user.password) |pwd| {
        hash_repr = try std.fmt.allocPrint(allocator, "#{s}", .{pwd});
        try passwords_list.append(allocator, .{ .bulk_string = hash_repr.? });
    }

    var keys_list = std.ArrayList(RespValue).empty;
    defer keys_list.deinit(allocator);
    var key_pat_bufs = std.ArrayList([]const u8).empty;
    defer {
        for (key_pat_bufs.items) |p| allocator.free(p);
        key_pat_bufs.deinit(allocator);
    }
    if (user.all_keys_allowed) {
        try keys_list.append(allocator, .{ .bulk_string = "~*" });
    } else {
        for (user.allowed_key_patterns.items) |pat| {
            const full_pat = try std.fmt.allocPrint(allocator, "~{s}", .{pat});
            try key_pat_bufs.append(allocator, full_pat);
            try keys_list.append(allocator, .{ .bulk_string = full_pat });
        }
    }

    const channels_arr = [_]RespValue{.{ .bulk_string = "&*" }};
    const selectors_arr = [_]RespValue{};
    const commands_str: []const u8 = if (user.all_commands_allowed) "+@all" else "-@all";

    var pairs = [_]MapPair{
        .{ .key = .{ .bulk_string = "flags" }, .value = .{ .array = flags_list.items } },
        .{ .key = .{ .bulk_string = "passwords" }, .value = .{ .array = passwords_list.items } },
        .{ .key = .{ .bulk_string = "commands" }, .value = .{ .bulk_string = commands_str } },
        .{ .key = .{ .bulk_string = "keys" }, .value = .{ .array = keys_list.items } },
        .{ .key = .{ .bulk_string = "channels" }, .value = .{ .array = &channels_arr } },
        .{ .key = .{ .bulk_string = "selectors" }, .value = .{ .array = &selectors_arr } },
    };

    return w.writeMap(&pairs);
}

/// Build the RESP2 flat-array form of ACL GETUSER.
fn buildGetUserResponseResp2(allocator: Allocator, user: *const ACLStorage.User) ![]const u8 {
    var buf = std.ArrayList(u8).empty;
    errdefer buf.deinit(allocator);

    // Header: *12 (6 key-value pairs)
    try buf.appendSlice(allocator, "*12\r\n");

    // 1. "flags" key
    try buf.appendSlice(allocator, "$5\r\nflags\r\n");
    // flags array: on/off + nopass (if applicable)
    const has_nopass = user.password == null;
    const flags_count: usize = if (has_nopass) 2 else 1;
    try buf.print(allocator, "*{d}\r\n", .{flags_count});
    if (user.enabled) {
        try buf.appendSlice(allocator, "$2\r\non\r\n");
    } else {
        try buf.appendSlice(allocator, "$3\r\noff\r\n");
    }
    if (has_nopass) {
        try buf.appendSlice(allocator, "$6\r\nnopass\r\n");
    }

    // 2. "passwords" key
    try buf.appendSlice(allocator, "$9\r\npasswords\r\n");
    if (user.password) |pwd| {
        // Return password as a 1-element array with the hashed/raw password
        // Redis returns SHA256 hashes prefixed with "#"; we store raw passwords,
        // so return them prefixed with "#" for minimal compatibility.
        const hash_repr = try std.fmt.allocPrint(allocator, "#{s}", .{pwd});
        defer allocator.free(hash_repr);
        try buf.print(allocator, "*1\r\n${d}\r\n{s}\r\n", .{ hash_repr.len, hash_repr });
    } else {
        try buf.appendSlice(allocator, "*0\r\n");
    }

    // 3. "commands" key
    try buf.appendSlice(allocator, "$8\r\ncommands\r\n");
    if (user.all_commands_allowed) {
        try buf.appendSlice(allocator, "$5\r\n+@all\r\n");
    } else {
        try buf.appendSlice(allocator, "$5\r\n-@all\r\n");
    }

    // 4. "keys" key
    try buf.appendSlice(allocator, "$4\r\nkeys\r\n");
    if (user.all_keys_allowed) {
        try buf.appendSlice(allocator, "*1\r\n$2\r\n~*\r\n");
    } else if (user.allowed_key_patterns.items.len == 0) {
        try buf.appendSlice(allocator, "*0\r\n");
    } else {
        try buf.print(allocator, "*{d}\r\n", .{user.allowed_key_patterns.items.len});
        for (user.allowed_key_patterns.items) |pat| {
            const full_pat = try std.fmt.allocPrint(allocator, "~{s}", .{pat});
            defer allocator.free(full_pat);
            try buf.print(allocator, "${d}\r\n{s}\r\n", .{ full_pat.len, full_pat });
        }
    }

    // 5. "channels" key (Redis 7.0+ — always ~* for now)
    try buf.appendSlice(allocator, "$8\r\nchannels\r\n");
    try buf.appendSlice(allocator, "*1\r\n$2\r\n&*\r\n");

    // 6. "selectors" key (Redis 7.0+)
    try buf.appendSlice(allocator, "$9\r\nselectors\r\n");
    try buf.appendSlice(allocator, "*0\r\n");

    return buf.toOwnedSlice(allocator);
}

/// ACL GETUSER - Get user details from real ACL store
pub fn cmdACLGetuser(
    allocator: Allocator,
    array: []const RespValue,
    storage: *Storage,
    protocol_version: RespProtocol,
) ![]const u8 {
    var w = Writer.init(allocator);
    defer w.deinit();

    if (array.len < 2) {
        return w.writeError("ERR wrong number of arguments for 'acl|getuser' command");
    }

    const username = switch (array[1]) {
        .bulk_string => |s| s,
        else => return w.writeError("ERR invalid username"),
    };

    const acl_store = storage.acl orelse {
        // No ACL store: only "default" user exists
        if (!std.mem.eql(u8, username, "default")) return w.writeNull();
        // Return minimal default user response
        if (protocol_version == .RESP3) {
            var pairs = [_]MapPair{
                .{ .key = .{ .bulk_string = "flags" }, .value = .{ .array = &[_]RespValue{.{ .bulk_string = "on" }} } },
                .{ .key = .{ .bulk_string = "passwords" }, .value = .{ .array = &[_]RespValue{} } },
                .{ .key = .{ .bulk_string = "commands" }, .value = .{ .bulk_string = "+@all" } },
                .{ .key = .{ .bulk_string = "keys" }, .value = .{ .array = &[_]RespValue{.{ .bulk_string = "~*" }} } },
                .{ .key = .{ .bulk_string = "channels" }, .value = .{ .array = &[_]RespValue{.{ .bulk_string = "&*" }} } },
                .{ .key = .{ .bulk_string = "selectors" }, .value = .{ .array = &[_]RespValue{} } },
            };
            return w.writeMap(&pairs);
        }
        return w.writeArray(&[_]RespValue{
            .{ .bulk_string = "flags" },     .{ .bulk_string = "on" },
            .{ .bulk_string = "passwords" }, .{ .bulk_string = "" },
            .{ .bulk_string = "commands" },  .{ .bulk_string = "+@all" },
            .{ .bulk_string = "keys" },      .{ .bulk_string = "~*" },
            .{ .bulk_string = "channels" },  .{ .bulk_string = "&*" },
            .{ .bulk_string = "selectors" }, .{ .bulk_string = "" },
        });
    };

    const user = acl_store.getUser(username) orelse return w.writeNull();
    return buildGetUserResponse(allocator, user, protocol_version);
}

/// Parse ACL key pattern rules (~pattern, %R~pattern, %W~pattern, allkeys, resetkeys)
/// Returns pattern lists for key access control
pub fn parseKeyPatternRules(
    allocator: Allocator,
    rules: []const []const u8,
) error{OutOfMemory}!struct {
    all_keys_allowed: bool,
    allowed_key_patterns: std.ArrayList([]const u8),
    read_only_key_patterns: std.ArrayList([]const u8),
    write_only_key_patterns: std.ArrayList([]const u8),
} {
    var all_keys_allowed = false;
    var allowed_key_patterns = std.ArrayList([]const u8).empty;
    errdefer {
        for (allowed_key_patterns.items) |pattern| {
            allocator.free(pattern);
        }
        allowed_key_patterns.deinit(allocator);
    }

    var read_only_key_patterns = std.ArrayList([]const u8).empty;
    errdefer {
        for (read_only_key_patterns.items) |pattern| {
            allocator.free(pattern);
        }
        read_only_key_patterns.deinit(allocator);
    }

    var write_only_key_patterns = std.ArrayList([]const u8).empty;
    errdefer {
        for (write_only_key_patterns.items) |pattern| {
            allocator.free(pattern);
        }
        write_only_key_patterns.deinit(allocator);
    }

    for (rules) |rule| {
        if (std.mem.eql(u8, rule, "allkeys")) {
            // Set all_keys_allowed flag and clear all patterns
            all_keys_allowed = true;
            for (allowed_key_patterns.items) |pattern| {
                allocator.free(pattern);
            }
            allowed_key_patterns.clearRetainingCapacity();
            for (read_only_key_patterns.items) |pattern| {
                allocator.free(pattern);
            }
            read_only_key_patterns.clearRetainingCapacity();
            for (write_only_key_patterns.items) |pattern| {
                allocator.free(pattern);
            }
            write_only_key_patterns.clearRetainingCapacity();
        } else if (std.mem.eql(u8, rule, "resetkeys")) {
            // Reset all_keys_allowed and clear all patterns
            all_keys_allowed = false;
            for (allowed_key_patterns.items) |pattern| {
                allocator.free(pattern);
            }
            allowed_key_patterns.clearRetainingCapacity();
            for (read_only_key_patterns.items) |pattern| {
                allocator.free(pattern);
            }
            read_only_key_patterns.clearRetainingCapacity();
            for (write_only_key_patterns.items) |pattern| {
                allocator.free(pattern);
            }
            write_only_key_patterns.clearRetainingCapacity();
        } else if (std.mem.startsWith(u8, rule, "%R~")) {
            // Read-only pattern: %R~pattern
            const pattern = rule[3..];
            const pattern_copy = try allocator.dupe(u8, pattern);
            errdefer allocator.free(pattern_copy);
            try read_only_key_patterns.append(allocator, pattern_copy);
        } else if (std.mem.startsWith(u8, rule, "%W~")) {
            // Write-only pattern: %W~pattern
            const pattern = rule[3..];
            const pattern_copy = try allocator.dupe(u8, pattern);
            errdefer allocator.free(pattern_copy);
            try write_only_key_patterns.append(allocator, pattern_copy);
        } else if (std.mem.startsWith(u8, rule, "~")) {
            // Full access pattern: ~pattern
            const pattern = rule[1..];
            const pattern_copy = try allocator.dupe(u8, pattern);
            errdefer allocator.free(pattern_copy);
            try allowed_key_patterns.append(allocator, pattern_copy);
        }
        // Other rules (not key patterns) are ignored
    }

    return .{
        .all_keys_allowed = all_keys_allowed,
        .allowed_key_patterns = allowed_key_patterns,
        .read_only_key_patterns = read_only_key_patterns,
        .write_only_key_patterns = write_only_key_patterns,
    };
}

/// Parse ACL rules for a user (+cmd, -cmd, +@cat, -@cat, etc.)
/// Implements left-to-right precedence: last matching rule wins per command
pub const PermissionChangeError = error{
    InvalidRule,
    InvalidCategory,
    InvalidCommand,
    OutOfMemory,
};

/// Parse ACL rules and return permission sets
/// Rules are processed left-to-right, last rule wins per command
pub fn parsePermissionRules(
    allocator: Allocator,
    rules: []const []const u8,
) PermissionChangeError!struct {
    all_commands_allowed: bool,
    allowed_commands: std.StringHashMap(void),
    denied_commands: std.StringHashMap(void),
    allowed_categories: std.AutoHashMap(CommandCategory, void),
    denied_categories: std.AutoHashMap(CommandCategory, void),
} {
    var allowed_commands = std.StringHashMap(void).init(allocator);
    errdefer {
        var iter = allowed_commands.keyIterator();
        while (iter.next()) |key| {
            allocator.free(key.*);
        }
        allowed_commands.deinit();
    }

    var denied_commands = std.StringHashMap(void).init(allocator);
    errdefer {
        var iter = denied_commands.keyIterator();
        while (iter.next()) |key| {
            allocator.free(key.*);
        }
        denied_commands.deinit();
    }

    var allowed_categories = std.AutoHashMap(CommandCategory, void).init(allocator);
    errdefer allowed_categories.deinit();

    var denied_categories = std.AutoHashMap(CommandCategory, void).init(allocator);
    errdefer denied_categories.deinit();

    var all_commands_allowed = false;

    for (rules) |rule| {
        if (std.mem.eql(u8, rule, "allcommands") or std.mem.eql(u8, rule, "+@all")) {
            // Allow all commands
            all_commands_allowed = true;
            // Clear denied to match Redis semantics
            clearCommandNames(allocator, &denied_commands);
            denied_categories.clearRetainingCapacity();
        } else if (std.mem.eql(u8, rule, "nocommands") or std.mem.eql(u8, rule, "-@all")) {
            // Deny all commands (reset to default deny)
            all_commands_allowed = false;
            clearCommandNames(allocator, &allowed_commands);
            allowed_categories.clearRetainingCapacity();
        } else if (std.mem.startsWith(u8, rule, "+@")) {
            // Allow category
            const cat_name = rule[2..];
            if (stringToCategory(cat_name)) |cat| {
                try allowed_categories.put(cat, {});
                // Remove from denied categories
                _ = denied_categories.remove(cat);
            } else {
                return PermissionChangeError.InvalidCategory;
            }
        } else if (std.mem.startsWith(u8, rule, "-@")) {
            // Deny category
            const cat_name = rule[2..];
            if (stringToCategory(cat_name)) |cat| {
                try denied_categories.put(cat, {});
                // Remove from allowed categories
                _ = allowed_categories.remove(cat);
            } else {
                return PermissionChangeError.InvalidCategory;
            }
        } else if (std.mem.startsWith(u8, rule, "+")) {
            // Allow command
            const cmd_name = rule[1..];
            var buf: [64]u8 = undefined;
            const cmd_upper = std.ascii.upperString(&buf, cmd_name);
            try addCommandName(allocator, &allowed_commands, cmd_upper);
            // Remove from denied commands
            if (denied_commands.fetchRemove(cmd_upper)) |kv| {
                allocator.free(kv.key);
            }
        } else if (std.mem.startsWith(u8, rule, "-")) {
            // Deny command
            const cmd_name = rule[1..];
            var buf: [64]u8 = undefined;
            const cmd_upper = std.ascii.upperString(&buf, cmd_name);
            try addCommandName(allocator, &denied_commands, cmd_upper);
            // Remove from allowed commands
            if (allowed_commands.fetchRemove(cmd_upper)) |kv| {
                allocator.free(kv.key);
            }
        } else if (std.mem.eql(u8, rule, "on")) {
            // Enable user - handled separately
        } else if (std.mem.eql(u8, rule, "off")) {
            // Disable user - handled separately
        } else if (std.mem.startsWith(u8, rule, ">") or std.mem.startsWith(u8, rule, "<")) {
            // Password - handled separately
        } else if (std.mem.eql(u8, rule, "nopass")) {
            // No password - handled separately
        } else if (std.mem.startsWith(u8, rule, "~")) {
            // Key pattern - handled separately, not yet implemented
        } else {
            return PermissionChangeError.InvalidRule;
        }
    }

    return .{
        .all_commands_allowed = all_commands_allowed,
        .allowed_commands = allowed_commands,
        .denied_commands = denied_commands,
        .allowed_categories = allowed_categories,
        .denied_categories = denied_categories,
    };
}

/// Add a copy of `name` to a set that owns its keys.
fn addCommandName(
    allocator: Allocator,
    names: *std.StringHashMap(void),
    name: []const u8,
) !void {
    if (names.contains(name)) return;
    const owned_name = try allocator.dupe(u8, name);
    errdefer allocator.free(owned_name);
    try names.put(owned_name, {});
}

/// Empty a set that owns its keys.
fn clearCommandNames(allocator: Allocator, names: *std.StringHashMap(void)) void {
    var iter = names.keyIterator();
    while (iter.next()) |key| allocator.free(key.*);
    names.clearRetainingCapacity();
}

/// Convert string to CommandCategory
fn stringToCategory(name: []const u8) ?CommandCategory {
    return std.meta.stringToEnum(CommandCategory, name);
}

/// Errors that can occur while parsing and applying a user's ACL rule tokens.
const ApplyUserRuleError = PermissionChangeError || error{AclNotInitialized};

/// Classify raw rule tokens (as used by both ACL SETUSER and ACL file lines) into
/// on/off, password, key-pattern, and command/category permission buckets, parse
/// them, and store the resulting user in `storage.acl`.
///
/// Ownership: on success, all parsed permission/key-pattern allocations are handed
/// off to the ACL store. On failure, nothing is left allocated.
fn applyUserRuleTokens(
    allocator: Allocator,
    storage: *Storage,
    username: []const u8,
    rule_tokens: []const []const u8,
) ApplyUserRuleError!void {
    var enabled = true;
    var password: ?[]const u8 = null;
    var permission_rules = std.ArrayList([]const u8).empty;
    defer permission_rules.deinit(allocator);
    var key_pattern_rules = std.ArrayList([]const u8).empty;
    defer key_pattern_rules.deinit(allocator);

    for (rule_tokens) |rule| {
        if (std.mem.eql(u8, rule, "on")) {
            enabled = true;
        } else if (std.mem.eql(u8, rule, "off")) {
            enabled = false;
        } else if (std.mem.startsWith(u8, rule, ">")) {
            // Set password (SHA256 hash format, but we'll store plaintext for now)
            password = rule[1..];
        } else if (std.mem.startsWith(u8, rule, "<")) {
            // Remove password? Not standard, skip
        } else if (std.mem.eql(u8, rule, "nopass")) {
            password = null;
        } else if (std.mem.startsWith(u8, rule, "~") or std.mem.startsWith(u8, rule, "%R~") or std.mem.startsWith(u8, rule, "%W~") or std.mem.eql(u8, rule, "allkeys") or std.mem.eql(u8, rule, "resetkeys")) {
            // Key pattern rules
            try key_pattern_rules.append(allocator, rule);
        } else {
            // Permission rule
            try permission_rules.append(allocator, rule);
        }
    }

    // The user outlives this command, so its rules cannot use `allocator`
    const gpa = storage.allocator;

    // Parse permission rules
    var perm_result = try parsePermissionRules(gpa, permission_rules.items);
    // errdefer (not defer): ownership transfers to ACL store on success.
    // Only free if createOrUpdateUser fails.
    errdefer {
        var iter = perm_result.allowed_commands.keyIterator();
        while (iter.next()) |key| {
            gpa.free(key.*);
        }
        perm_result.allowed_commands.deinit();

        iter = perm_result.denied_commands.keyIterator();
        while (iter.next()) |key| {
            gpa.free(key.*);
        }
        perm_result.denied_commands.deinit();

        perm_result.allowed_categories.deinit();
        perm_result.denied_categories.deinit();
    }

    // Parse key pattern rules
    var key_result = try parseKeyPatternRules(gpa, key_pattern_rules.items);
    // errdefer: ownership transfers to ACL store on success.
    errdefer {
        for (key_result.allowed_key_patterns.items) |pattern| {
            gpa.free(pattern);
        }
        key_result.allowed_key_patterns.deinit(gpa);

        for (key_result.read_only_key_patterns.items) |pattern| {
            gpa.free(pattern);
        }
        key_result.read_only_key_patterns.deinit(gpa);

        for (key_result.write_only_key_patterns.items) |pattern| {
            gpa.free(pattern);
        }
        key_result.write_only_key_patterns.deinit(gpa);
    }

    // Store user in ACL store with all parsed permissions
    const acl_store = storage.acl orelse return ApplyUserRuleError.AclNotInitialized;
    try acl_store.createOrUpdateUser(
        username,
        enabled,
        password,
        perm_result.all_commands_allowed,
        perm_result.allowed_commands,
        perm_result.denied_commands,
        perm_result.allowed_categories,
        perm_result.denied_categories,
        key_result.all_keys_allowed,
        key_result.allowed_key_patterns,
        key_result.read_only_key_patterns,
        key_result.write_only_key_patterns,
    );
}

/// Parse rule tokens exactly like `applyUserRuleTokens`, but discard the result
/// instead of storing it. Used by ACL LOAD to validate every line in the ACL
/// file before mutating any in-memory ACL state.
fn validateRuleTokens(allocator: Allocator, rule_tokens: []const []const u8) PermissionChangeError!void {
    var permission_rules = std.ArrayList([]const u8).empty;
    defer permission_rules.deinit(allocator);
    var key_pattern_rules = std.ArrayList([]const u8).empty;
    defer key_pattern_rules.deinit(allocator);

    for (rule_tokens) |rule| {
        if (std.mem.eql(u8, rule, "on") or std.mem.eql(u8, rule, "off")) {
            continue;
        } else if (std.mem.startsWith(u8, rule, ">") or std.mem.startsWith(u8, rule, "<") or std.mem.eql(u8, rule, "nopass")) {
            continue;
        } else if (std.mem.startsWith(u8, rule, "~") or std.mem.startsWith(u8, rule, "%R~") or std.mem.startsWith(u8, rule, "%W~") or std.mem.eql(u8, rule, "allkeys") or std.mem.eql(u8, rule, "resetkeys")) {
            try key_pattern_rules.append(allocator, rule);
        } else {
            try permission_rules.append(allocator, rule);
        }
    }

    var perm_result = try parsePermissionRules(allocator, permission_rules.items);
    {
        var iter = perm_result.allowed_commands.keyIterator();
        while (iter.next()) |key| allocator.free(key.*);
        perm_result.allowed_commands.deinit();

        iter = perm_result.denied_commands.keyIterator();
        while (iter.next()) |key| allocator.free(key.*);
        perm_result.denied_commands.deinit();

        perm_result.allowed_categories.deinit();
        perm_result.denied_categories.deinit();
    }

    var key_result = try parseKeyPatternRules(allocator, key_pattern_rules.items);
    {
        for (key_result.allowed_key_patterns.items) |pattern| allocator.free(pattern);
        key_result.allowed_key_patterns.deinit(allocator);

        for (key_result.read_only_key_patterns.items) |pattern| allocator.free(pattern);
        key_result.read_only_key_patterns.deinit(allocator);

        for (key_result.write_only_key_patterns.items) |pattern| allocator.free(pattern);
        key_result.write_only_key_patterns.deinit(allocator);
    }
}

/// ACL SETUSER - Create or modify user
pub fn cmdACLSetuser(
    allocator: Allocator,
    storage: *Storage,
    array: []const RespValue,
) ![]const u8 {
    var w = Writer.init(allocator);
    defer w.deinit();

    if (array.len < 2) {
        return w.writeError("ERR wrong number of arguments for 'acl|setuser' command");
    }

    const username = switch (array[1]) {
        .bulk_string => |s| s,
        else => return w.writeError("ERR invalid username"),
    };

    var rule_tokens = std.ArrayList([]const u8).empty;
    defer rule_tokens.deinit(allocator);
    for (array[2..]) |arg| {
        const rule = switch (arg) {
            .bulk_string => |s| s,
            else => return w.writeError("ERR invalid rule format"),
        };
        try rule_tokens.append(allocator, rule);
    }

    applyUserRuleTokens(allocator, storage, username, rule_tokens.items) catch |err| {
        return w.writeError(switch (err) {
            PermissionChangeError.InvalidCategory => "ERR invalid category",
            PermissionChangeError.InvalidRule => "ERR invalid rule",
            ApplyUserRuleError.AclNotInitialized => "ERR ACL not initialized",
            else => "ERR invalid permissions",
        });
    };

    return w.writeSimpleString("OK");
}

/// ACL DELUSER - Delete user
pub fn cmdACLDeluser(
    allocator: Allocator,
    array: []const RespValue,
) ![]const u8 {
    var w = Writer.init(allocator);
    defer w.deinit();

    if (array.len < 2) {
        return w.writeError("ERR wrong number of arguments for 'acl|deluser' command");
    }

    const username = switch (array[1]) {
        .bulk_string => |s| s,
        else => return w.writeError("ERR invalid username"),
    };

    // Cannot delete default user
    if (std.mem.eql(u8, username, "default")) {
        return w.writeError("ERR The 'default' user cannot be removed");
    }

    // Stub: pretend user doesn't exist
    return w.writeInteger(0);
}

/// ACL CAT - List command categories
pub fn cmdACLCat(
    allocator: Allocator,
    array: []const RespValue,
) ![]const u8 {
    var w = Writer.init(allocator);
    defer w.deinit();

    if (array.len == 1) {
        // List all categories
        const categories = [_][]const u8{
            "keyspace",
            "read",
            "write",
            "set",
            "sortedset",
            "list",
            "hash",
            "string",
            "bitmap",
            "hyperloglog",
            "geo",
            "stream",
            "pubsub",
            "admin",
            "fast",
            "slow",
            "blocking",
            "dangerous",
            "connection",
            "transaction",
            "scripting",
        };

        var buffer = std.ArrayList(u8).empty;
        errdefer buffer.deinit(allocator);

        try buffer.append(allocator, '*');
        try buffer.print(allocator, "{d}", .{categories.len});
        try buffer.appendSlice(allocator, "\r\n");

        for (categories) |cat| {
            try buffer.append(allocator, '$');
            try buffer.print(allocator, "{d}", .{cat.len});
            try buffer.appendSlice(allocator, "\r\n");
            try buffer.appendSlice(allocator, cat);
            try buffer.appendSlice(allocator, "\r\n");
        }

        return buffer.toOwnedSlice(allocator);
    } else {
        // List commands in the given category
        const cat_raw = switch (array[1]) {
            .bulk_string => |s| s,
            .simple_string => |s| s,
            else => return w.writeError("ERR wrong type for category argument"),
        };

        // Handle "slow" pseudo-category (all commands not marked fast)
        if (std.ascii.eqlIgnoreCase(cat_raw, "slow")) {
            return cmdACLCatSlow(allocator);
        }

        // Map category string to CommandCategory enum
        const category = parseCategoryName(cat_raw) orelse {
            const msg = try std.fmt.allocPrint(allocator, "ERR Unknown category '{s}'", .{cat_raw});
            defer allocator.free(msg);
            return w.writeError(msg);
        };

        const cmds = try CommandRegistry.getCommandsInCategory(allocator, category);
        defer allocator.free(cmds);

        return writeLowerCaseArray(allocator, cmds);
    }
}

/// Map an ACL category name string to a CommandCategory enum value.
/// Returns null for unknown or special categories (slow, all).
fn parseCategoryName(name: []const u8) ?CommandCategory {
    if (std.ascii.eqlIgnoreCase(name, "keyspace")) return .keyspace;
    if (std.ascii.eqlIgnoreCase(name, "read")) return .read;
    if (std.ascii.eqlIgnoreCase(name, "write")) return .write;
    if (std.ascii.eqlIgnoreCase(name, "string")) return .string;
    if (std.ascii.eqlIgnoreCase(name, "list")) return .list;
    if (std.ascii.eqlIgnoreCase(name, "set")) return .set;
    if (std.ascii.eqlIgnoreCase(name, "sortedset") or std.ascii.eqlIgnoreCase(name, "sorted_set")) return .sorted_set;
    if (std.ascii.eqlIgnoreCase(name, "hash")) return .hash;
    if (std.ascii.eqlIgnoreCase(name, "bitmap")) return .bitmap;
    if (std.ascii.eqlIgnoreCase(name, "hyperloglog")) return .hyperloglog;
    if (std.ascii.eqlIgnoreCase(name, "geo")) return .geo;
    if (std.ascii.eqlIgnoreCase(name, "stream")) return .stream;
    if (std.ascii.eqlIgnoreCase(name, "pubsub")) return .pubsub;
    if (std.ascii.eqlIgnoreCase(name, "admin")) return .admin;
    if (std.ascii.eqlIgnoreCase(name, "fast")) return .fast;
    if (std.ascii.eqlIgnoreCase(name, "blocking")) return .blocking;
    if (std.ascii.eqlIgnoreCase(name, "dangerous")) return .dangerous;
    if (std.ascii.eqlIgnoreCase(name, "connection")) return .connection;
    if (std.ascii.eqlIgnoreCase(name, "transaction") or std.ascii.eqlIgnoreCase(name, "transactions")) return .transaction;
    if (std.ascii.eqlIgnoreCase(name, "scripting")) return .scripting;
    if (std.ascii.eqlIgnoreCase(name, "server")) return .server;
    if (std.ascii.eqlIgnoreCase(name, "cluster")) return .cluster;
    if (std.ascii.eqlIgnoreCase(name, "replication")) return .replication;
    return null;
}

/// Build a RESP array of lowercase command names from an uppercase slice.
fn writeLowerCaseArray(allocator: Allocator, cmds: []const []const u8) ![]const u8 {
    var buf = std.ArrayList(u8).empty;
    errdefer buf.deinit(allocator);

    try buf.print(allocator, "*{d}\r\n", .{cmds.len});
    for (cmds) |name| {
        // Convert uppercase command name to lowercase (commands fit in 64 bytes)
        var lower_buf: [64]u8 = undefined;
        const lower = std.ascii.lowerString(lower_buf[0..@min(name.len, 64)], name[0..@min(name.len, 64)]);
        try buf.print(allocator, "${d}\r\n{s}\r\n", .{ lower.len, lower });
    }

    return buf.toOwnedSlice(allocator);
}

/// Return all commands NOT marked as fast (the "slow" pseudo-category).
fn cmdACLCatSlow(allocator: Allocator) ![]const u8 {
    // Get fast command names to build an exclusion set
    const fast_cmds = try CommandRegistry.getCommandsInCategory(allocator, .fast);
    defer allocator.free(fast_cmds);

    var fast_set = std.StringHashMap(void).init(allocator);
    defer fast_set.deinit();
    for (fast_cmds) |cmd| {
        try fast_set.put(cmd, {});
    }

    // Collect all commands not in the fast set
    const all_keys = CommandRegistry.COMMAND_CATEGORIES.keys();
    var slow_list = std.ArrayList([]const u8).empty;
    defer slow_list.deinit(allocator);

    for (all_keys) |cmd_name| {
        if (!fast_set.contains(cmd_name)) {
            try slow_list.append(allocator, cmd_name);
        }
    }

    return writeLowerCaseArray(allocator, slow_list.items);
}

/// ACL HELP - Show ACL command help
pub fn cmdACLHelp(
    allocator: Allocator,
    _: []const RespValue,
) ![]const u8 {
    const help_lines = [_][]const u8{
        "ACL <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
        "CAT [<category>]",
        "    List all commands that belong to <category>, or all command categories",
        "    when no category is specified.",
        "DELUSER <username> [<username> ...]",
        "    Delete a list of users.",
        "DRYRUN <username> <command> [<arg> ...]",
        "    Return whether the user can run the given command without executing it.",
        "GENPASS [<bits>]",
        "    Generate a secure random password string (default 512 bits).",
        "GETUSER <username>",
        "    Get the user's details.",
        "HELP",
        "    Prints this help.",
        "LIST",
        "    Show users details in config file format.",
        "SETUSER <username> <attribute> [<attribute> ...]",
        "    Create or modify a user with the specified attributes.",
        "USERS",
        "    List all the registered usernames.",
        "WHOAMI",
        "    Return the current connection username.",
    };

    var buffer = std.ArrayList(u8).empty;
    errdefer buffer.deinit(allocator);

    try buffer.append(allocator, '*');
    try buffer.print(allocator, "{d}", .{help_lines.len});
    try buffer.appendSlice(allocator, "\r\n");

    for (help_lines) |line| {
        try buffer.append(allocator, '$');
        try buffer.print(allocator, "{d}", .{line.len});
        try buffer.appendSlice(allocator, "\r\n");
        try buffer.appendSlice(allocator, line);
        try buffer.appendSlice(allocator, "\r\n");
    }

    return buffer.toOwnedSlice(allocator);
}

/// Format a single ACL log entry as a RESP2 flat array (20 elements = 10 key-value pairs).
fn formatLogEntry(allocator: Allocator, entry: *const ACLStorage.LogEntry, current_ts: i64) ![]const u8 {
    var buf = std.ArrayList(u8).empty;
    errdefer buf.deinit(allocator);

    // *20\r\n — 10 key-value pairs
    try buf.appendSlice(allocator, "*20\r\n");

    // 1. count
    try buf.appendSlice(allocator, "$5\r\ncount\r\n");
    const count_str = try std.fmt.allocPrint(allocator, ":{d}\r\n", .{entry.count});
    defer allocator.free(count_str);
    try buf.appendSlice(allocator, count_str);

    // 2. reason
    try buf.appendSlice(allocator, "$6\r\nreason\r\n");
    const reason_str: []const u8 = switch (entry.reason) {
        .auth => "auth",
        .command => "command",
        .key => "key",
        .channel => "channel",
    };
    const reason_resp = try std.fmt.allocPrint(allocator, "${d}\r\n{s}\r\n", .{ reason_str.len, reason_str });
    defer allocator.free(reason_resp);
    try buf.appendSlice(allocator, reason_resp);

    // 3. context (always "toplevel" — no multi/Lua context tracking)
    try buf.appendSlice(allocator, "$7\r\ncontext\r\n");
    try buf.appendSlice(allocator, "$8\r\ntoplevel\r\n");

    // 4. object
    try buf.appendSlice(allocator, "$6\r\nobject\r\n");
    const obj_resp = try std.fmt.allocPrint(allocator, "${d}\r\n{s}\r\n", .{ entry.object.len, entry.object });
    defer allocator.free(obj_resp);
    try buf.appendSlice(allocator, obj_resp);

    // 5. username
    try buf.appendSlice(allocator, "$8\r\nusername\r\n");
    const user_resp = try std.fmt.allocPrint(allocator, "${d}\r\n{s}\r\n", .{ entry.username.len, entry.username });
    defer allocator.free(user_resp);
    try buf.appendSlice(allocator, user_resp);

    // 6. age-seconds (float string: seconds since entry was created)
    try buf.appendSlice(allocator, "$11\r\nage-seconds\r\n");
    const age = @as(f64, @floatFromInt(current_ts - entry.timestamp_sec));
    const age_str = try std.fmt.allocPrint(allocator, "{d:.3}", .{age});
    defer allocator.free(age_str);
    const age_resp = try std.fmt.allocPrint(allocator, "${d}\r\n{s}\r\n", .{ age_str.len, age_str });
    defer allocator.free(age_resp);
    try buf.appendSlice(allocator, age_resp);

    // 7. client-info
    try buf.appendSlice(allocator, "$11\r\nclient-info\r\n");
    const info_resp = try std.fmt.allocPrint(allocator, "${d}\r\n{s}\r\n", .{ entry.client_info.len, entry.client_info });
    defer allocator.free(info_resp);
    try buf.appendSlice(allocator, info_resp);

    // 8. entry-id
    try buf.appendSlice(allocator, "$8\r\nentry-id\r\n");
    const id_str = try std.fmt.allocPrint(allocator, ":{d}\r\n", .{entry.entry_id});
    defer allocator.free(id_str);
    try buf.appendSlice(allocator, id_str);

    // 9. timestamp-created
    try buf.appendSlice(allocator, "$17\r\ntimestamp-created\r\n");
    const ts_str = try std.fmt.allocPrint(allocator, ":{d}\r\n", .{entry.timestamp_sec});
    defer allocator.free(ts_str);
    try buf.appendSlice(allocator, ts_str);

    // 10. timestamp-last-updated
    try buf.appendSlice(allocator, "$22\r\ntimestamp-last-updated\r\n");
    const ts_last_str = try std.fmt.allocPrint(allocator, ":{d}\r\n", .{entry.timestamp_last_sec});
    defer allocator.free(ts_last_str);
    try buf.appendSlice(allocator, ts_last_str);

    return buf.toOwnedSlice(allocator);
}

/// ACL LOG [count | RESET] — Return or clear ACL security log entries.
pub fn cmdACLLog(
    allocator: Allocator,
    args: []const RespValue,
    storage: *Storage,
) ![]const u8 {
    var w = Writer.init(allocator);
    defer w.deinit();

    var count: usize = 0; // 0 = all entries

    if (args.len >= 2) {
        const subcmd = switch (args[1]) {
            .bulk_string => |s| s,
            else => return w.writeError("ERR invalid argument for 'acl log' command"),
        };

        var subcmd_upper_buf: [16]u8 = undefined;
        const subcmd_upper = std.ascii.upperString(&subcmd_upper_buf, subcmd[0..@min(subcmd.len, 16)]);

        if (std.mem.eql(u8, subcmd_upper, "RESET")) {
            if (storage.acl) |acl_store| {
                acl_store.resetLog();
            }
            return w.writeOK();
        }

        const n = numbers.parseInt(u64, subcmd) catch {
            return w.writeError("ERR Invalid arguments");
        };
        count = @intCast(n);
    }

    const acl_store = storage.acl orelse return w.writeArray(&[_]RespValue{});
    const entries = acl_store.getLogEntries(count);

    if (entries.len == 0) return w.writeArray(&[_]RespValue{});

    var buf = std.ArrayList(u8).empty;
    errdefer buf.deinit(allocator);

    const header = try std.fmt.allocPrint(allocator, "*{d}\r\n", .{entries.len});
    defer allocator.free(header);
    try buf.appendSlice(allocator, header);

    const now = clock.unix_s(storage.io);
    // Return newest-first
    var i = entries.len;
    while (i > 0) {
        i -= 1;
        const entry_bytes = try formatLogEntry(allocator, &entries[i], now);
        defer allocator.free(entry_bytes);
        try buf.appendSlice(allocator, entry_bytes);
    }

    return buf.toOwnedSlice(allocator);
}

const NO_ACL_FILE_ERROR = "ERR This Redis instance is not configured to use an ACL file. You may want to specify users via the ACL SETUSER command and then issue a CONFIG REWRITE (assuming you have a Redis configuration file set) in order to store users in the Redis configuration.";

/// ACL SAVE — Persist current ACL rules to the file named by the `aclfile` config parameter.
/// Errors if `aclfile` is unset, matching Redis's requirement that ACL persistence be
/// backed by a real file rather than the inline `--user` config directives.
pub fn cmdACLSave(
    allocator: Allocator,
    storage: *Storage,
    _: []const RespValue,
) ![]const u8 {
    var w = Writer.init(allocator);
    defer w.deinit();

    const maybe_path = try storage.config.getAsString(allocator, "aclfile");
    defer if (maybe_path) |p| allocator.free(p);
    const aclfile_path = maybe_path orelse "";
    if (aclfile_path.len == 0) {
        return w.writeError(NO_ACL_FILE_ERROR);
    }

    const acl_store = storage.acl orelse return w.writeError("ERR ACL not initialized");

    const usernames = try acl_store.listUsernames(allocator);
    defer {
        for (usernames) |name| allocator.free(name);
        allocator.free(usernames);
    }

    var buf = std.ArrayList(u8).empty;
    defer buf.deinit(allocator);

    for (usernames) |username| {
        const user = acl_store.getUser(username) orelse continue;
        const line = try user.formatAclLine(allocator);
        defer allocator.free(line);
        try buf.appendSlice(allocator, line);
        try buf.appendSlice(allocator, "\n");
    }

    std.Io.Dir.cwd().writeFile(storage.io, .{ .sub_path = aclfile_path, .data = buf.items }) catch {
        return w.writeError("ERR Failed to write ACL file");
    };

    return w.writeOK();
}

/// ACL LOAD — Discard the current in-memory ACL configuration and reload it from the
/// file named by the `aclfile` config parameter. The whole file is validated before
/// anything is applied: a malformed line aborts the load with no state change.
pub fn cmdACLLoad(
    allocator: Allocator,
    storage: *Storage,
    _: []const RespValue,
) ![]const u8 {
    var w = Writer.init(allocator);
    defer w.deinit();

    const maybe_path = try storage.config.getAsString(allocator, "aclfile");
    defer if (maybe_path) |p| allocator.free(p);
    const aclfile_path = maybe_path orelse "";
    if (aclfile_path.len == 0) {
        return w.writeError(NO_ACL_FILE_ERROR);
    }

    const contents = std.Io.Dir.cwd().readFileAlloc(
        storage.io,
        aclfile_path,
        allocator,
        .limited(16 * 1024 * 1024),
    ) catch |err| {
        return w.writeError(switch (err) {
            error.FileNotFound => "ERR I/O error while reading the ACL file: No such file or directory",
            else => "ERR I/O error while reading the ACL file",
        });
    };
    defer allocator.free(contents);

    const ParsedUser = struct {
        username: []const u8,
        tokens: std.ArrayList([]const u8),
    };
    var parsed = std.ArrayList(ParsedUser).empty;
    defer {
        for (parsed.items) |*entry| entry.tokens.deinit(allocator);
        parsed.deinit(allocator);
    }

    var line_iter = std.mem.tokenizeAny(u8, contents, "\n");
    while (line_iter.next()) |raw_line| {
        const line = std.mem.trim(u8, raw_line, " \t\r");
        if (line.len == 0 or line[0] == '#') continue;

        var tok_iter = std.mem.tokenizeAny(u8, line, " \t");
        const first = tok_iter.next() orelse continue;
        if (!std.mem.eql(u8, first, "user")) {
            return w.writeError("ERR Invalid ACL file format: expected line to start with 'user'");
        }
        const username = tok_iter.next() orelse {
            return w.writeError("ERR Invalid ACL file format: missing username");
        };

        var tokens = std.ArrayList([]const u8).empty;
        errdefer tokens.deinit(allocator);
        while (tok_iter.next()) |tok| try tokens.append(allocator, tok);

        validateRuleTokens(allocator, tokens.items) catch |err| {
            tokens.deinit(allocator);
            return w.writeError(switch (err) {
                PermissionChangeError.InvalidCategory => "ERR invalid category in ACL file",
                PermissionChangeError.InvalidRule => "ERR invalid rule in ACL file",
                else => "ERR invalid ACL file content",
            });
        };

        try parsed.append(allocator, .{ .username = username, .tokens = tokens });
    }

    const acl_store = storage.acl orelse return w.writeError("ERR ACL not initialized");

    // Every line validated above — now clear existing users and apply the file atomically.
    const existing = try acl_store.listUsernames(allocator);
    defer {
        for (existing) |name| allocator.free(name);
        allocator.free(existing);
    }
    for (existing) |name| {
        if (std.mem.eql(u8, name, "default")) continue;
        _ = acl_store.deleteUser(name) catch {};
    }
    try acl_store.resetDefaultUser();

    for (parsed.items) |entry| {
        applyUserRuleTokens(allocator, storage, entry.username, entry.tokens.items) catch {
            return w.writeError("ERR Failed to apply ACL rules from file");
        };
    }

    return w.writeOK();
}

/// ACL GENPASS [bits]
/// Generate a cryptographically random password as a hex string.
/// Default: 512 bits (128 hex characters).
/// With bits: 1-4096 bits, rounded up to nearest multiple of 4.
pub fn cmdACLGenpass(
    io: std.Io,
    allocator: Allocator,
    args: []const RespValue,
) ![]const u8 {
    var w = Writer.init(allocator);
    defer w.deinit();

    if (args.len > 2) {
        return w.writeError("ERR wrong number of arguments for 'acl|genpass' command");
    }

    var bits: u32 = 512;
    if (args.len == 2) {
        const bits_str = switch (args[1]) {
            .bulk_string => |s| s,
            else => return w.writeError("ERR Invalid arguments"),
        };
        const parsed = numbers.parseInt(i64, bits_str) catch {
            return w.writeError("ERR Invalid arguments");
        };
        if (parsed < 1 or parsed > 4096) {
            return w.writeError("ERR Invalid bits value: use a value >= 1 and <= 4096");
        }
        bits = @intCast(parsed);
    }

    // Round up to nearest multiple of 4 (each hex char = 4 bits)
    if (bits % 4 != 0) {
        bits = (bits / 4) * 4 + 4;
    }
    const num_hex_chars = bits / 4;

    // Generate random bytes: ceil(num_hex_chars / 2) bytes
    const num_bytes = (num_hex_chars + 1) / 2;
    const random_bytes = try allocator.alloc(u8, num_bytes);
    defer allocator.free(random_bytes);
    try io.randomSecure(random_bytes);

    // Convert to hex string
    var hex_buf = try allocator.alloc(u8, num_hex_chars);
    defer allocator.free(hex_buf);
    var i: usize = 0;
    var byte_idx: usize = 0;
    while (i < num_hex_chars) {
        const nibble: u8 = if (i % 2 == 0)
            (random_bytes[byte_idx] >> 4) & 0x0F
        else blk: {
            const n = random_bytes[byte_idx] & 0x0F;
            byte_idx += 1;
            break :blk n;
        };
        hex_buf[i] = if (nibble < 10) '0' + nibble else 'a' + (nibble - 10);
        i += 1;
    }

    return w.writeBulkString(hex_buf);
}

/// ACL DRYRUN username command [arg [arg ...]]
/// Check if a user has permission to execute a command without executing it.
/// Returns +OK if allowed, or error message if denied.
pub fn cmdACLDryrun(
    allocator: Allocator,
    storage: *Storage,
    args: []const RespValue,
) ![]const u8 {
    var w = Writer.init(allocator);
    defer w.deinit();

    if (args.len < 3) {
        return w.writeError("ERR wrong number of arguments for 'acl|dryrun' command");
    }

    const username = switch (args[1]) {
        .bulk_string => |s| s,
        else => return w.writeError("ERR Invalid argument for 'acl|dryrun' username"),
    };

    const command = switch (args[2]) {
        .bulk_string => |s| s,
        else => return w.writeError("ERR Invalid argument for 'acl|dryrun' command"),
    };

    const acl = storage.acl orelse {
        // No ACL store: deny nothing (open mode)
        return w.writeOK();
    };

    const user = acl.getUser(username) orelse {
        var buf: [256]u8 = undefined;
        const err_msg = try std.fmt.bufPrint(&buf, "ERR User '{s}' not found", .{username});
        return w.writeError(err_msg);
    };

    if (!user.enabled) {
        var buf: [256]u8 = undefined;
        const err_msg = try std.fmt.bufPrint(&buf, "NOPERM User {s} is disabled.", .{username});
        return w.writeError(err_msg);
    }

    // Uppercase the command for comparison
    var cmd_upper_buf: [64]u8 = undefined;
    const cmd_upper = std.ascii.upperString(
        cmd_upper_buf[0..@min(command.len, 64)],
        command[0..@min(command.len, 64)],
    );

    if (!user.hasCommandPermission(cmd_upper)) {
        var buf: [512]u8 = undefined;
        const err_msg = try std.fmt.bufPrint(
            &buf,
            "NOPERM User {s} has no permissions to run the '{s}' command",
            .{ username, command },
        );
        return w.writeError(err_msg);
    }

    return w.writeOK();
}

// Unit tests
test "ACL WHOAMI returns authenticated username" {
    const allocator = std.testing.allocator;
    var storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    var client_registry = ClientRegistry.init(allocator, std.testing.io);
    defer client_registry.deinit();
    const client_id = try client_registry.registerClient("127.0.0.1:54321", 10);

    const args = [_]RespValue{
        RespValue{ .bulk_string = "ACL" },
        RespValue{ .bulk_string = "WHOAMI" },
    };

    // Unauthenticated → returns "default"
    const result = try cmdACLWhoami(allocator, &args, &client_registry, client_id);
    defer allocator.free(result);
    try std.testing.expect(std.mem.find(u8, result, "default") != null);
}

test "ACL WHOAMI returns real username after auth" {
    const allocator = std.testing.allocator;
    var storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    var client_registry = ClientRegistry.init(allocator, std.testing.io);
    defer client_registry.deinit();
    const client_id = try client_registry.registerClient("127.0.0.1:54322", 10);

    try client_registry.setAuthenticatedUser(client_id, "alice");

    const args = [_]RespValue{
        RespValue{ .bulk_string = "ACL" },
        RespValue{ .bulk_string = "WHOAMI" },
    };

    const result = try cmdACLWhoami(allocator, &args, &client_registry, client_id);
    defer allocator.free(result);
    try std.testing.expect(std.mem.find(u8, result, "alice") != null);
}

test "ACL LIST returns users from ACL store" {
    const allocator = std.testing.allocator;
    var storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const args = [_]RespValue{
        RespValue{ .bulk_string = "ACL" },
        RespValue{ .bulk_string = "LIST" },
    };

    const result = try cmdACLList(allocator, &args, &storage);
    defer allocator.free(result);

    // Should contain the default user rule
    try std.testing.expect(std.mem.find(u8, result, "default") != null);
    // Should be a valid array
    try std.testing.expect(result[0] == '*');
}

test "ACL USERS returns usernames from ACL store" {
    const allocator = std.testing.allocator;
    var storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const args = [_]RespValue{
        RespValue{ .bulk_string = "ACL" },
        RespValue{ .bulk_string = "USERS" },
    };

    const result = try cmdACLUsers(allocator, &args, &storage);
    defer allocator.free(result);

    try std.testing.expect(std.mem.find(u8, result, "default") != null);
    // Should include the default user
    try std.testing.expect(result[0] == '*');
}

test "ACL GETUSER default user returns proper format" {
    const allocator = std.testing.allocator;
    var storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const args = [_]RespValue{
        RespValue{ .bulk_string = "ACL" },
        RespValue{ .bulk_string = "GETUSER" },
        RespValue{ .bulk_string = "default" },
    };

    const result = try cmdACLGetuser(allocator, &args, &storage, .RESP2);
    defer allocator.free(result);

    // Should be a valid RESP array starting with *
    try std.testing.expect(result[0] == '*');
    // Should contain required field names
    try std.testing.expect(std.mem.find(u8, result, "flags") != null);
    try std.testing.expect(std.mem.find(u8, result, "passwords") != null);
    try std.testing.expect(std.mem.find(u8, result, "commands") != null);
    try std.testing.expect(std.mem.find(u8, result, "keys") != null);
}

test "ACL GETUSER default user RESP3 returns map format" {
    const allocator = std.testing.allocator;
    var storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const args = [_]RespValue{
        RespValue{ .bulk_string = "ACL" },
        RespValue{ .bulk_string = "GETUSER" },
        RespValue{ .bulk_string = "default" },
    };

    const result = try cmdACLGetuser(allocator, &args, &storage, .RESP3);
    defer allocator.free(result);

    // RESP3 map starts with %6 (6 key-value pairs)
    try std.testing.expect(std.mem.startsWith(u8, result, "%6\r\n"));
    try std.testing.expect(std.mem.find(u8, result, "flags") != null);
    try std.testing.expect(std.mem.find(u8, result, "passwords") != null);
    try std.testing.expect(std.mem.find(u8, result, "commands") != null);
    try std.testing.expect(std.mem.find(u8, result, "keys") != null);
    try std.testing.expect(std.mem.find(u8, result, "channels") != null);
    try std.testing.expect(std.mem.find(u8, result, "selectors") != null);
}

test "ACL GETUSER RESP3 real ACL store user returns map with nested arrays" {
    const allocator = std.testing.allocator;
    var storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const setuser_args = [_]RespValue{
        RespValue{ .bulk_string = "ACL" },
        RespValue{ .bulk_string = "SETUSER" },
        RespValue{ .bulk_string = "resp3user" },
        RespValue{ .bulk_string = "on" },
        RespValue{ .bulk_string = ">secret" },
        RespValue{ .bulk_string = "~foo:*" },
        RespValue{ .bulk_string = "+@all" },
    };
    const setuser_result = try cmdACLSetuser(allocator, &storage, &setuser_args);
    defer allocator.free(setuser_result);

    const getuser_args = [_]RespValue{
        RespValue{ .bulk_string = "ACL" },
        RespValue{ .bulk_string = "GETUSER" },
        RespValue{ .bulk_string = "resp3user" },
    };
    const result = try cmdACLGetuser(allocator, &getuser_args, &storage, .RESP3);
    defer allocator.free(result);

    try std.testing.expect(std.mem.startsWith(u8, result, "%6\r\n"));
    // "on" flag present, nopass absent (password was set)
    try std.testing.expect(std.mem.find(u8, result, "on") != null);
    try std.testing.expect(std.mem.find(u8, result, "nopass") == null);
    // Password stored with "#" hash-prefix representation
    try std.testing.expect(std.mem.find(u8, result, "#secret") != null);
    // Key pattern preserved with "~" prefix inside nested array
    try std.testing.expect(std.mem.find(u8, result, "~foo:*") != null);
    // Commands string
    try std.testing.expect(std.mem.find(u8, result, "+@all") != null);
}

test "ACL GETUSER unknown user RESP3 returns nil" {
    const allocator = std.testing.allocator;
    var storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const args = [_]RespValue{
        RespValue{ .bulk_string = "ACL" },
        RespValue{ .bulk_string = "GETUSER" },
        RespValue{ .bulk_string = "nonexistent" },
    };

    const result = try cmdACLGetuser(allocator, &args, &storage, .RESP3);
    defer allocator.free(result);

    try std.testing.expectEqualStrings("$-1\r\n", result);
}

test "ACL GETUSER unknown user returns nil" {
    const allocator = std.testing.allocator;
    var storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const args = [_]RespValue{
        RespValue{ .bulk_string = "ACL" },
        RespValue{ .bulk_string = "GETUSER" },
        RespValue{ .bulk_string = "nonexistent" },
    };

    const result = try cmdACLGetuser(allocator, &args, &storage, .RESP2);
    defer allocator.free(result);

    // Non-existent user → null bulk string
    try std.testing.expectEqualStrings("$-1\r\n", result);
}

test "ACL SETUSER creates user" {
    const allocator = std.testing.allocator;

    const args = [_]RespValue{
        RespValue{ .bulk_string = "ACL" },
        RespValue{ .bulk_string = "SETUSER" },
        RespValue{ .bulk_string = "testuser" },
    };

    const result = try cmdACLSetuser(allocator, &args);
    defer allocator.free(result);

    try std.testing.expect(std.mem.find(u8, result, "+OK\r\n") != null);
}

test "ACL DELUSER cannot delete default" {
    const allocator = std.testing.allocator;

    const args = [_]RespValue{
        RespValue{ .bulk_string = "ACL" },
        RespValue{ .bulk_string = "DELUSER" },
        RespValue{ .bulk_string = "default" },
    };

    const result = try cmdACLDeluser(allocator, &args);
    defer allocator.free(result);

    try std.testing.expect(std.mem.find(u8, result, "-ERR") != null);
}

test "ACL LOG returns empty array by default" {
    const allocator = std.testing.allocator;
    var storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const args = [_]RespValue{
        RespValue{ .bulk_string = "ACL" },
        RespValue{ .bulk_string = "LOG" },
    };

    const result = try cmdACLLog(allocator, &args, &storage);
    defer allocator.free(result);

    // Empty array: *0\r\n (no violations yet)
    try std.testing.expectEqualStrings("*0\r\n", result);
}

test "ACL LOG RESET returns OK" {
    const allocator = std.testing.allocator;
    var storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const args = [_]RespValue{
        RespValue{ .bulk_string = "ACL" },
        RespValue{ .bulk_string = "LOG" },
        RespValue{ .bulk_string = "RESET" },
    };

    const result = try cmdACLLog(allocator, &args, &storage);
    defer allocator.free(result);

    try std.testing.expect(std.mem.eql(u8, result, "+OK\r\n"));
}

test "ACL LOG with count returns empty array" {
    const allocator = std.testing.allocator;
    var storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const args = [_]RespValue{
        RespValue{ .bulk_string = "ACL" },
        RespValue{ .bulk_string = "LOG" },
        RespValue{ .bulk_string = "10" },
    };

    const result = try cmdACLLog(allocator, &args, &storage);
    defer allocator.free(result);

    // Empty array (no violations logged yet)
    try std.testing.expectEqualStrings("*0\r\n", result);
}

test "ACL LOG records violations and returns them" {
    const allocator = std.testing.allocator;
    var storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    // Add a violation directly to the ACL store
    const acl_store = storage.acl orelse return error.SkipZigTest;
    acl_store.addLogEntry(.command, "SET", "alice", "127.0.0.1:12345");

    const args = [_]RespValue{
        RespValue{ .bulk_string = "ACL" },
        RespValue{ .bulk_string = "LOG" },
    };

    const result = try cmdACLLog(allocator, &args, &storage);
    defer allocator.free(result);

    // Should have 1 entry: *1\r\n
    try std.testing.expect(std.mem.startsWith(u8, result, "*1\r\n"));
    // Entry should contain the violation fields
    try std.testing.expect(std.mem.find(u8, result, "reason") != null);
    try std.testing.expect(std.mem.find(u8, result, "command") != null);
    try std.testing.expect(std.mem.find(u8, result, "SET") != null);
    try std.testing.expect(std.mem.find(u8, result, "alice") != null);
    try std.testing.expect(std.mem.find(u8, result, "username") != null);
    try std.testing.expect(std.mem.find(u8, result, "entry-id") != null);
}

test "ACL LOG RESET clears violations" {
    const allocator = std.testing.allocator;
    var storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const acl_store = storage.acl orelse return error.SkipZigTest;
    acl_store.addLogEntry(.key, "GET", "bob", "10.0.0.1:9999");
    acl_store.addLogEntry(.auth, "SET", "(noauth)", "10.0.0.2:8888");

    // Verify entries exist
    const before_args = [_]RespValue{
        RespValue{ .bulk_string = "ACL" },
        RespValue{ .bulk_string = "LOG" },
    };
    const before = try cmdACLLog(allocator, &before_args, &storage);
    defer allocator.free(before);
    try std.testing.expect(std.mem.startsWith(u8, before, "*2\r\n"));

    // Reset
    const reset_args = [_]RespValue{
        RespValue{ .bulk_string = "ACL" },
        RespValue{ .bulk_string = "LOG" },
        RespValue{ .bulk_string = "RESET" },
    };
    const reset_result = try cmdACLLog(allocator, &reset_args, &storage);
    defer allocator.free(reset_result);
    try std.testing.expectEqualStrings("+OK\r\n", reset_result);

    // Verify log is empty
    const after = try cmdACLLog(allocator, &before_args, &storage);
    defer allocator.free(after);
    try std.testing.expectEqualStrings("*0\r\n", after);
}

test "ACL LOG count limits returned entries" {
    const allocator = std.testing.allocator;
    var storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const acl_store = storage.acl orelse return error.SkipZigTest;
    acl_store.addLogEntry(.command, "GET", "user1", "127.0.0.1:1");
    acl_store.addLogEntry(.command, "SET", "user2", "127.0.0.1:2");
    acl_store.addLogEntry(.key, "DEL", "user3", "127.0.0.1:3");

    // ACL LOG 2 — should return 2 newest entries
    const args = [_]RespValue{
        RespValue{ .bulk_string = "ACL" },
        RespValue{ .bulk_string = "LOG" },
        RespValue{ .bulk_string = "2" },
    };
    const result = try cmdACLLog(allocator, &args, &storage);
    defer allocator.free(result);
    try std.testing.expect(std.mem.startsWith(u8, result, "*2\r\n"));
}

test "ACL SAVE errors when aclfile is not configured" {
    const allocator = std.testing.allocator;
    var storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const args = [_]RespValue{
        RespValue{ .bulk_string = "ACL" },
        RespValue{ .bulk_string = "SAVE" },
    };

    const result = try cmdACLSave(allocator, &storage, &args);
    defer allocator.free(result);

    try std.testing.expect(std.mem.startsWith(u8, result, "-ERR"));
    try std.testing.expect(std.mem.find(u8, result, "ACL file") != null);
}

test "ACL LOAD errors when aclfile is not configured" {
    const allocator = std.testing.allocator;
    var storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    const args = [_]RespValue{
        RespValue{ .bulk_string = "ACL" },
        RespValue{ .bulk_string = "LOAD" },
    };

    const result = try cmdACLLoad(allocator, &storage, &args);
    defer allocator.free(result);

    try std.testing.expect(std.mem.startsWith(u8, result, "-ERR"));
    try std.testing.expect(std.mem.find(u8, result, "ACL file") != null);
}

test "ACL SAVE writes users to aclfile, ACL LOAD round-trips them back" {
    const allocator = std.testing.allocator;
    var storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    var tmp_dir = std.testing.tmpDir(.{});
    defer tmp_dir.cleanup();
    const path = try tmp_dir.dir.realPathFileAlloc(std.testing.io, ".", allocator);
    defer allocator.free(path);
    const aclfile_path = try std.fs.path.join(allocator, &.{ path, "users.acl" });
    defer allocator.free(aclfile_path);

    try storage.config.set("aclfile", aclfile_path);

    // Create a non-default user with a password, restricted key pattern, and one
    // explicitly allowed command.
    const setuser_args = [_]RespValue{
        RespValue{ .bulk_string = "SETUSER" },
        RespValue{ .bulk_string = "alice" },
        RespValue{ .bulk_string = "on" },
        RespValue{ .bulk_string = ">secret123" },
        RespValue{ .bulk_string = "~cache:*" },
        RespValue{ .bulk_string = "+GET" },
    };
    const setuser_result = try cmdACLSetuser(allocator, &storage, &setuser_args);
    defer allocator.free(setuser_result);
    try std.testing.expect(std.mem.eql(u8, setuser_result, "+OK\r\n"));

    const save_args = [_]RespValue{RespValue{ .bulk_string = "SAVE" }};
    const save_result = try cmdACLSave(allocator, &storage, &save_args);
    defer allocator.free(save_result);
    try std.testing.expect(std.mem.eql(u8, save_result, "+OK\r\n"));

    // The file on disk should contain both the default user and alice.
    const contents = try tmp_dir.dir.readFileAlloc(allocator, "users.acl", 1024 * 1024);
    defer allocator.free(contents);
    try std.testing.expect(std.mem.find(u8, contents, "user default on nopass allkeys +@all") != null);
    try std.testing.expect(std.mem.find(u8, contents, "user alice on >secret123 ~cache:* -@all +GET") != null);

    // Mutate alice further so LOAD has something real to revert.
    const setuser_args2 = [_]RespValue{
        RespValue{ .bulk_string = "SETUSER" },
        RespValue{ .bulk_string = "alice" },
        RespValue{ .bulk_string = "off" },
    };
    const setuser_result2 = try cmdACLSetuser(allocator, &storage, &setuser_args2);
    defer allocator.free(setuser_result2);

    // Add a throwaway user that only exists in memory, not in the file.
    const setuser_args3 = [_]RespValue{
        RespValue{ .bulk_string = "SETUSER" },
        RespValue{ .bulk_string = "bob" },
        RespValue{ .bulk_string = "on" },
    };
    const setuser_result3 = try cmdACLSetuser(allocator, &storage, &setuser_args3);
    defer allocator.free(setuser_result3);

    const load_args = [_]RespValue{RespValue{ .bulk_string = "LOAD" }};
    const load_result = try cmdACLLoad(allocator, &storage, &load_args);
    defer allocator.free(load_result);
    try std.testing.expect(std.mem.eql(u8, load_result, "+OK\r\n"));

    const acl_store = storage.acl.?;
    const alice = acl_store.getUser("alice").?;
    try std.testing.expect(alice.enabled); // restored from file (was turned off before LOAD)
    try std.testing.expectEqualStrings("secret123", alice.password.?);
    try std.testing.expect(!alice.all_keys_allowed);
    try std.testing.expectEqual(@as(usize, 1), alice.allowed_key_patterns.items.len);
    try std.testing.expectEqualStrings("cache:*", alice.allowed_key_patterns.items[0]);
    try std.testing.expect(alice.allowed_commands.contains("GET"));

    // bob was never persisted to the file, so LOAD should have dropped it.
    try std.testing.expect(acl_store.getUser("bob") == null);
}

test "ACL LOAD rejects a malformed ACL file without mutating existing state" {
    const allocator = std.testing.allocator;
    var storage = try Storage.init(allocator, std.testing.io, 6379, "127.0.0.1");
    defer storage.deinit();

    var tmp_dir = std.testing.tmpDir(.{});
    defer tmp_dir.cleanup();
    const path = try tmp_dir.dir.realPathFileAlloc(std.testing.io, ".", allocator);
    defer allocator.free(path);
    const aclfile_path = try std.fs.path.join(allocator, &.{ path, "bad.acl" });
    defer allocator.free(aclfile_path);

    try storage.config.set("aclfile", aclfile_path);
    try tmp_dir.dir.writeFile(std.testing.io, .{
        .sub_path = "bad.acl",
        .data = "user broken +@not-a-real-category\n",
    });

    // Seed an in-memory user that should survive the rejected load.
    const setuser_args = [_]RespValue{
        RespValue{ .bulk_string = "SETUSER" },
        RespValue{ .bulk_string = "carol" },
        RespValue{ .bulk_string = "on" },
    };
    const setuser_result = try cmdACLSetuser(allocator, &storage, &setuser_args);
    defer allocator.free(setuser_result);

    const load_args = [_]RespValue{RespValue{ .bulk_string = "LOAD" }};
    const load_result = try cmdACLLoad(allocator, &storage, &load_args);
    defer allocator.free(load_result);

    try std.testing.expect(std.mem.startsWith(u8, load_result, "-ERR"));
    // State must be untouched: carol should still exist, and no "broken" user created.
    try std.testing.expect(storage.acl.?.getUser("carol") != null);
    try std.testing.expect(storage.acl.?.getUser("broken") == null);
}

test "ACL CAT lists categories" {
    const allocator = std.testing.allocator;

    const args = [_]RespValue{
        RespValue{ .bulk_string = "ACL" },
        RespValue{ .bulk_string = "CAT" },
    };

    const result = try cmdACLCat(allocator, &args);
    defer allocator.free(result);

    try std.testing.expect(std.mem.find(u8, result, "keyspace") != null);
    try std.testing.expect(std.mem.find(u8, result, "string") != null);
}

test "parsePermissionRules handles +@fast" {
    const allocator = std.testing.allocator;

    const rules = [_][]const u8{"+@fast"};
    const result = try parsePermissionRules(allocator, &rules);
    defer {
        var iter = result.allowed_commands.keyIterator();
        while (iter.next()) |key| {
            allocator.free(key.*);
        }
        result.allowed_commands.deinit();

        iter = result.denied_commands.keyIterator();
        while (iter.next()) |key| {
            allocator.free(key.*);
        }
        result.denied_commands.deinit();

        result.allowed_categories.deinit();
        result.denied_categories.deinit();
    }

    try std.testing.expect(!result.all_commands_allowed);
    try std.testing.expect(result.allowed_categories.contains(CommandCategory.fast));
}

test "parsePermissionRules handles +GET -SET" {
    const allocator = std.testing.allocator;

    const rules = [_][]const u8{ "+GET", "-SET" };
    const result = try parsePermissionRules(allocator, &rules);
    defer {
        var iter = result.allowed_commands.keyIterator();
        while (iter.next()) |key| {
            allocator.free(key.*);
        }
        result.allowed_commands.deinit();

        iter = result.denied_commands.keyIterator();
        while (iter.next()) |key| {
            allocator.free(key.*);
        }
        result.denied_commands.deinit();

        result.allowed_categories.deinit();
        result.denied_categories.deinit();
    }

    try std.testing.expect(result.allowed_commands.contains("GET"));
    try std.testing.expect(result.denied_commands.contains("SET"));
}

test "parsePermissionRules handles allcommands" {
    const allocator = std.testing.allocator;

    const rules = [_][]const u8{"allcommands"};
    const result = try parsePermissionRules(allocator, &rules);
    defer {
        var iter = result.allowed_commands.keyIterator();
        while (iter.next()) |key| {
            allocator.free(key.*);
        }
        result.allowed_commands.deinit();

        iter = result.denied_commands.keyIterator();
        while (iter.next()) |key| {
            allocator.free(key.*);
        }
        result.denied_commands.deinit();

        result.allowed_categories.deinit();
        result.denied_categories.deinit();
    }

    try std.testing.expect(result.all_commands_allowed);
}

test "parsePermissionRules handles nocommands" {
    const allocator = std.testing.allocator;

    const rules = [_][]const u8{ "allcommands", "nocommands" };
    const result = try parsePermissionRules(allocator, &rules);
    defer {
        var iter = result.allowed_commands.keyIterator();
        while (iter.next()) |key| {
            allocator.free(key.*);
        }
        result.allowed_commands.deinit();

        iter = result.denied_commands.keyIterator();
        while (iter.next()) |key| {
            allocator.free(key.*);
        }
        result.denied_commands.deinit();

        result.allowed_categories.deinit();
        result.denied_categories.deinit();
    }

    try std.testing.expect(!result.all_commands_allowed);
}

test "parseKeyPatternRules parses ~pattern for full access" {
    const allocator = std.testing.allocator;

    const rules = [_][]const u8{ "~user:*", "~session:*" };
    const result = try parseKeyPatternRules(allocator, &rules);
    defer {
        for (result.allowed_key_patterns.items) |pattern| {
            allocator.free(pattern);
        }
        result.allowed_key_patterns.deinit(allocator);

        for (result.read_only_key_patterns.items) |pattern| {
            allocator.free(pattern);
        }
        result.read_only_key_patterns.deinit(allocator);

        for (result.write_only_key_patterns.items) |pattern| {
            allocator.free(pattern);
        }
        result.write_only_key_patterns.deinit(allocator);
    }

    try std.testing.expect(!result.all_keys_allowed);
    try std.testing.expectEqual(@as(usize, 2), result.allowed_key_patterns.items.len);
    try std.testing.expectEqualStrings("user:*", result.allowed_key_patterns.items[0]);
    try std.testing.expectEqualStrings("session:*", result.allowed_key_patterns.items[1]);
}

test "parseKeyPatternRules parses %R~pattern for read-only" {
    const allocator = std.testing.allocator;

    const rules = [_][]const u8{ "%R~cache:*", "%R~tmp:*" };
    const result = try parseKeyPatternRules(allocator, &rules);
    defer {
        for (result.allowed_key_patterns.items) |pattern| {
            allocator.free(pattern);
        }
        result.allowed_key_patterns.deinit(allocator);

        for (result.read_only_key_patterns.items) |pattern| {
            allocator.free(pattern);
        }
        result.read_only_key_patterns.deinit(allocator);

        for (result.write_only_key_patterns.items) |pattern| {
            allocator.free(pattern);
        }
        result.write_only_key_patterns.deinit(allocator);
    }

    try std.testing.expect(!result.all_keys_allowed);
    try std.testing.expectEqual(@as(usize, 2), result.read_only_key_patterns.items.len);
    try std.testing.expectEqualStrings("cache:*", result.read_only_key_patterns.items[0]);
    try std.testing.expectEqualStrings("tmp:*", result.read_only_key_patterns.items[1]);
}

test "parseKeyPatternRules parses %W~pattern for write-only" {
    const allocator = std.testing.allocator;

    const rules = [_][]const u8{ "%W~log:*", "%W~metric:*" };
    const result = try parseKeyPatternRules(allocator, &rules);
    defer {
        for (result.allowed_key_patterns.items) |pattern| {
            allocator.free(pattern);
        }
        result.allowed_key_patterns.deinit(allocator);

        for (result.read_only_key_patterns.items) |pattern| {
            allocator.free(pattern);
        }
        result.read_only_key_patterns.deinit(allocator);

        for (result.write_only_key_patterns.items) |pattern| {
            allocator.free(pattern);
        }
        result.write_only_key_patterns.deinit(allocator);
    }

    try std.testing.expect(!result.all_keys_allowed);
    try std.testing.expectEqual(@as(usize, 2), result.write_only_key_patterns.items.len);
    try std.testing.expectEqualStrings("log:*", result.write_only_key_patterns.items[0]);
    try std.testing.expectEqualStrings("metric:*", result.write_only_key_patterns.items[1]);
}

test "parseKeyPatternRules handles allkeys flag" {
    const allocator = std.testing.allocator;

    const rules = [_][]const u8{"allkeys"};
    const result = try parseKeyPatternRules(allocator, &rules);
    defer {
        for (result.allowed_key_patterns.items) |pattern| {
            allocator.free(pattern);
        }
        result.allowed_key_patterns.deinit(allocator);

        for (result.read_only_key_patterns.items) |pattern| {
            allocator.free(pattern);
        }
        result.read_only_key_patterns.deinit(allocator);

        for (result.write_only_key_patterns.items) |pattern| {
            allocator.free(pattern);
        }
        result.write_only_key_patterns.deinit(allocator);
    }

    try std.testing.expect(result.all_keys_allowed);
    try std.testing.expectEqual(@as(usize, 0), result.allowed_key_patterns.items.len);
}

test "parseKeyPatternRules handles resetkeys flag" {
    const allocator = std.testing.allocator;

    const rules = [_][]const u8{ "allkeys", "resetkeys" };
    const result = try parseKeyPatternRules(allocator, &rules);
    defer {
        for (result.allowed_key_patterns.items) |pattern| {
            allocator.free(pattern);
        }
        result.allowed_key_patterns.deinit(allocator);

        for (result.read_only_key_patterns.items) |pattern| {
            allocator.free(pattern);
        }
        result.read_only_key_patterns.deinit(allocator);

        for (result.write_only_key_patterns.items) |pattern| {
            allocator.free(pattern);
        }
        result.write_only_key_patterns.deinit(allocator);
    }

    try std.testing.expect(!result.all_keys_allowed);
    try std.testing.expectEqual(@as(usize, 0), result.allowed_key_patterns.items.len);
}

test "parseKeyPatternRules handles mixed pattern types" {
    const allocator = std.testing.allocator;

    const rules = [_][]const u8{ "~user:*", "%R~cache:*", "%W~log:*" };
    const result = try parseKeyPatternRules(allocator, &rules);
    defer {
        for (result.allowed_key_patterns.items) |pattern| {
            allocator.free(pattern);
        }
        result.allowed_key_patterns.deinit(allocator);

        for (result.read_only_key_patterns.items) |pattern| {
            allocator.free(pattern);
        }
        result.read_only_key_patterns.deinit(allocator);

        for (result.write_only_key_patterns.items) |pattern| {
            allocator.free(pattern);
        }
        result.write_only_key_patterns.deinit(allocator);
    }

    try std.testing.expect(!result.all_keys_allowed);
    try std.testing.expectEqual(@as(usize, 1), result.allowed_key_patterns.items.len);
    try std.testing.expectEqual(@as(usize, 1), result.read_only_key_patterns.items.len);
    try std.testing.expectEqual(@as(usize, 1), result.write_only_key_patterns.items.len);
}

test "ACL SETUSER parses key pattern rules" {
    const allocator = std.testing.allocator;

    const args = [_]RespValue{
        RespValue{ .bulk_string = "ACL" },
        RespValue{ .bulk_string = "SETUSER" },
        RespValue{ .bulk_string = "testuser" },
        RespValue{ .bulk_string = "~user:*" },
        RespValue{ .bulk_string = "%R~cache:*" },
        RespValue{ .bulk_string = "%W~log:*" },
        RespValue{ .bulk_string = "allkeys" },
        RespValue{ .bulk_string = "resetkeys" },
    };

    const result = try cmdACLSetuser(allocator, &args);
    defer allocator.free(result);

    try std.testing.expect(std.mem.find(u8, result, "+OK\r\n") != null);
}

test "parsePermissionRules implements left-to-right precedence" {
    const allocator = std.testing.allocator;

    // +GET then -GET: last rule wins, so GET should be denied
    const rules = [_][]const u8{ "+GET", "-GET" };
    const result = try parsePermissionRules(allocator, &rules);
    defer {
        var iter = result.allowed_commands.keyIterator();
        while (iter.next()) |key| {
            allocator.free(key.*);
        }
        result.allowed_commands.deinit();

        iter = result.denied_commands.keyIterator();
        while (iter.next()) |key| {
            allocator.free(key.*);
        }
        result.denied_commands.deinit();

        result.allowed_categories.deinit();
        result.denied_categories.deinit();
    }

    try std.testing.expect(!result.allowed_commands.contains("GET"));
    try std.testing.expect(result.denied_commands.contains("GET"));
}

// ────────────────────────────────────────────────────────────────────────────
// Integration Tests for Key Permission Enforcement (Iteration 124)
// ────────────────────────────────────────────────────────────────────────────

test "Key permission enforcement: pattern allows matching keys" {
    const allocator = std.testing.allocator;
    const ACLStore = @import("../storage/acl.zig").ACLStore;

    var acl_store = ACLStore.init(allocator, std.testing.io);
    defer acl_store.deinit();

    // Create user with ~user:* pattern (full access to user:* keys)
    var user = try ACLStore.User.init(allocator, "testuser");
    defer user.deinit();

    user.enabled = true;
    user.all_keys_allowed = false;
    try user.allowed_key_patterns.append(allocator, try allocator.dupe(u8, "user:*"));

    // Test that user CAN access user:123
    try std.testing.expect(user.hasKeyPermission("user:123", .read));
    try std.testing.expect(user.hasKeyPermission("user:123", .write));
    try std.testing.expect(user.hasKeyPermission("user:foo", .read));

    // Test that user CANNOT access other keys
    try std.testing.expect(!user.hasKeyPermission("cache:123", .read));
    try std.testing.expect(!user.hasKeyPermission("session:abc", .write));
}

test "Key permission enforcement: read-only pattern restricts writes" {
    const allocator = std.testing.allocator;
    const ACLStore = @import("../storage/acl.zig").ACLStore;

    var user = try ACLStore.User.init(allocator, "readonly_user");
    defer user.deinit();

    user.enabled = true;
    user.all_keys_allowed = false;
    try user.read_only_key_patterns.append(allocator, try allocator.dupe(u8, "cache:*"));

    // Can read cache:* keys
    try std.testing.expect(user.hasKeyPermission("cache:foo", .read));
    try std.testing.expect(user.hasKeyPermission("cache:bar", .read));

    // Cannot write to cache:* keys
    try std.testing.expect(!user.hasKeyPermission("cache:foo", .write));
    try std.testing.expect(!user.hasKeyPermission("cache:bar", .write));
}

test "Key permission enforcement: write-only pattern restricts reads" {
    const allocator = std.testing.allocator;
    const ACLStore = @import("../storage/acl.zig").ACLStore;

    var user = try ACLStore.User.init(allocator, "writeonly_user");
    defer user.deinit();

    user.enabled = true;
    user.all_keys_allowed = false;
    try user.write_only_key_patterns.append(allocator, try allocator.dupe(u8, "log:*"));

    // Can write to log:* keys
    try std.testing.expect(user.hasKeyPermission("log:event", .write));
    try std.testing.expect(user.hasKeyPermission("log:error", .write));

    // Cannot read from log:* keys
    try std.testing.expect(!user.hasKeyPermission("log:event", .read));
    try std.testing.expect(!user.hasKeyPermission("log:error", .read));
}

test "Key permission enforcement: all_keys_allowed grants access to all keys" {
    const allocator = std.testing.allocator;
    const ACLStore = @import("../storage/acl.zig").ACLStore;

    var user = try ACLStore.User.init(allocator, "admin");
    defer user.deinit();

    user.enabled = true;
    user.all_keys_allowed = true;

    // Can access any key with any permission
    try std.testing.expect(user.hasKeyPermission("any:key", .read));
    try std.testing.expect(user.hasKeyPermission("any:key", .write));
    try std.testing.expect(user.hasKeyPermission("another:key", .read));
    try std.testing.expect(user.hasKeyPermission("xyz", .write));
}

test "Key permission enforcement: empty patterns deny all keys" {
    const allocator = std.testing.allocator;
    const ACLStore = @import("../storage/acl.zig").ACLStore;

    var user = try ACLStore.User.init(allocator, "restricted");
    defer user.deinit();

    user.enabled = true;
    user.all_keys_allowed = false;
    // No patterns added — should deny all

    // Cannot access any key
    try std.testing.expect(!user.hasKeyPermission("user:123", .read));
    try std.testing.expect(!user.hasKeyPermission("cache:foo", .write));
    try std.testing.expect(!user.hasKeyPermission("any", .read));
}

test "Key permission enforcement: mixed patterns with precedence" {
    const allocator = std.testing.allocator;
    const ACLStore = @import("../storage/acl.zig").ACLStore;

    var user = try ACLStore.User.init(allocator, "mixed");
    defer user.deinit();

    user.enabled = true;
    user.all_keys_allowed = false;

    // Full access to user:*
    try user.allowed_key_patterns.append(allocator, try allocator.dupe(u8, "user:*"));
    // Read-only for cache:*
    try user.read_only_key_patterns.append(allocator, try allocator.dupe(u8, "cache:*"));
    // Write-only for log:*
    try user.write_only_key_patterns.append(allocator, try allocator.dupe(u8, "log:*"));

    // user:* — full access
    try std.testing.expect(user.hasKeyPermission("user:123", .read));
    try std.testing.expect(user.hasKeyPermission("user:123", .write));

    // cache:* — read only
    try std.testing.expect(user.hasKeyPermission("cache:foo", .read));
    try std.testing.expect(!user.hasKeyPermission("cache:foo", .write));

    // log:* — write only
    try std.testing.expect(!user.hasKeyPermission("log:error", .read));
    try std.testing.expect(user.hasKeyPermission("log:error", .write));

    // other:* — no access
    try std.testing.expect(!user.hasKeyPermission("other:key", .read));
    try std.testing.expect(!user.hasKeyPermission("other:key", .write));
}

test "Key permission enforcement: glob wildcard patterns" {
    const allocator = std.testing.allocator;
    const ACLStore = @import("../storage/acl.zig").ACLStore;

    var user = try ACLStore.User.init(allocator, "glob_user");
    defer user.deinit();

    user.enabled = true;
    user.all_keys_allowed = false;
    try user.allowed_key_patterns.append(allocator, try allocator.dupe(u8, "shard:[0-9]:*"));
    try user.allowed_key_patterns.append(allocator, try allocator.dupe(u8, "env:[abc]:*"));
    try user.allowed_key_patterns.append(allocator, try allocator.dupe(u8, "tmp:?:key"));

    // shard:[0-9]:* — matches single digit
    try std.testing.expect(user.hasKeyPermission("shard:1:data", .read));
    try std.testing.expect(user.hasKeyPermission("shard:9:config", .write));
    try std.testing.expect(!user.hasKeyPermission("shard:10:data", .read)); // two digits

    // env:[abc]:* — matches a, b, or c
    try std.testing.expect(user.hasKeyPermission("env:a:config", .read));
    try std.testing.expect(user.hasKeyPermission("env:b:setting", .write));
    try std.testing.expect(!user.hasKeyPermission("env:d:config", .read)); // d not in [abc]

    // tmp:?:key — matches single character
    try std.testing.expect(user.hasKeyPermission("tmp:x:key", .read));
    try std.testing.expect(user.hasKeyPermission("tmp:1:key", .write));
    try std.testing.expect(!user.hasKeyPermission("tmp:ab:key", .read)); // two chars
}
