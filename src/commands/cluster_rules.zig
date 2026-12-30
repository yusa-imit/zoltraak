//! What a server of a cluster does not run (`docs/adr/0001`): commands for keys that another server
//! has, for keys that are not all in one slot, and those that need more than one database. The
//! replies are those of Redis Cluster, which tell a client where to go.
//!
//! Allocation: the message, and for a moment the places of the keys.

const std = @import("std");
const group_rules = @import("group_rules.zig");
const Group = @import("../group.zig").Group;
const Slots = @import("../cluster/cluster.zig").Slots;
const Storage = @import("../storage/memory.zig").Storage;
const TxState = @import("transactions.zig").TxState;

const Allocator = std.mem.Allocator;

/// Why the server must not run the command, or null if it may.
pub fn refusal(
    gpa: Allocator,
    group: *const Group,
    storage: *const Storage,
    tx: *TxState,
    words: []const []const u8,
    is_write: bool,
    client_id: u64,
) !?[]const u8 {
    const cluster = if (group.cluster) |*cluster| cluster else return null;
    // What EXEC runs has passed this
    if (tx.is_in_exec and !tx.is_in_script) return null;
    if (refusesDatabase(words)) |message| return try gpa.dupe(u8, message);
    var arena_state: std.heap.ArenaAllocator = .init(gpa);
    defer arena_state.deinit();
    const is_exec = tx.active and std.ascii.eqlIgnoreCase(words[0], "EXEC");
    const slots = if (is_exec) tx.slots else try Slots.of(arena_state.allocator(), words);
    const has_write = is_write or is_exec and tx.has_write;
    const is_read = group_rules.Use.of(words) == .data and !has_write;
    // The keys of a transaction have to be together, and those that a script uses
    const is_apart = tx.is_in_script and tx.slots.join(slots) == .many;
    if (is_apart and slots != .none) return try gpa.dupe(u8, "ERR Script attempted to access " ++
        "keys that do not hash to the same slot");
    if (group.migration) |migration| if (tx.is_in_script and migration.holdsBack(slots)) {
        return try gpa.dupe(u8, "TRYAGAIN The slot of a key that the script did not name is on " ++
            "its way to another group");
    };
    const route = cluster.route(slots, .{
        .is_primary = group.server.repl.role == .primary,
        .leader = group.leaderNow(),
        .may_be_old = is_read and storage.cluster.hasReadonly(client_id),
    });
    const goes_on = tx.is_in_script or tx.active and !is_exec;
    if (route == .here and goes_on) tx.slots = tx.slots.join(slots);
    if (route != .here and tx.is_in_script) return try gpa.dupe(u8, "ERR Script attempted to " ++
        "access a non local key in a cluster node");
    return switch (route) {
        .here => null,
        .cross_slot => try gpa.dupe(u8, "CROSSSLOT Keys in request don't hash to the same slot"),
        .not_served => try gpa.dupe(u8, "CLUSTERDOWN Hash slot not served"),
        .no_leader => try gpa.dupe(u8, "CLUSTERDOWN The cluster is down"),
        .moved => |to| try std.fmt.allocPrint(gpa, "MOVED {d} {s}:{d}", .{
            to.slot, to.node.host, to.node.port,
        }),
    };
}

/// There is only database 0, and SORT cannot know in which slot the keys of a pattern are.
fn refusesDatabase(words: []const []const u8) ?[]const u8 {
    const name = words[0];
    const eql = std.ascii.eqlIgnoreCase;
    if (eql(name, "SELECT") and words.len == 2 and !std.mem.eql(u8, words[1], "0")) {
        return "ERR SELECT is not allowed in cluster mode";
    }
    if (eql(name, "SWAPDB")) return "ERR SWAPDB is not allowed in cluster mode";
    if (eql(name, "MOVE")) return "ERR MOVE is not allowed in cluster mode";
    if (eql(name, "COPY")) for (words[@min(3, words.len)..], 3..) |word, place| {
        if (!eql(word, "DB") or place + 1 == words.len) continue;
        if (std.mem.eql(u8, words[place + 1], "0")) continue;
        return "ERR Copying to another database is not allowed in cluster mode";
    };
    if (!eql(name, "SORT") and !eql(name, "SORT_RO")) return null;
    for (words[@min(2, words.len)..], 2..) |word, place| {
        if (place + 1 == words.len) break;
        const pattern = words[place + 1];
        if (eql(word, "BY") and std.mem.findScalar(u8, pattern, '*') != null) {
            return "ERR BY option of SORT denied in cluster mode.";
        }
        if (eql(word, "GET") and !std.mem.eql(u8, pattern, "#")) {
            return "ERR GET option of SORT denied in cluster mode.";
        }
    }
    return null;
}

test "commands that need more than one database" {
    const expect = std.testing.expect;
    for ([_][]const []const u8{
        &.{ "select", "1" },                       &.{ "SWAPDB", "0", "0" },
        &.{ "MOVE", "a", "1" },                    &.{ "COPY", "a", "b", "DB", "1" },
        &.{ "SORT", "a", "BY", "w_*" },            &.{ "SORT", "a", "GET", "w_*" },
        &.{ "SORT", "a", "GET", "#", "GET", "x" },
    }) |words| try expect(refusesDatabase(words) != null);
    for ([_][]const []const u8{
        &.{ "SELECT", "0" },               &.{"SELECT"},
        &.{ "COPY", "a", "b" },            &.{ "COPY", "a", "b", "DB", "0", "REPLACE" },
        &.{ "SORT", "a", "BY", "nosort" }, &.{ "SORT", "a", "GET", "#" },
        &.{ "SORT", "BY" },                &.{ "GET", "BY" },
    }) |words| try expect(refusesDatabase(words) == null);
}
