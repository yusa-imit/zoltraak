//! COMMAND, which tells about the commands of the server.

const std = @import("std");
const call_mod = @import("call.zig");
const command_docs = @import("command_docs.zig");
const command_keys = @import("command_keys.zig");
const command_table = @import("command_table.zig");
const glob = @import("../utils/glob.zig");

const Call = call_mod.Call;

pub const commands = [_]struct { []const u8, call_mod.Command }{.{ "COMMAND", command }};

/// The table of commands says how many words each of them takes.
const subcommands: std.StaticStringMapWithEql(
    call_mod.Command,
    std.static_string_map.eqlAsciiIgnoreCase,
) = .initComptime(.{
    .{ "COUNT", count },
    .{ "DOCS", docs },
    .{ "GETKEYS", getKeys },
    .{ "GETKEYSANDFLAGS", getKeysAndFlags },
    .{ "HELP", help },
    .{ "INFO", info },
    .{ "LIST", list },
});

/// COMMAND [subcommand [argument ...]]
fn command(call: *Call) !void {
    if (call.words.len == 1) return describeAll(call);
    const run = subcommands.get(call.words[1]) orelse
        return call.fail("ERR unknown subcommand '{s}'. Try COMMAND HELP.", .{call.words[1]});
    try run(call);
}

fn describeAll(call: *Call) !void {
    try call.reply.array(command_table.all.len);
    for (command_table.all) |*described| try describe(call, described);
}

/// COMMAND COUNT
fn count(call: *Call) !void {
    try call.reply.integer(command_table.all.len);
}

/// COMMAND INFO [name ...]
fn info(call: *Call) !void {
    const names = call.words[2..];
    if (names.len == 0) return describeAll(call);
    try call.reply.array(names.len);
    for (names) |name| {
        if (command_table.find(name)) |found| try describe(call, found) else {
            try call.reply.nothing();
        }
    }
}

/// Name, number of words, flags, places of the keys, categories, and then tips and key
/// specifications, which this server does not have, and subcommands.
fn describe(call: *Call, described: *const command_table.Command) !void {
    const reply = &call.reply;
    try reply.array(10);
    try reply.text(described.name);
    try reply.integer(described.arity);
    try writeWords(call, described.flags);
    for ([_]i32{ described.first_key, described.last_key, described.step }) |place| {
        try reply.integer(place);
    }
    try writeWords(call, described.categories);
    for (0..2) |_| try reply.set(0);
    if (described.subcommands.len == 0) return reply.set(0);
    try reply.array(described.subcommands.len);
    for (described.subcommands) |*subcommand| try describe(call, subcommand);
}

fn writeWords(call: *Call, words: []const []const u8) !void {
    try call.reply.set(words.len);
    for (words) |word| try call.reply.word(word);
}

/// COMMAND DOCS [name ...]
fn docs(call: *Call) !void {
    const names = call.words[2..];
    var found: std.ArrayList(command_docs.Doc) = .empty;
    if (names.len == 0) {
        var all = command_docs.iterate();
        while (all.next()) |doc| try found.append(call.arena, doc);
    } else for (names) |name| {
        if (command_docs.find(name)) |doc| try found.append(call.arena, doc);
    }
    try call.reply.map(found.items.len);
    for (found.items) |doc| {
        try call.reply.text(doc.name);
        try writeDoc(call, &doc);
    }
}

fn writeDoc(call: *Call, doc: *const command_docs.Doc) !void {
    const reply = &call.reply;
    const has_complexity = doc.complexity.len > 0;
    const old_count: usize = if (doc.deprecated_since == null) 0 else 2;
    try reply.map(@as(usize, 3) + @intFromBool(has_complexity) + old_count +
        @intFromBool(doc.replaced_by != null));
    try reply.texts(&.{ "summary", doc.summary, "since", doc.since, "group", doc.group });
    if (has_complexity) try reply.texts(&.{ "complexity", doc.complexity });
    const version = doc.deprecated_since orelse return;
    try reply.text("doc_flags");
    try writeWords(call, &.{"deprecated"});
    try reply.texts(&.{ "deprecated_since", version });
    if (doc.replaced_by) |other| try reply.texts(&.{ "replaced_by", other });
}

/// COMMAND GETKEYS command [argument ...]
fn getKeys(call: *Call) !void {
    const keys = try findKeys(call);
    try call.reply.array(keys.len);
    for (keys) |key| try call.reply.text(call.words[2..][key.index]);
}

/// COMMAND GETKEYSANDFLAGS command [argument ...]
fn getKeysAndFlags(call: *Call) !void {
    const keys = try findKeys(call);
    try call.reply.array(keys.len);
    for (keys) |key| {
        try call.reply.array(2);
        try call.reply.text(call.words[2..][key.index]);
        try call.reply.set(std.mem.countScalar(u8, key.flags, ' ') + 1);
        var flags = std.mem.splitScalar(u8, key.flags, ' ');
        while (flags.next()) |flag| try call.reply.word(flag);
    }
}

fn findKeys(call: *Call) ![]const command_keys.Key {
    const words = call.words[2..];
    const described = command_table.find(words[0]) orelse
        return call.fail("ERR Invalid command specified", .{});
    if (!described.takes(words.len)) {
        return call.fail("ERR Invalid number of arguments specified for command", .{});
    }
    const keys = try command_keys.find(call.arena, words);
    if (keys.len > 0 or described.hasFlag("no_mandatory_keys")) return keys;
    if (described.first_key == 0 and !described.hasFlag("movablekeys")) {
        return call.fail("ERR The command has no key arguments", .{});
    }
    return call.fail("ERR Invalid arguments specified for command", .{});
}

fn help(call: *Call) !void {
    const lines = [_][]const u8{
        "COMMAND <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
        "(no subcommand)",
        "    Return what is known of all commands.",
        "COUNT",
        "    Return the number of commands.",
        "DOCS [<command-name> ...]",
        "    Return what commands are for, all of them if none is named.",
        "GETKEYS <full-command>",
        "    Return the keys in a command.",
        "GETKEYSANDFLAGS <full-command>",
        "    Return the keys in a command, and what it does with each.",
        "INFO [<command-name> ...]",
        "    Return what is known of commands, all of them if none is named.",
        "LIST [FILTERBY (MODULE <name>|ACLCAT <category>|PATTERN <pattern>)]",
        "    Return the names of commands.",
        "HELP",
        "    Print this help.",
    };
    try call.reply.array(lines.len);
    for (lines) |line| try call.reply.word(line);
}

/// `category` is with or without the `@` in front.
fn isInCategory(candidate: *const command_table.Command, category: []const u8) bool {
    const name = std.mem.cutPrefix(u8, category, "@") orelse category;
    for (candidate.categories) |other| {
        if (std.ascii.eqlIgnoreCase(other[1..], name)) return true;
    }
    return std.ascii.eqlIgnoreCase(name, "all");
}

/// What COMMAND LIST leaves out.
const ListFilter = union(enum) {
    none,
    /// With or without the `@` in front.
    aclcat: []const u8,
    pattern: []const u8,
    module: []const u8,

    /// Null if the words are not a filter. Capital letters are as good as small ones.
    fn parse(arena: std.mem.Allocator, words: []const []const u8) !?ListFilter {
        if (words.len == 0) return .none;
        if (words.len != 3 or !std.ascii.eqlIgnoreCase(words[0], "FILTERBY")) return null;
        const value = try std.ascii.allocLowerString(arena, words[2]);
        if (std.ascii.eqlIgnoreCase(words[1], "ACLCAT")) return .{ .aclcat = value };
        if (std.ascii.eqlIgnoreCase(words[1], "PATTERN")) return .{ .pattern = value };
        if (std.ascii.eqlIgnoreCase(words[1], "MODULE")) return .{ .module = value };
        return null;
    }

    fn matches(self: ListFilter, candidate: *const command_table.Command) bool {
        return switch (self) {
            .none => true,
            .aclcat => |category| isInCategory(candidate, category),
            .pattern => |pattern| glob.matchGlob(pattern, candidate.name),
            .module => false, // None of the commands here comes from one
        };
    }
};

/// COMMAND LIST [FILTERBY (ACLCAT category | PATTERN pattern | MODULE module)]
fn list(call: *Call) !void {
    const filter = try ListFilter.parse(call.arena, call.words[2..]) orelse
        return call.failSyntax();
    var names: std.ArrayList([]const u8) = .empty;
    for (command_table.all) |*described| {
        if (filter.matches(described)) try names.append(call.arena, described.name);
        for (described.subcommands) |*subcommand| {
            if (filter.matches(subcommand)) try names.append(call.arena, subcommand.name);
        }
    }
    try call.reply.array(names.items.len);
    try call.reply.texts(names.items);
}
