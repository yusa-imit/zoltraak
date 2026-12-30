//! Reads everything that a server stores over a connection of a client, as text, so that a test can
//! compare it with what another server has, or the same one later.

const std = @import("std");
const testing = std.testing;
const answers = @import("answers.zig");
const write_script = @import("write_script.zig");
const zoltraak = @import("zoltraak");

const Allocator = std.mem.Allocator;
const Io = std.Io;
const RespValue = zoltraak.protocol.RespValue;

const database_count = 16;

/// The types that are read element by element.
const Kind = enum { string, list, set, zset, hash, stream };

/// Send a command, whose words are separated by spaces, and read the reply.
pub fn send(client: Io.net.Stream, arena: Allocator, line: []const u8) !RespValue {
    var request_buf: [4096]u8 = undefined;
    return exchange(client, arena, try write_script.encode(&request_buf, line, ""));
}

/// The same for words with any bytes in them.
pub fn sendWords(
    client: Io.net.Stream,
    arena: Allocator,
    words: []const []const u8,
) !RespValue {
    var request: Io.Writer.Allocating = .init(arena);
    try request.writer.print("*{d}\r\n", .{words.len});
    for (words) |word| try request.writer.print("${d}\r\n{s}\r\n", .{ word.len, word });
    return exchange(client, arena, request.written());
}

/// For one reply. To allocate it for each would take longer than all the rest.
threadlocal var reply_buffer: [1 << 20]u8 = undefined;

fn exchange(client: Io.net.Stream, arena: Allocator, request: []const u8) !RespValue {
    var writer = client.writer(testing.io, &.{});
    try writer.interface.writeAll(request);

    // The reply is a copy, so that many of them fit into the arena
    var reader = client.reader(testing.io, &reply_buffer);
    while (true) {
        try reader.interface.fillMore();
        var parser = zoltraak.protocol.Parser.init(arena);
        return parser.parse(reader.interface.buffered()) catch |err| switch (err) {
            error.UnexpectedEOF => continue,
            else => return err,
        };
    }
}

/// Everything that is stored, sorted. One line per key: database, key, expiry, type, value. And one
/// per library of functions.
pub fn read(client: Io.net.Stream) ![]u8 {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var lines = std.ArrayList([]const u8).empty;
    for (0..database_count) |database| {
        _ = try ask(client, arena, "SELECT {d}", .{database});
        for ((try send(client, arena, "KEYS *")).array) |key| {
            const value = try readKey(client, arena, key.bulk_string);
            const args = .{ database, key.bulk_string, value };
            try lines.append(arena, try std.fmt.allocPrint(arena, "{d} {s} {s}\n", args));
        }
    }
    for ((try send(client, arena, "FUNCTION LIST WITHCODE")).array) |library| {
        var line: Io.Writer.Allocating = .init(arena);
        try answers.write(&line.writer, library);
        try line.writer.writeByte('\n');
        try lines.append(arena, line.written());
    }
    std.mem.sort([]const u8, lines.items, {}, lessThan);
    return std.mem.concat(testing.allocator, u8, lines.items);
}

fn readKey(client: Io.net.Stream, arena: Allocator, key: []const u8) ![]const u8 {
    const kind = (try ask(client, arena, "TYPE {s}", .{key})).simple_string;
    const expiry = try ask(client, arena, "PEXPIRETIME {s}", .{key});
    var parts = std.ArrayList([]const u8).empty;
    try parts.append(arena, try render(arena, expiry));
    try parts.append(arena, kind);
    const value = switch (std.meta.stringToEnum(Kind, kind) orelse {
        try parts.append(arena, (try ask(client, arena, "DUMP {s}", .{key})).bulk_string);
        return std.mem.join(arena, " ", parts.items);
    }) {
        .string => value: {
            const text = try ask(client, arena, "GET {s}", .{key});
            if (text == .bulk_string) break :value text;
            // A HyperLogLog
            break :value try ask(client, arena, "DUMP {s}", .{key});
        },
        .list => try ask(client, arena, "LRANGE {s} 0 -1", .{key}),
        .zset => try ask(client, arena, "ZRANGE {s} 0 -1 WITHSCORES", .{key}),
        .set => value: {
            const members = try ask(client, arena, "SMEMBERS {s}", .{key});
            std.mem.sort(RespValue, @constCast(members.array), {}, lessThanValue);
            break :value members;
        },
        .hash => value: {
            const fields = try ask(client, arena, "HKEYS {s}", .{key});
            std.mem.sort(RespValue, @constCast(fields.array), {}, lessThanValue);
            for (fields.array) |field| {
                const args = .{ key, field.bulk_string };
                const values = [_]RespValue{
                    try ask(client, arena, "HGET {s} {s}", args),
                    try ask(client, arena, "HPEXPIRETIME {s} FIELDS 1 {s}", args),
                };
                try parts.append(arena, try render(arena, .{ .array = &values }));
            }
            break :value fields;
        },
        .stream => value: {
            const groups = try ask(client, arena, "XINFO GROUPS {s}", .{key});
            try parts.append(arena, try render(arena, groups));
            for (groups.array) |group| {
                const args = .{ key, group.array[1].bulk_string };
                const pending = try ask(client, arena, "XPENDING {s} {s} - + 100", args);
                for (pending.array) |entry| {
                    // The third part is the time since the delivery, which goes on
                    const kept = [_]RespValue{ entry.array[0], entry.array[1], entry.array[3] };
                    try parts.append(arena, try render(arena, .{ .array = &kept }));
                }
            }
            break :value try ask(client, arena, "XRANGE {s} - +", .{key});
        },
    };
    try parts.append(arena, try render(arena, value));
    return std.mem.join(arena, " ", parts.items);
}

fn ask(
    client: Io.net.Stream,
    arena: Allocator,
    comptime format: []const u8,
    args: anytype,
) !RespValue {
    return send(client, arena, try std.fmt.allocPrint(arena, format, args));
}

fn lessThan(_: void, a: []const u8, b: []const u8) bool {
    return std.mem.lessThan(u8, a, b);
}

fn lessThanValue(_: void, a: RespValue, b: RespValue) bool {
    return std.mem.lessThan(u8, a.bulk_string, b.bulk_string);
}

/// A reply as text.
fn render(arena: Allocator, reply: RespValue) ![]const u8 {
    const elements = switch (reply) {
        .bulk_string, .simple_string, .error_string => |text| return text,
        .integer => |number| return std.fmt.allocPrint(arena, "{d}", .{number}),
        .array => |elements| elements,
        else => return @tagName(reply),
    };
    const texts = try arena.alloc([]const u8, elements.len);
    for (texts, elements) |*text, element| text.* = try render(arena, element);
    return std.fmt.allocPrint(arena, "({s})", .{try std.mem.join(arena, " ", texts)});
}
