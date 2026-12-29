//! The commands for documents of JSON, as RedisJSON has them.
//!
//! A path that starts with `$` finds any number of places. The reply has a value for each, which
//! is null where the command does not fit. A path of the older kind changes as many places, but the
//! reply is about a single one: the first for a command that reads, the last for one that writes.
//! There it is an error if the path finds nothing that fits.

const std = @import("std");
const json_path = @import("../storage/json_path.zig");
const json_value = @import("../storage/json_value.zig");
const numbers = @import("../utils/numbers.zig");
const value_size = @import("../storage/value_size.zig");
const Call = @import("call.zig").Call;
const Command = @import("call.zig").Command;

const Array = json_value.Array;
const Path = json_path.Path;
const Place = json_path.Place;
const Places = json_path.Places;
const Value = json_value.Value;

pub const commands = [_]struct { []const u8, Command }{
    .{ "JSON.SET", set },
    .{ "JSON.GET", get },
    .{ "JSON.DEL", del },
    .{ "JSON.FORGET", del },
    .{ "JSON.TYPE", typeOf },
    .{ "JSON.MGET", mget },
    .{ "JSON.MSET", mset },
    .{ "JSON.MERGE", merge },
    .{ "JSON.NUMINCRBY", numincrby },
    .{ "JSON.NUMMULTBY", nummultby },
    .{ "JSON.STRAPPEND", strappend },
    .{ "JSON.STRLEN", strlen },
    .{ "JSON.TOGGLE", toggle },
    .{ "JSON.CLEAR", clear },
    .{ "JSON.ARRAPPEND", arrappend },
    .{ "JSON.ARRINDEX", arrindex },
    .{ "JSON.ARRINSERT", arrinsert },
    .{ "JSON.ARRLEN", arrlen },
    .{ "JSON.ARRPOP", arrpop },
    .{ "JSON.ARRTRIM", arrtrim },
    .{ "JSON.OBJKEYS", objkeys },
    .{ "JSON.OBJLEN", objlen },
    .{ "JSON.RESP", resp },
    .{ "JSON.DEBUG", debug },
};

/// The document of a key, for a command that reads it.
fn readDocument(call: *Call, key: []const u8) !?*Value {
    const document = try call.storage.read(key, .json) orelse return null;
    return &document.root;
}

/// The same for a command that may change it.
fn findDocument(call: *Call, key: []const u8) !?*Value {
    const document = try call.storage.find(key, .json) orelse return null;
    return &document.root;
}

fn noteChange(call: *Call, event: []const u8) void {
    call.noteChange(.module, event, call.key());
}

fn failNoKey(call: *Call) Call.Error {
    return call.fail("ERR could not perform this operation on a key that doesn't exist", .{});
}

/// A path of the older kind has found nothing.
fn failNoPath(call: *Call, path: Path) Call.Error {
    return call.fail("ERR Path '{s}' does not exist", .{path.full});
}

/// The same for a command that needs a value of some type.
fn failNoFit(call: *Call, path: Path, comptime missing: []const u8) Call.Error {
    return call.fail("ERR Path '{s}' does not exist or " ++ missing, .{path.text});
}

fn failType(call: *Call, comptime expected: []const u8, value: Value) Call.Error {
    return call.fail("WRONGTYPE wrong type of path value - expected " ++ expected ++
        " but found {s}", .{value.typeName()});
}

/// The path that a word is. Without that word it is the document, in the older kind.
fn parsePath(call: *Call, index: usize) !Path {
    const text = if (index < call.words.len) call.words[index] else ".";
    var position: usize = 0;
    return Path.parse(call.arena, text, &position) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        error.InvalidPath => return call.fail("ERR invalid path at position {d}: '{s}'", .{
            position, text,
        }),
    };
}

/// The document that a word is. The caller has to free it, or to put it into the database.
fn parseValue(call: *Call, index: usize) !Value {
    return Value.parse(call.storage.allocator, call.words[index]) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        error.InvalidJson => return call.fail("ERR invalid JSON", .{}),
        error.NumberOutOfRange => return call.fail("ERR invalid JSON: number out of range", .{}),
        error.TooDeep => return failDepth(call),
    };
}

fn failDepth(call: *Call) Call.Error {
    return call.fail("ERR the document would be too deep", .{});
}

/// A value as JSON, for a reply.
fn textOf(call: *Call, value: Value) ![]const u8 {
    return value.stringify(call.arena);
}

/// Values for as many places as there are: a copy for each but the last, which gets them.
const Supply = struct {
    call: *Call,
    values: []Value,

    /// The words from `start` to before `end`.
    fn parse(call: *Call, start: usize, end: usize) !Supply {
        const values = try call.arena.alloc(Value, end - start);
        @memset(values, .null);
        var supply: Supply = .{ .call = call, .values = values };
        errdefer supply.deinit();
        for (values, start..) |*value, index| value.* = try parseValue(call, index);
        return supply;
    }

    fn deinit(self: *Supply) void {
        deinitAll(self.call, self.values);
    }

    /// Whoever takes the values has to free them.
    fn take(self: *Supply, is_last: bool) ![]Value {
        const taken = try self.call.arena.dupe(Value, self.values);
        if (is_last) {
            @memset(self.values, .null);
            return taken;
        }
        @memset(taken, .null);
        errdefer deinitAll(self.call, taken);
        for (taken, self.values) |*value, original| {
            value.* = try original.clone(self.call.storage.allocator);
        }
        return taken;
    }

    /// Fail if one of them would be too deep as an item of one of `places`.
    fn checkDepth(self: *const Supply, places: Places) !void {
        for (places) |place| for (self.values) |value| {
            if (place.level + value.depth() > json_value.depth_max) return failDepth(self.call);
        };
    }
};

fn deinitAll(call: *Call, values: []Value) void {
    for (values) |*value| value.deinit(call.storage.allocator);
}

/// The indexes of `places`, those that are deeper in the document first, or only of those with a
/// value of one type. In this order each place is still there after a change of what is in the
/// ones before it, which are not.
fn insideOut(call: *Call, places: Places, tag: ?std.meta.Tag(Value)) ![]const usize {
    var order: std.ArrayList(usize) = .empty;
    for (places, 0..) |place, index| {
        if (tag == null or place.value.* == tag.?) try order.append(call.arena, index);
    }
    std.mem.sort(usize, order.items, places, struct {
        fn isBefore(all: Places, a: usize, b: usize) bool {
            return all[a].level > all[b].level;
        }
    }.isBefore);
    return order.items;
}

/// The same places, each one once and without those inside of another one.
fn outermost(call: *Call, places: Places) ![]*const Place {
    var chosen: std.AutoArrayHashMapUnmanaged(*const Value, *const Place) = .empty;
    for (places) |place| try chosen.put(call.arena, place.value, place);
    var found: std.ArrayList(*const Place) = .empty;
    for (chosen.values()) |place| {
        var around = place.parent;
        while (around) |outer| : (around = outer.parent) {
            if (chosen.contains(outer.value)) break;
        } else try found.append(call.arena, place);
    }
    return found.items;
}

const Mode = enum { any, new, existing };

/// JSON.SET key path value [NX|XX]
fn set(call: *Call) !void {
    const path = try parsePath(call, 2);
    var mode: Mode = .any;
    for (4..call.words.len) |index| {
        if (mode != .any) return call.failSyntax();
        if (call.is(index, "NX")) mode = .new;
        if (call.is(index, "XX")) mode = .existing;
        if (mode == .any) return call.failSyntax();
    }
    var supply: Supply = try .parse(call, 3, 4);
    defer supply.deinit();
    if (!try put(call, call.key(), path, &supply, mode)) return call.reply.nothing();
    noteChange(call, "json.set");
    try call.reply.ok();
}

/// Where a value goes: into these places, or as `name` into these objects, which have none.
const Target = struct { places: Places, name: ?[]const u8 = null };

/// Where the path says that the value of `supply` goes, or null if there is no place for it.
fn targetOf(call: *Call, root: *Value, path: Path, supply: *const Supply, mode: Mode) !?Target {
    if (mode != .new) {
        const places = try path.find(call.arena, root);
        for (places) |place| {
            if (place.isTooDeep(supply.values[0])) return failDepth(call);
        }
        if (places.len > 0) return .{ .places = places };
    }
    if (mode == .existing or path.isRoot()) return null;
    switch (path.last() orelse return call.fail("ERR wrong static path", .{})) {
        .index => {
            if ((try path.find(call.arena, root)).len > 0) return null;
            return call.fail("ERR array index out of range", .{});
        },
        .name => |name| {
            const places = try path.withoutLast().find(call.arena, root);
            if (places.len == 0 or places[0].value.* != .object) return null;
            if (places[0].value.object.contains(name)) return null;
            try supply.checkDepth(places);
            return .{ .places = places, .name = name };
        },
    }
}

/// Put the value of `supply` where the path says. Returns false if there is no place for it.
fn put(call: *Call, key: []const u8, path: Path, supply: *Supply, mode: Mode) !bool {
    const gpa = call.storage.allocator;
    const root = try findDocument(call, key) orelse {
        if (mode == .existing) return false;
        if (!path.isRoot()) return failNewDocument(call);
        var value = (try supply.take(true))[0];
        errdefer value.deinit(gpa);
        try call.storage.put(key, .{ .json = .{ .root = value, .expires_at = null } });
        return true;
    };
    const target = try targetOf(call, root, path, supply, mode) orelse return false;
    for (try insideOut(call, target.places, null), 1..) |index, number| {
        var value = (try supply.take(number == target.places.len))[0];
        errdefer value.deinit(gpa);
        const place = target.places[index].value;
        const taken = if (target.name) |name| try place.member(gpa, name) else place;
        taken.replace(gpa, value);
    }
    return true;
}

fn failNewDocument(call: *Call) Call.Error {
    return call.fail("ERR new objects must be created at the root", .{});
}

/// JSON.MSET key path value [key path value ...]
fn mset(call: *Call) !void {
    const count = (call.words.len - 1) / 3;
    if (1 + 3 * count != call.words.len) return call.failWordCount();
    const paths = try call.arena.alloc(Path, count);
    const supplies = try call.arena.alloc(Supply, count);
    var parsed: usize = 0;
    defer for (supplies[0..parsed]) |*supply| supply.deinit();
    // If anything is wrong with one of them, none has been set
    for (paths, supplies, 0..) |*path, *supply, index| {
        const start = 1 + 3 * index;
        path.* = try parsePath(call, start + 1);
        supply.* = try .parse(call, start + 2, start + 3);
        parsed += 1;
        if (try findDocument(call, call.words[start])) |root| {
            _ = try targetOf(call, root, path.*, supply, .any);
        } else if (!path.isRoot()) return failNewDocument(call);
    }
    for (paths, supplies, 0..) |path, *supply, index| {
        const key = call.words[1 + 3 * index];
        const is_set = put(call, key, path, supply, .any) catch |err| switch (err) {
            // One before it has replaced what the path was about
            error.Refused => false,
            else => return err,
        };
        if (is_set) call.noteChange(.module, "json.mset", key);
    }
    try call.reply.ok();
}

/// JSON.MERGE key path value
fn merge(call: *Call) !void {
    const gpa = call.storage.allocator;
    const path = try parsePath(call, 2);
    var supply: Supply = try .parse(call, 3, 4);
    defer supply.deinit();
    const patch = supply.values[0];
    const root = try findDocument(call, call.key()) orelse {
        if (!path.isRoot()) return failNewDocument(call);
        var value: Value = .null;
        errdefer value.deinit(gpa);
        try value.merge(gpa, patch);
        try call.storage.put(call.key(), .{ .json = .{ .root = value, .expires_at = null } });
        noteChange(call, "json.merge");
        return call.reply.ok();
    };
    const target = try targetOf(call, root, path, &supply, .any) orelse
        return call.reply.nothing();
    if (patch == .null and !path.isRoot()) {
        // Nothing to remove if it would be a new name
        if (target.name != null) return call.reply.ok();
        try removeAll(call, try outermost(call, target.places));
    } else for (try insideOut(call, target.places, null)) |index| {
        const place = target.places[index].value;
        const merged = if (target.name) |name| try place.member(gpa, name) else place;
        try merged.merge(gpa, patch);
    }
    noteChange(call, "json.merge");
    try call.reply.ok();
}

/// JSON.DEL key [path], and JSON.FORGET
fn del(call: *Call) !void {
    try call.atMost(3);
    const path = try parsePath(call, 2);
    const root = try findDocument(call, call.key()) orelse return call.reply.integer(0);
    if (path.isRoot()) {
        // Nobody hears that the key itself is gone
        call.storage.destroyKey(call.key());
        noteChange(call, "json.del");
        return call.reply.integer(1);
    }
    const places = try outermost(call, try path.find(call.arena, root));
    try removeAll(call, places);
    if (places.len > 0) noteChange(call, "json.del");
    try call.reply.integer(places.len);
}

/// Remove values from what they are in. None of them is the document or inside of another one.
fn removeAll(call: *Call, places: []*const Place) !void {
    std.mem.sort(*const Place, places, {}, struct {
        fn isBefore(_: void, a: *const Place, b: *const Place) bool {
            // As in `insideOut`, and those that are in the same value one after the other
            if (a.level != b.level) return a.level > b.level;
            const a_parent, const b_parent = .{ a.parent.?.value, b.parent.?.value };
            if (a_parent == b_parent) return a.index < b.index;
            return @intFromPtr(a_parent) < @intFromPtr(b_parent);
        }
    }.isBefore);
    var start: usize = 0;
    while (start < places.len) {
        const parent = places[start].parent.?.value;
        var end = start + 1;
        while (end < places.len and places[end].parent.?.value == parent) end += 1;
        const indexes = try call.arena.alloc(usize, end - start);
        for (indexes, places[start..end]) |*index, place| index.* = place.index;
        try removeAt(call.storage.allocator, parent, indexes);
        start = end;
    }
}

/// `indexes` are in their order.
fn removeAt(gpa: std.mem.Allocator, parent: *Value, indexes: []const usize) !void {
    switch (parent.*) {
        .array => |array| {
            for (indexes) |index| array.items[index].deinit(gpa);
            array.orderedRemoveMany(indexes);
        },
        .object => |object| {
            for (indexes) |index| {
                gpa.free(object.keys()[index]);
                object.values()[index].deinit(gpa);
            }
            try object.orderedRemoveAtMany(gpa, indexes);
        },
        else => {},
    }
}

/// JSON.GET key [INDENT text] [NEWLINE text] [SPACE text] [path ...]
fn get(call: *Call) !void {
    var layout: json_value.Layout = .{};
    var paths: std.ArrayList(Path) = .empty;
    var index: usize = 2;
    while (index < call.words.len) : (index += 1) {
        // It has no meaning any more
        if (call.is(index, "NOESCAPE")) continue;
        const text = if (call.is(index, "INDENT"))
            &layout.indent
        else if (call.is(index, "NEWLINE"))
            &layout.newline
        else if (call.is(index, "SPACE"))
            &layout.space
        else {
            try paths.append(call.arena, try parsePath(call, index));
            continue;
        };
        index += 1;
        if (index == call.words.len) return call.failWordCount();
        text.* = call.words[index];
    }
    if (paths.items.len == 0) try paths.append(call.arena, try parsePath(call, index));
    const root = try readDocument(call, call.key()) orelse return call.reply.nothing();
    var text: std.Io.Writer.Allocating = .init(call.arena);
    var printer: json_value.Printer = .{ .writer = &text.writer, .layout = layout };
    if (paths.items.len == 1) {
        const path = paths.items[0];
        const places = try path.find(call.arena, root);
        if (path.is_legacy and places.len == 0) return failNoPath(call, path);
        try printPlaces(&printer, places, path.is_legacy);
    } else try printPaths(call, &printer, root, paths.items);
    try call.reply.text(text.written());
}

/// An array with a value for each place, or only the first value.
fn printPlaces(printer: *json_value.Printer, places: Places, is_single: bool) !void {
    if (is_single) return printer.value(places[0].value.*);
    try printer.open('[');
    for (places, 0..) |place, index| {
        try printer.startItem(index);
        try printer.value(place.value.*);
    }
    try printer.close(']', places.len);
}

/// An object with what each path finds. That is always an array if one of the paths starts with
/// `$`.
fn printPaths(
    call: *Call,
    printer: *json_value.Printer,
    root: *Value,
    paths: []const Path,
) !void {
    const is_single = for (paths) |path| {
        if (!path.is_legacy) break false;
    } else true;
    var found: std.StringArrayHashMapUnmanaged(Places) = .empty;
    for (paths) |path| {
        const places = try path.find(call.arena, root);
        if (is_single and places.len == 0) {
            return call.fail("ERR Path '{s}' does not exist", .{path.text});
        }
        try found.put(call.arena, path.text, places);
    }
    try printer.open('{');
    for (found.keys(), found.values(), 0..) |name, places, index| {
        try printer.startItem(index);
        try printer.name(name);
        try printPlaces(printer, places, is_single);
    }
    try printer.close('}', found.count());
}

/// JSON.MGET key [key ...] path
fn mget(call: *Call) !void {
    const path = try parsePath(call, call.words.len - 1);
    const keys = call.words[1 .. call.words.len - 1];
    try call.reply.array(keys.len);
    for (keys) |key| {
        const document = readDocument(call, key) catch |err| switch (err) {
            error.WrongType => null,
        };
        const places = if (document) |root| try path.find(call.arena, root) else &.{};
        if (document == null or (path.is_legacy and places.len == 0)) {
            try call.reply.nothing();
            continue;
        }
        var text: std.Io.Writer.Allocating = .init(call.arena);
        var printer: json_value.Printer = .{ .writer = &text.writer };
        try printPlaces(&printer, places, path.is_legacy);
        try call.reply.text(text.written());
    }
}

/// JSON.TYPE key [path]
fn typeOf(call: *Call) !void {
    try call.atMost(3);
    const path = try parsePath(call, 2);
    const document = try readDocument(call, call.key());
    // In RESP3 there is an array around it all
    if (call.reply.is_resp3) try call.reply.array(1);
    const root = document orelse return call.reply.nothing();
    const places = try path.find(call.arena, root);
    if (!path.is_legacy) {
        try call.reply.array(places.len);
        for (places) |place| try call.reply.text(place.value.typeName());
    } else if (places.len > 0) {
        try call.reply.text(places[0].value.typeName());
    } else try call.reply.nothing();
}

const Operation = enum { add, multiply };

/// JSON.NUMINCRBY key path number
fn numincrby(call: *Call) !void {
    try changeNumbers(call, .add, "json.numincrby");
}

/// JSON.NUMMULTBY key path number
fn nummultby(call: *Call) !void {
    try changeNumbers(call, .multiply, "json.nummultby");
}

fn changeNumbers(call: *Call, operation: Operation, event: []const u8) !void {
    const path = try parsePath(call, 2);
    var operand = try parseValue(call, 3);
    defer operand.deinit(call.storage.allocator);
    if (floatOf(operand) == null) return call.fail("ERR bad input number", .{});
    const root = try findDocument(call, call.key()) orelse return failNoKey(call);
    const places = try path.find(call.arena, root);
    // If one of the results is no number, none of them counts
    const results = try call.arena.alloc(Value, places.len);
    var last: ?Value = null;
    for (results, places) |*result, place| {
        result.* = .null;
        if (floatOf(place.value.*) == null) continue;
        result.* = try calculate(call, place.value.*, operation, operand);
        last = result.*;
    }
    if (last == null and path.is_legacy) {
        return failNoFit(call, path, "does not contains a number");
    }
    for (results, places) |result, place| {
        if (result != .null) place.value.* = result;
    }
    if (last != null) noteChange(call, event);
    const shown = if (path.is_legacy) &.{last.?} else results;
    if (call.reply.is_resp3) {
        try call.reply.array(shown.len);
        for (shown) |result| try replyNumber(call, result);
    } else if (path.is_legacy) {
        try call.reply.text(try textOf(call, last.?));
    } else {
        var array: Array = .fromOwnedSlice(results);
        try call.reply.text(try textOf(call, .{ .array = &array }));
    }
}

fn calculate(call: *Call, left: Value, operation: Operation, right: Value) !Value {
    if (integerOf(left)) |a| if (integerOf(right)) |b| {
        const result = switch (operation) {
            .add => a + b,
            // Not even that has room for the product of two large ones
            .multiply => std.math.mul(i128, a, b) catch std.math.maxInt(i128),
        };
        return Value.fromInteger(result) orelse call.fail("ERR numeric overflow", .{});
    };
    const a, const b = .{ floatOf(left).?, floatOf(right).? };
    const result = switch (operation) {
        .add => a + b,
        .multiply => a * b,
    };
    if (!std.math.isFinite(result)) return call.fail("ERR result is not a number", .{});
    return .{ .float = result };
}

fn integerOf(value: Value) ?i128 {
    return switch (value) {
        .integer => |number| number,
        .large => |number| number,
        else => null,
    };
}

fn floatOf(value: Value) ?f64 {
    if (value == .float) return value.float;
    return @floatFromInt(integerOf(value) orelse return null);
}

/// A number as one, or nothing in the place of any other value.
fn replyNumber(call: *Call, value: Value) !void {
    switch (value) {
        .integer => |number| try call.reply.integer(number),
        // No integer in a reply has room for it
        .large => try call.reply.text(try textOf(call, value)),
        .float => |number| try call.reply.double(number),
        else => try call.reply.nothing(),
    }
}

/// JSON.STRAPPEND key [path] value
fn strappend(call: *Call) !void {
    try call.atMost(4);
    const has_path = call.words.len == 4;
    const path = try parsePath(call, if (has_path) 2 else call.words.len);
    var suffix = try parseValue(call, if (has_path) 3 else 2);
    defer suffix.deinit(call.storage.allocator);
    if (suffix != .string) return failType(call, "string", suffix);
    const root = try findDocument(call, call.key()) orelse return failNoKey(call);
    const places = try path.find(call.arena, root);
    const order = try insideOut(call, places, .string);
    if (path.is_legacy and order.len == 0) return failNoFit(call, path, "not a string");
    const lengths = try call.arena.alloc(?usize, places.len);
    @memset(lengths, null);
    for (order) |index| {
        const value = places[index].value;
        const parts = [_][]const u8{ value.string, suffix.string };
        const joined = try std.mem.concat(call.storage.allocator, u8, &parts);
        value.replace(call.storage.allocator, .{ .string = joined });
        lengths[index] = joined.len;
    }
    if (order.len > 0) noteChange(call, "json.strappend");
    try replyLengths(call, path, lengths);
}

/// How long each of the values is now, or only the last one that has a length.
fn replyLengths(call: *Call, path: Path, lengths: []const ?usize) !void {
    if (path.is_legacy) {
        var last: ?usize = null;
        for (lengths) |length| last = length orelse last;
        return replyLength(call, last);
    }
    try call.reply.array(lengths.len);
    for (lengths) |length| try replyLength(call, length);
}

fn replyLength(call: *Call, length: ?usize) !void {
    if (length) |known| try call.reply.integer(known) else try call.reply.nothing();
}

/// How a command answers for each value that a path finds. `one` writes one value, or fails if it
/// is of the wrong type and the path is of the older kind.
fn replyFor(
    call: *Call,
    comptime when_missing: enum { nothing, failure },
    comptime one: fn (*Call, Path, Value) anyerror!void,
) !void {
    try call.atMost(3);
    const path = try parsePath(call, 2);
    const root = try readDocument(call, call.key()) orelse {
        return if (path.is_legacy) call.reply.nothing() else failNoKey(call);
    };
    const places = try path.find(call.arena, root);
    if (!path.is_legacy) {
        try call.reply.array(places.len);
        for (places) |place| try one(call, path, place.value.*);
    } else if (places.len > 0) {
        try one(call, path, places[0].value.*);
    } else switch (when_missing) {
        .nothing => try call.reply.nothing(),
        .failure => return failNoPath(call, path),
    }
}

/// JSON.STRLEN key [path]
fn strlen(call: *Call) !void {
    try replyFor(call, .failure, struct {
        fn one(inner: *Call, path: Path, value: Value) !void {
            if (value == .string) return inner.reply.integer(value.string.len);
            if (path.is_legacy) return failType(inner, "string", value);
            try inner.reply.nothing();
        }
    }.one);
}

/// JSON.OBJLEN key [path]
fn objlen(call: *Call) !void {
    try replyFor(call, .nothing, struct {
        fn one(inner: *Call, path: Path, value: Value) !void {
            if (value == .object) return inner.reply.integer(value.object.count());
            if (path.is_legacy) return failType(inner, "object", value);
            try inner.reply.nothing();
        }
    }.one);
}

/// JSON.OBJKEYS key [path]
fn objkeys(call: *Call) !void {
    try replyFor(call, .nothing, struct {
        fn one(inner: *Call, path: Path, value: Value) !void {
            if (value == .object) {
                try inner.reply.array(value.object.count());
                return inner.reply.texts(value.object.keys());
            }
            if (path.is_legacy) return failType(inner, "object", value);
            try inner.reply.nothing();
        }
    }.one);
}

const no_array = "not an array";

/// JSON.ARRLEN key [path]
fn arrlen(call: *Call) !void {
    try call.atMost(3);
    const path = try parsePath(call, 2);
    const root = try readDocument(call, call.key()) orelse {
        return if (path.is_legacy) call.reply.nothing() else failNoKey(call);
    };
    const places = try path.find(call.arena, root);
    if (path.is_legacy) {
        if (places.len == 0 or places[0].value.* != .array) return failNoFit(call, path, no_array);
        return call.reply.integer(places[0].value.array.items.len);
    }
    try call.reply.array(places.len);
    for (places) |place| {
        const is_array = place.value.* == .array;
        try replyLength(call, if (is_array) place.value.array.items.len else null);
    }
}

/// JSON.RESP key [path]
fn resp(call: *Call) !void {
    try call.atMost(3);
    const path = try parsePath(call, 2);
    const root = try readDocument(call, call.key()) orelse return call.reply.nothing();
    const places = try path.find(call.arena, root);
    if (path.is_legacy) {
        if (places.len == 0) return failNoPath(call, path);
        return replyValue(call, places[0].value.*);
    }
    try call.reply.array(places.len);
    for (places) |place| try replyValue(call, place.value.*);
}

/// A document as values of the protocol. The first one of an array says what it is.
fn replyValue(call: *Call, value: Value) !void {
    switch (value) {
        .null, .integer, .large, .float => try replyNumber(call, value),
        .bool => |is_true| try call.reply.word(if (is_true) "true" else "false"),
        .string => |text| try call.reply.text(text),
        .array => |array| {
            try call.reply.array(array.items.len + 1);
            try call.reply.word("[");
            for (array.items) |item| try replyValue(call, item);
        },
        .object => |object| {
            try call.reply.array(2 * object.count() + 1);
            try call.reply.word("{");
            for (object.keys(), object.values()) |name, item| {
                try call.reply.text(name);
                try replyValue(call, item);
            }
        },
    }
}

/// JSON.TOGGLE key [path]
fn toggle(call: *Call) !void {
    try call.atMost(3);
    const path = try parsePath(call, 2);
    const root = try findDocument(call, call.key()) orelse return failNoKey(call);
    const places = try path.find(call.arena, root);
    var last: ?bool = null;
    for (places) |place| if (place.value.* == .bool) {
        place.value.bool = !place.value.bool;
        last = place.value.bool;
    };
    if (last != null) noteChange(call, "json.toggle");
    if (path.is_legacy) {
        const is_true = last orelse return failNoFit(call, path, "not a bool");
        return call.reply.text(if (is_true) "true" else "false");
    }
    try call.reply.array(places.len);
    for (places) |place| switch (place.value.*) {
        .bool => |is_true| try call.reply.yes(is_true),
        else => try call.reply.nothing(),
    };
}

/// JSON.CLEAR key [path]
fn clear(call: *Call) !void {
    const gpa = call.storage.allocator;
    try call.atMost(3);
    const path = try parsePath(call, 2);
    const root = try findDocument(call, call.key()) orelse return failNoKey(call);
    var full: std.ArrayList(*const Place) = .empty;
    for (try path.find(call.arena, root)) |place| {
        const is_full = switch (place.value.*) {
            .array => |array| array.items.len > 0,
            .object => |object| object.count() > 0,
            .integer => |number| number != 0,
            .large => true,
            .float => |number| number != 0,
            .null, .bool, .string => false,
        };
        if (is_full) try full.append(call.arena, place);
    }
    const places = try outermost(call, full.items);
    for (places) |place| {
        const empty: Value = switch (place.value.*) {
            .array => try .emptyArray(gpa),
            .object => try .emptyObject(gpa),
            else => .{ .integer = 0 },
        };
        place.value.replace(gpa, empty);
    }
    if (places.len > 0) noteChange(call, "json.clear");
    try call.reply.integer(places.len);
}

/// What the path of a command finds that changes arrays.
const Arrays = struct {
    path: Path,
    places: Places,
    /// The indexes of the places with an array, as `insideOut` has them.
    order: []const usize,

    fn find(call: *Call) !Arrays {
        const path = try parsePath(call, 2);
        const root = try findDocument(call, call.key()) orelse return failNoKey(call);
        const places = try path.find(call.arena, root);
        const order = try insideOut(call, places, .array);
        if (path.is_legacy and order.len == 0) return failNoFit(call, path, no_array);
        return .{ .path = path, .places = places, .order = order };
    }

    /// Room for something about each place.
    fn results(self: *const Arrays, call: *Call, comptime T: type) ![]?T {
        const made = try call.arena.alloc(?T, self.places.len);
        @memset(made, null);
        return made;
    }
};

/// JSON.ARRAPPEND key path value [value ...]
fn arrappend(call: *Call) !void {
    try insertItems(call, 3, null, "json.arrappend");
}

/// JSON.ARRINSERT key path index value [value ...]
fn arrinsert(call: *Call) !void {
    try insertItems(call, 4, try call.integer(3), "json.arrinsert");
}

/// Insert the words from `start` on before the item `before`, or after the last one.
fn insertItems(call: *Call, start: usize, before: ?i64, event: []const u8) !void {
    const gpa = call.storage.allocator;
    var supply: Supply = try .parse(call, start, call.words.len);
    defer supply.deinit();
    const arrays: Arrays = try .find(call);
    const wanted = before orelse 0;
    for (arrays.order) |number| {
        const place = arrays.places[number];
        try supply.checkDepth(&.{place});
        const len: i64 = @intCast(place.value.array.items.len);
        if (wanted < -len or wanted > len) return call.fail("ERR index out of bounds", .{});
    }
    const lengths = try arrays.results(call, usize);
    for (arrays.order, 1..) |number, count| {
        const array = arrays.places[number].value.array;
        const values = try supply.take(count == arrays.order.len);
        errdefer deinitAll(call, values);
        const len: i64 = @intCast(array.items.len);
        const index = if (before) |index| (if (index < 0) len + index else index) else len;
        try array.insertSlice(gpa, @intCast(index), values);
        lengths[number] = array.items.len;
    }
    if (arrays.order.len > 0) noteChange(call, event);
    try replyLengths(call, arrays.path, lengths);
}

/// JSON.ARRPOP key [path [index]]
fn arrpop(call: *Call) !void {
    try call.atMost(4);
    const wanted = if (call.words.len == 4) try call.integer(3) else -1;
    const arrays: Arrays = try .find(call);
    const popped = try arrays.results(call, []const u8);
    var has_popped = false;
    for (arrays.order) |number| {
        const array = arrays.places[number].value.array;
        if (array.items.len == 0) continue;
        const last: i64 = @intCast(array.items.len - 1);
        const index = std.math.clamp(if (wanted < 0) wanted +| (last + 1) else wanted, 0, last);
        var item = array.orderedRemove(@intCast(index));
        defer item.deinit(call.storage.allocator);
        has_popped = true;
        popped[number] = try textOf(call, item);
    }
    if (has_popped) noteChange(call, "json.arrpop");
    if (arrays.path.is_legacy) return replyText(call, popped[std.mem.max(usize, arrays.order)]);
    try call.reply.array(popped.len);
    for (popped) |text| try replyText(call, text);
}

fn replyText(call: *Call, text: ?[]const u8) !void {
    if (text) |known| try call.reply.text(known) else try call.reply.nothing();
}

/// JSON.ARRTRIM key path first last
fn arrtrim(call: *Call) !void {
    const gpa = call.storage.allocator;
    const first = try call.integer(3);
    const last = try call.integer(4);
    const arrays: Arrays = try .find(call);
    const lengths = try arrays.results(call, usize);
    var has_trimmed = false;
    for (arrays.order) |number| {
        const array = arrays.places[number].value.array;
        const kept = numbers.stringRange(first, last, array.items.len);
        lengths[number] = kept.end - kept.start;
        if (kept.end - kept.start == array.items.len) continue;
        deinitAll(call, array.items[0..kept.start]);
        deinitAll(call, array.items[kept.end..]);
        const items = array.items[kept.start..kept.end];
        @memmove(array.items[0..items.len], items);
        array.shrinkAndFree(gpa, items.len);
        has_trimmed = true;
    }
    if (has_trimmed) noteChange(call, "json.arrtrim");
    try replyLengths(call, arrays.path, lengths);
}

/// JSON.ARRINDEX key path value [start [end]]
fn arrindex(call: *Call) !void {
    try call.atMost(6);
    const path = try parsePath(call, 2);
    var wanted = try parseValue(call, 3);
    defer wanted.deinit(call.storage.allocator);
    const start = if (call.words.len > 4) try call.integer(4) else 0;
    const end = if (call.words.len > 5) try call.integer(5) else 0;
    const root = try readDocument(call, call.key()) orelse return failNoKey(call);
    const places = try path.find(call.arena, root);
    if (path.is_legacy) {
        if (places.len == 0) return failNoPath(call, path);
        const found = places[0].value.*;
        if (found != .array) return failType(call, "array", found);
        return call.reply.integer(indexOf(found.array.items, wanted, start, end));
    }
    try call.reply.array(places.len);
    for (places) |place| switch (place.value.*) {
        .array => |array| try call.reply.integer(indexOf(array.items, wanted, start, end)),
        else => try call.reply.nothing(),
    };
}

/// The first item from `start` to before `end` that is the same as `wanted`, or -1. Zero as the
/// end means the end of the array, and a start after the last item means that one.
fn indexOf(items: []const Value, wanted: Value, start: i64, end: i64) i64 {
    const len: i64 = @intCast(items.len);
    if (len == 0) return -1;
    const from = if (start < 0) @max(0, start +| len) else @min(start, len - 1);
    const to = if (end == 0) len else if (end < 0) end +| len else @min(end, len);
    var index = from;
    while (index < to) : (index += 1) {
        if (items[@intCast(index)].eql(wanted)) return index;
    }
    return -1;
}

/// JSON.DEBUG MEMORY key [path], and JSON.DEBUG HELP
fn debug(call: *Call) !void {
    if (call.is(1, "HELP")) {
        try call.reply.array(2);
        try call.reply.text("MEMORY <key> [path] - reports memory usage");
        return call.reply.text("HELP                - this message");
    }
    if (!call.is(1, "MEMORY")) {
        return call.fail("ERR unknown subcommand - try `JSON.DEBUG HELP`", .{});
    }
    if (call.words.len < 3) return call.failWordCount();
    try call.atMost(4);
    const path = try parsePath(call, 3);
    const root = try readDocument(call, call.words[2]) orelse {
        return if (path.is_legacy) call.reply.integer(0) else call.reply.array(0);
    };
    const places = try path.find(call.arena, root);
    if (path.is_legacy) {
        if (places.len == 0) return failNoPath(call, path);
        return call.reply.integer(value_size.ofJson(places[0].value.*));
    }
    try call.reply.array(places.len);
    for (places) |place| try call.reply.integer(value_size.ofJson(place.value.*));
}
