//! SORT and SORT_RO: the elements of a list, a set or a sorted set in another order, or what other
//! keys say about them.

const std = @import("std");
const access = @import("access.zig");
const memory = @import("../storage/memory.zig");
const numbers = @import("../utils/numbers.zig");
const value_dump = @import("../storage/value_dump.zig");
const Call = @import("call.zig").Call;
const Command = @import("call.zig").Command;
const ListElements = @import("../storage/list_elements.zig").ListElements;
const Value = memory.Value;

pub const commands = [_]struct { []const u8, Command }{
    .{ "SORT", sortOrStore },
    .{ "SORT_RO", sortOnly },
};

const Options = struct {
    /// Where the weights of the elements are. Without it the elements themselves are the weights.
    weights: ?[]const u8 = null,
    is_sorted: bool = true,
    is_reverse: bool = false,
    /// Whether the weights are texts and not numbers.
    has_texts: bool = false,
    skipped: usize = 0,
    count_max: usize = std.math.maxInt(usize),
    /// What to reply about each element, instead of the element itself.
    patterns: []const []const u8 = &.{},
    destination: ?[]const u8 = null,
};

/// SORT key [BY pattern] [LIMIT offset count] [GET pattern ...] [ASC | DESC] [ALPHA]
/// [STORE destination]
fn sortOrStore(call: *Call) !void {
    try sort(call, true);
}

/// SORT_RO key [BY pattern] [LIMIT offset count] [GET pattern ...] [ASC | DESC] [ALPHA]
fn sortOnly(call: *Call) !void {
    try sort(call, false);
}

fn parseOptions(call: *Call, may_store: bool) !Options {
    var options: Options = .{};
    var patterns: std.ArrayList([]const u8) = .empty;
    var index: usize = 2;
    while (index < call.words.len) : (index += 1) {
        const words_left = call.words.len - index - 1;
        if (call.is(index, "ASC") or call.is(index, "DESC")) {
            options.is_reverse = call.is(index, "DESC");
        } else if (call.is(index, "ALPHA")) {
            options.has_texts = true;
        } else if (call.is(index, "LIMIT") and words_left >= 2) {
            const offset = try call.integer(index + 1);
            const count = try call.integer(index + 2);
            options.skipped = std.math.cast(usize, offset) orelse 0;
            options.count_max = std.math.cast(usize, count) orelse std.math.maxInt(usize);
            index += 2;
        } else if (call.is(index, "STORE") and words_left >= 1 and may_store) {
            index += 1;
            options.destination = call.words[index];
        } else if (call.is(index, "BY") and words_left >= 1) {
            index += 1;
            options.weights = call.words[index];
            // All weights would be the same
            if (std.mem.findScalar(u8, call.words[index], '*') == null) {
                options.is_sorted = false;
            } else if (!access.mayReadAllKeys(call)) return failOption(call, "BY");
        } else if (call.is(index, "GET") and words_left >= 1) {
            index += 1;
            if (!access.mayReadAllKeys(call)) return failOption(call, "GET");
            try patterns.append(call.arena, call.words[index]);
        } else return call.failSyntax();
    }
    options.patterns = patterns.items;
    return options;
}

/// These look at keys that are only known while the command runs.
fn failOption(call: *Call, comptime name: []const u8) Call.Error {
    const message = " option of SORT denied due to insufficient ACL permissions.";
    return call.fail("ERR " ++ name ++ message, .{});
}

fn sort(call: *Call, may_store: bool) !void {
    var options = try parseOptions(call, may_store);
    const elements = try readElements(call, &options);
    if (options.is_sorted) {
        try sortElements(call, elements, options);
    } else if (options.is_reverse) std.mem.reverse([]const u8, elements);

    const start = @min(options.skipped, elements.len);
    const chosen = elements[start..][0..@min(options.count_max, elements.len - start)];
    var found: std.ArrayList(?[]const u8) = .empty;
    for (chosen) |element| {
        if (options.patterns.len == 0) try found.append(call.arena, element);
        for (options.patterns) |pattern| {
            try found.append(call.arena, try lookUp(call, pattern, element));
        }
    }
    if (options.destination) |destination| return store(call, destination, found.items);
    try call.reply.array(found.items.len);
    for (found.items) |maybe_text| {
        if (maybe_text) |text| try call.reply.text(text) else try call.reply.nothing();
    }
}

fn readElements(call: *Call, options: *Options) ![][]const u8 {
    const value = call.storage.readAny(call.key()) orelse return &.{};
    switch (value.*) {
        .list => |*list| {
            const elements = try call.arena.alloc([]const u8, list.data.count());
            for (elements, 0..) |*element, index| element.* = list.data.at(index);
            return elements;
        },
        .set => |*set| {
            if (!options.is_sorted) {
                // What is stored must not depend on the order inside the set, and a script may do
                // anything with it
                options.is_sorted = options.destination != null or call.client.is_in_script;
                options.has_texts = options.has_texts or options.is_sorted;
                options.weights = null;
                // A set has no order that could be turned round
                if (!options.is_sorted) options.is_reverse = false;
            }
            return @constCast(try set.data.copyAll(call.arena));
        },
        .sorted_set => |*set| {
            const elements = try call.arena.alloc([]const u8, set.data.count());
            var it = set.data.iterator(.{ .start = 0, .end = elements.len });
            for (elements) |*element| element.* = it.next().?.member;
            return elements;
        },
        else => return error.WrongType,
    }
}

const Weighed = struct {
    element: []const u8,
    number: f64 = 0,
    text: ?[]const u8 = null,

    fn isBefore(options: *const Options, a: Weighed, b: Weighed) bool {
        return a.compare(b, options.has_texts) == if (options.is_reverse)
            std.math.Order.gt
        else
            std.math.Order.lt;
    }

    fn compare(a: Weighed, b: Weighed, has_texts: bool) std.math.Order {
        if (!has_texts) {
            const order = std.math.order(a.number, b.number);
            return if (order == .eq) std.mem.order(u8, a.element, b.element) else order;
        }
        const a_text = a.text orelse return if (b.text == null) .eq else .lt;
        return std.mem.order(u8, a_text, b.text orelse return .gt);
    }
};

fn sortElements(call: *Call, elements: [][]const u8, options: Options) !void {
    const all = try call.arena.alloc(Weighed, elements.len);
    for (all, elements) |*weighed, element| {
        const pattern = options.weights orelse "#";
        weighed.* = .{ .element = element, .text = try lookUp(call, pattern, element) };
        if (options.has_texts) continue;
        const text = weighed.text orelse continue;
        weighed.number = parseWeight(text) catch
            return call.fail("ERR One or more scores can't be converted into double", .{});
    }
    std.mem.sort(Weighed, all, &options, Weighed.isBefore);
    for (elements, all) |*element, weighed| element.* = weighed.element;
}

fn parseWeight(text: []const u8) !f64 {
    if (text.len == 0) return 0;
    const digits = std.mem.trimStart(u8, text, " \t\n\r\x0b\x0c");
    const weight = try numbers.parseFloat(f64, digits);
    const is_number = std.mem.findAny(u8, digits, "123456789") != null;
    return if (is_number and std.math.isInf(weight)) error.Overflow else weight;
}

/// What a pattern says about an element: `#` is the element itself, `w_*` the key that has the
/// element in the place of the star, and `w_*->name` a field of that hash.
fn lookUp(call: *Call, pattern: []const u8, element: []const u8) !?[]const u8 {
    if (std.mem.eql(u8, pattern, "#")) return element;
    const star = std.mem.findScalar(u8, pattern, '*') orelse return null;
    var suffix = pattern[star + 1 ..];
    var field_name: ?[]const u8 = null;
    if (std.mem.find(u8, suffix, "->")) |arrow| {
        if (arrow + 2 < suffix.len) {
            field_name = suffix[arrow + 2 ..];
            suffix = suffix[0..arrow];
        }
    }
    const key = try std.mem.concat(call.arena, u8, &.{ pattern[0..star], element, suffix });
    const value = call.storage.readAny(key) orelse return null;
    if (field_name) |name| {
        if (value.* != .hash) return null;
        const field = value.hash.data.get(name, call.storage.expiryMs()) orelse return null;
        return field.data;
    }
    return if (value.* == .string) value.string.data else null;
}

/// The elements of a set may be in another order on another server, which gets the result.
fn store(call: *Call, destination: []const u8, found: []const ?[]const u8) !void {
    if (found.len == 0) {
        call.passOn(try call.arena.dupe([]const u8, &.{ "DEL", destination }));
        if (call.storage.data.contains(destination)) call.removeKey(destination);
        return call.reply.integer(0);
    }
    const gpa = call.storage.allocator;
    var list: ListElements = .empty;
    errdefer list.deinit(gpa);
    for (found) |text| try list.push(gpa, .tail, text orelse "");
    var value: Value = .{ .list = .{ .data = list, .expires_at = null } };
    const dump = try value_dump.write(call.arena, &value, call.storage.nowMs());
    const words = [_][]const u8{ "RESTORE", destination, "0", dump, "REPLACE" };
    call.passOn(try call.arena.dupe([]const u8, &words));
    try call.storage.put(destination, value);
    call.noteChange(.list, "sortstore", destination);
    try call.reply.integer(found.len);
}
