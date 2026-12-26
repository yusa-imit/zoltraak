//! The commands for the bits of a string, and for the numbers in it that are only some bits long.
//! A string is as long as someone has written to it, and behind that all bits are 0.

const std = @import("std");
const bits = @import("../utils/bits.zig");
const memory = @import("../storage/memory.zig");
const numbers = @import("../utils/numbers.zig");
const Call = @import("call.zig").Call;
const Command = @import("call.zig").Command;

pub const commands = [_]struct { []const u8, Command }{
    .{ "SETBIT", setbit },
    .{ "GETBIT", getbit },
    .{ "BITCOUNT", bitcount },
    .{ "BITPOS", bitpos },
    .{ "BITOP", bitop },
    .{ "BITFIELD", bitfield },
    .{ "BITFIELD_RO", bitfieldRo },
};

/// SETBIT key offset value
fn setbit(call: *Call) !void {
    const offset = try parseOffset(call, call.words[2], 1);
    const is_bit = call.is(3, "0") or call.is(3, "1");
    if (!is_bit) return call.fail("ERR bit is not an integer or out of range", .{});
    const bit: u1 = @intFromBool(call.is(3, "1"));

    const longer = try makeLongEnough(call, offset + 1);
    const before = bits.at(longer.data, offset);
    bits.put(longer.data, offset, bit);
    if (longer.has_grown or before != bit) call.noteChange(.string, "setbit", call.key());
    try call.reply.integer(before);
}

/// The place of a bit in a string, which can be so long that it has this place.
fn parseOffset(call: *Call, word: []const u8, unit: usize) !usize {
    const message = "ERR bit offset is not an integer or out of range";
    const number = numbers.parseInt(i64, word) catch return call.fail(message, .{});
    const count = std.math.cast(usize, number) orelse return call.fail(message, .{});
    const offset = std.math.mul(usize, count, unit) catch return call.fail(message, .{});
    if (offset / 8 >= call.storage.stringLengthMax()) return call.fail(message, .{});
    return offset;
}

/// The string of the key, with bytes for so many bits. If there is none, make one.
fn makeLongEnough(call: *Call, bits_count: usize) !struct { data: []u8, has_grown: bool } {
    const length = std.math.divCeil(usize, bits_count, 8) catch unreachable; // 8 is not 0
    const string = try call.storage.findOrMakeString(call.key());
    const has_grown = length > string.data.len;
    if (has_grown) try string.resize(call.storage.allocator, length);
    return .{ .data = string.data, .has_grown = has_grown };
}

/// GETBIT key offset
fn getbit(call: *Call) !void {
    const offset = try parseOffset(call, call.words[2], 1);
    const string = try call.storage.read(call.key(), .string);
    const data: []const u8 = if (string) |found| found.data else "";
    try call.reply.integer(bits.read(data, offset, 1));
}

/// BITCOUNT key [start end [BYTE | BIT]]
fn bitcount(call: *Call) !void {
    const string = try call.storage.read(call.key(), .string) orelse return call.reply.integer(0);
    if (call.words.len == 3 or call.words.len > 5) return call.failSyntax();
    if (call.words.len > 3) {
        // It looks at both numbers before the unit, and finds nothing if the end is before the
        // start, where BITPOS may look at the first byte or bit
        const first = try call.integer(2);
        const last = try call.integer(3);
        if (first < 0 and last < first) return call.reply.integer(0);
    }
    const range = try parseRange(call, 2, string.data.len);
    try call.reply.integer(bits.count(string.data, range.start, range.end));
}

const Range = struct { start: usize, end: usize };

/// Options from the word `index` on: [start [end [BYTE | BIT]]]. The result is in bits.
fn parseRange(call: *Call, index: usize, length: usize) !Range {
    const words_count = call.words.len - index;
    const first = if (words_count > 0) try call.integer(index) else 0;
    if (words_count > 3) return call.failSyntax();
    const is_bit = call.is(index + 2, "BIT");
    if (words_count == 3 and !is_bit and !call.is(index + 2, "BYTE")) return call.failSyntax();
    const last = if (words_count > 1) try call.integer(index + 1) else -1;
    const unit: usize = if (is_bit) 1 else 8;
    const range = numbers.stringRange(first, last, length * 8 / unit);
    return .{ .start = range.start * unit, .end = range.end * unit };
}

/// BITPOS key bit [start [end [BYTE | BIT]]]
fn bitpos(call: *Call) !void {
    const wanted = try call.integer(2);
    if (wanted != 0 and wanted != 1) {
        return call.fail("ERR The bit argument must be 1 or 0.", .{});
    }
    const bit: u1 = @intCast(wanted);
    // Without a string all bits are 0
    const string = try call.storage.read(call.key(), .string) orelse
        return call.reply.integer(-@as(i64, bit));
    const range = try parseRange(call, 3, string.data.len);
    if (range.start == range.end) return call.reply.integer(-1);
    if (bits.find(string.data, range.start, range.end, bit)) |found| {
        return call.reply.integer(found);
    }
    // All zeros behind the end count too if the command does not say where to stop
    const has_end = call.words.len > 4;
    if (bit == 1 or has_end) return call.reply.integer(-1);
    try call.reply.integer(8 * string.data.len);
}

const Operation = enum { @"and", @"or", xor, not };

/// BITOP AND|OR|XOR|NOT destination key [key ...]
fn bitop(call: *Call) !void {
    const operation = for (std.enums.values(Operation)) |operation| {
        if (call.is(1, @tagName(operation))) break operation;
    } else return call.failSyntax();
    const destination = call.words[2];
    const keys = call.words[3..];
    if (operation == .not and keys.len != 1) {
        return call.fail("ERR BITOP NOT must be called with a single source key.", .{});
    }
    const sources = try call.arena.alloc([]const u8, keys.len);
    var length: usize = 0;
    for (sources, keys) |*source, key| {
        source.* = if (try call.storage.read(key, .string)) |string| string.data else "";
        length = @max(length, source.len);
    }
    if (length == 0) {
        if (call.storage.data.contains(destination)) call.removeKey(destination);
        return call.reply.integer(0);
    }
    const gpa = call.storage.allocator;
    const result = try gpa.alloc(u8, length);
    errdefer gpa.free(result);
    combine(operation, result, sources);
    try call.storage.put(destination, .{ .string = .{ .data = result, .expires_at = null } });
    call.noteChange(.string, "set", destination);
    try call.reply.integer(length);
}

/// `result` is as long as the longest of the sources. The others go on with zeros.
fn combine(operation: Operation, result: []u8, sources: []const []const u8) void {
    @memset(result, 0);
    @memcpy(result[0..sources[0].len], sources[0]);
    if (operation == .not) {
        for (result) |*byte| byte.* = ~byte.*;
    }
    for (sources[1..]) |source| {
        const both = result[0..source.len];
        switch (operation) {
            .@"and" => {
                for (both, source) |*byte, other| byte.* &= other;
                @memset(result[source.len..], 0);
            },
            .@"or" => for (both, source) |*byte, other| {
                byte.* |= other;
            },
            .xor => for (both, source) |*byte, other| {
                byte.* ^= other;
            },
            .not => unreachable, // It has one source
        }
    }
}

/// A number in a string: `width` bits from `offset` on.
const Field = struct {
    is_signed: bool,
    width: u7,
    offset: usize,

    fn parse(call: *Call, index: usize) !Field {
        const kind = call.words[index];
        const is_signed = std.mem.startsWith(u8, kind, "i");
        const width_max: i64 = if (is_signed) 64 else 63;
        const width = if (is_signed or std.mem.startsWith(u8, kind, "u"))
            numbers.parseInt(i64, kind[1..]) catch 0
        else
            0;
        if (width < 1 or width > width_max) {
            return call.fail("ERR Invalid bitfield type. Use something like i16 u8. Note that " ++
                "u64 is not supported but i64 is.", .{});
        }
        // With a # it counts fields in place of bits
        const word = call.words[index + 1];
        const is_counted = std.mem.startsWith(u8, word, "#");
        const offset = if (is_counted)
            try parseOffset(call, word[1..], @intCast(width))
        else
            try parseOffset(call, word, 1);
        return .{ .is_signed = is_signed, .width = @intCast(width), .offset = offset };
    }

    fn read(self: Field, data: []const u8) i64 {
        return self.fromBits(bits.read(data, self.offset, self.width));
    }

    fn write(self: Field, data: []u8, value: i64) void {
        bits.write(data, self.offset, self.width, @bitCast(value));
    }

    /// The number that the lowest `width` bits are.
    fn fromBits(self: Field, value: u64) i64 {
        const unused: u6 = @intCast(64 - self.width);
        const highest = value << unused;
        if (self.is_signed) return @as(i64, @bitCast(highest)) >> unused;
        return @bitCast(highest >> unused);
    }

    /// The value to write for one that may be too large or small, or null if that is an error.
    fn limit(self: Field, value: i128, overflow: Overflow) ?i64 {
        const values: i128 = @as(i128, 1) << self.width;
        const lowest = if (self.is_signed) -@divExact(values, 2) else 0;
        const highest = lowest + values - 1;
        if (value >= lowest and value <= highest) return @intCast(value);
        return switch (overflow) {
            .wrap => self.fromBits(@truncate(@as(u128, @bitCast(value)))),
            .sat => @intCast(std.math.clamp(value, lowest, highest)),
            .fail => null,
        };
    }
};

const Overflow = enum { wrap, sat, fail };

const Step = struct {
    kind: enum { get, set, incrby },
    field: Field,
    /// What to write or to add.
    operand: i64,
    overflow: Overflow,
};

/// BITFIELD key [GET type offset | [OVERFLOW WRAP|SAT|FAIL] SET type offset value |
/// INCRBY type offset increment ...]
fn bitfield(call: *Call) !void {
    const steps = try parseSteps(call);
    var bits_count: usize = 0;
    for (steps) |step| {
        if (step.kind == .get) continue;
        bits_count = @max(bits_count, step.field.offset + step.field.width);
    }
    if (bits_count == 0) return readFields(call, steps);

    const longer = try makeLongEnough(call, bits_count);
    var has_changed = longer.has_grown;
    try call.reply.array(steps.len);
    for (steps) |step| {
        const before = step.field.read(longer.data);
        const wanted: i128 = switch (step.kind) {
            .get => {
                try call.reply.integer(before);
                continue;
            },
            // A negative number is a very large one for a field without a sign
            .set => if (step.field.is_signed) step.operand else @as(u64, @bitCast(step.operand)),
            .incrby => @as(i128, before) + step.operand,
        };
        const after = step.field.limit(wanted, step.overflow) orelse {
            try call.reply.nothing();
            continue;
        };
        step.field.write(longer.data, after);
        if (after != before) has_changed = true;
        try call.reply.integer(if (step.kind == .set) before else after);
    }
    if (has_changed) call.noteChange(.string, "setbit", call.key());
}

/// BITFIELD_RO key [GET type offset ...]
fn bitfieldRo(call: *Call) !void {
    const steps = try parseSteps(call);
    for (steps) |step| {
        if (step.kind == .get) continue;
        return call.fail("ERR BITFIELD_RO only supports the GET subcommand", .{});
    }
    try readFields(call, steps);
}

fn readFields(call: *Call, steps: []const Step) !void {
    const string = try call.storage.read(call.key(), .string);
    const data: []const u8 = if (string) |found| found.data else "";
    try call.reply.array(steps.len);
    for (steps) |step| try call.reply.integer(step.field.read(data));
}

fn parseSteps(call: *Call) ![]const Step {
    var steps: std.ArrayList(Step) = .empty;
    var overflow: Overflow = .wrap;
    var index: usize = 2;
    while (index < call.words.len) {
        const words_left = call.words.len - index;
        if (call.is(index, "OVERFLOW") and words_left >= 2) {
            overflow = for (std.enums.values(Overflow)) |value| {
                if (call.is(index + 1, @tagName(value))) break value;
            } else return call.fail("ERR Invalid OVERFLOW type specified", .{});
            index += 2;
            continue;
        }
        const kind: @FieldType(Step, "kind"), const words_count: usize = for ([_]struct {
            @FieldType(Step, "kind"),
            usize,
        }{ .{ .get, 3 }, .{ .set, 4 }, .{ .incrby, 4 } }) |step| {
            if (call.is(index, @tagName(step[0])) and words_left >= step[1]) break step;
        } else return call.failSyntax();
        const field = try Field.parse(call, index + 1);
        try steps.append(call.arena, .{
            .kind = kind,
            .field = field,
            .operand = if (kind == .get) 0 else try call.integer(index + 3),
            .overflow = overflow,
        });
        index += words_count;
    }
    return steps.items;
}
