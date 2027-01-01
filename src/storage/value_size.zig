//! About how much memory a key takes with its value, for MEMORY USAGE and CLUSTER SLOT-STATS.
//!
//! Of a collection it looks at a few elements, and takes the others to be as long as those are, as
//! Redis does. What a collection needs for each element beside its bytes was measured.

const std = @import("std");
const json_value = @import("json_value.zig");
const sorted_members = @import("sorted_members.zig");
const memory = @import("memory.zig");

const HashFields = @import("hash_fields.zig").HashFields;
const Member = @import("set_members.zig").Member;
const OrderedMap = @import("../utils/ordered_map.zig").OrderedMap;
const StoredField = @import("field_map.zig").Field;
const ListElements = @import("list_elements.zig").ListElements;
const Map = @import("key_map.zig").Map;
const Pair = @import("key_map.zig").Pair;
const SetMembers = @import("set_members.zig").SetMembers;
const SortedMembers = sorted_members.SortedMembers;
const Stream = @import("stream.zig").Stream;
const Value = memory.Value;

/// How many elements it looks at.
const samples_max = 16;

pub fn estimate(pair: *const Pair) u64 {
    return Map.Places.place_size + sizeOf(pair.size()) + sizeOfData(&pair.value);
}

fn sizeOf(len: usize) u64 {
    return if (len == 0) 0 else @import("counted_memory.zig").sizeOf(len, .@"1");
}

fn sizeOfData(value: *const Value) u64 {
    return switch (value.data) {
        .string => |*text| sizeOf(text.blockSize()),
        .hyperloglog => sizeOf(@sizeOf(memory.HyperLogLog.Registers)),
        .list => |*list| sizeOfList(list),
        .set => |*set| switch (set.*) {
            .integers => |*integers| sizeOf(integers.block.capacity()),
            .few => |*few| sizeOf(few.block.capacity()),
            .many => |many| sizeOf(@sizeOf(@TypeOf(many.*))) + sizeOfTexts(set),
        },
        .hash => |*hash| switch (hash.*) {
            .few => |*few| sizeOf(few.block.capacity()),
            .many => |many| sizeOf(@sizeOf(@TypeOf(many.*))) + sizeOfFields(hash),
        },
        .sorted_set => |*set| switch (set.*) {
            .few => |*few| sizeOf(few.block.capacity()),
            .many => |many| sizeOf(@sizeOf(@TypeOf(many.*))) + sizeOfEntries(set),
        },
        .stream => |stream| sizeOf(@sizeOf(Stream)) + sizeOfStream(stream),
        .json => |json| sizeOf(@sizeOf(json_value.Value)) + insideJson(json.*),
    };
}

/// The bytes of all elements, from those of a few.
const Sample = struct {
    bytes: u64 = 0,
    count: u32 = 0,

    fn isFull(self: *const Sample) bool {
        return self.count == samples_max;
    }

    fn add(self: *Sample, bytes: u64) void {
        self.bytes += bytes;
        self.count += 1;
    }

    fn of(self: *const Sample, elements_count: usize) u64 {
        return if (self.count == 0) 0 else self.bytes * elements_count / self.count;
    }
};

fn sizeOfList(list: *const ListElements) u64 {
    const many = switch (list.*) {
        .few => |*few| return sizeOf(few.block.capacity()),
        .many => |many| many,
    };
    const chunks = &many.chunks;
    var sample: Sample = .{};
    while (sample.count < chunks.len and !sample.isFull()) {
        sample.add(switch (chunks.at(sample.count).elements) {
            .short => |few| sizeOf(few.block.capacity()),
            .long => |element| sizeOf(element.len),
        });
    }
    const places = chunks.buffer.len * @sizeOf(@TypeOf(chunks.at(0)));
    return sizeOf(@sizeOf(@TypeOf(many.*))) + sizeOf(places) + sample.of(chunks.len);
}

/// What something takes in an `OrderedMap`, where about two of three places in the map have one.
fn placeSize(comptime T: type) u64 {
    return @sizeOf(*T) + OrderedMap(T).name_size * 3 / 2;
}

fn sizeOfTexts(set: *const SetMembers) u64 {
    var sample: Sample = .{};
    var it = set.iterator();
    while (!sample.isFull()) {
        const member = it.next() orelse break;
        sample.add(sizeOf(@sizeOf(Member) + member.len) + placeSize(Member));
    }
    return sample.of(set.count());
}

fn sizeOfFields(hash: *const HashFields) u64 {
    var sample: Sample = .{};
    // Fields that have expired take memory until somebody comes across them
    var it = hash.iterator(std.math.minInt(i64));
    while (!sample.isFull()) {
        const entry = it.next() orelse break;
        const time_len: usize = if (entry.field.expires_at == null) 0 else @sizeOf(i64);
        const texts_len = entry.name.len + entry.field.data.len;
        sample.add(sizeOf(@sizeOf(StoredField) + time_len + texts_len) + placeSize(StoredField));
    }
    return sample.of(hash.storedCount());
}

fn sizeOfEntries(set: *const SortedMembers) u64 {
    var sample: Sample = .{};
    var it = set.iterator(.{ .start = 0, .end = set.count() });
    while (!sample.isFull()) {
        const len = (it.next() orelse break).member.len;
        sample.add(sizeOf(@sizeOf(sorted_members.Member) + len) + sorted_members.Many.places_size);
    }
    return sample.of(set.count());
}

fn sizeOfStream(stream: *const Stream) u64 {
    var sample: Sample = .{};
    const blocks = &stream.entries.blocks;
    var it = blocks.all();
    while (!sample.isFull()) {
        // And its place among the blocks
        sample.add(sizeOf((it.next() orelse break).item.bytes.len) + 100);
    }
    var total = sample.of(blocks.count());
    for (stream.groups.items()) |group| {
        total += 256 + group.consumers.items().len * 256 + group.pending.count() * 64;
    }
    return total;
}

/// A value inside of a document of JSON, without its place in what it is in.
pub fn ofJson(value: json_value.Value) u64 {
    return @sizeOf(json_value.Value) + insideJson(value);
}

fn insideJson(value: json_value.Value) u64 {
    var total: u64 = 0;
    switch (value) {
        .null, .bool, .integer, .large, .float => {},
        .string => |text| total += sizeOf(text.len),
        .array => |array| {
            total += sizeOf(@sizeOf(json_value.Array));
            total += sizeOf(array.capacity * @sizeOf(json_value.Value));
            for (array.items) |item| total += insideJson(item);
        },
        .object => |object| {
            total += sizeOf(@sizeOf(json_value.Object));
            // A name, a value and a hash, and for a larger one where to find it
            const each: usize = if (object.count() > 8) 56 else 44;
            total += sizeOf(object.capacity() * each);
            for (object.keys(), object.values()) |name, item| {
                total += sizeOf(name.len) + insideJson(item);
            }
        },
    }
    return total;
}
