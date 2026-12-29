//! About how much memory a key takes with its value, for MEMORY USAGE and CLUSTER SLOT-STATS.
//!
//! Of a collection it looks at a few elements, and takes the others to be as long as those are, as
//! Redis does. What a collection needs for each element beside its bytes was measured.

const std = @import("std");
const json_value = @import("json_value.zig");
const memory = @import("memory.zig");
const Map = @import("key_map.zig").Map;

const Stream = @import("stream.zig").Stream;
const Value = memory.Value;

/// How many elements it looks at.
const samples_max = 16;

pub fn estimate(key: []const u8, value: *const Value) u64 {
    const place = @sizeOf(Map.Places.KV) + 1;
    return place + sizeOf(key.len) + sizeOf(@sizeOf(Map.Slot)) + sizeOfData(value);
}

fn sizeOf(len: usize) u64 {
    return if (len == 0) 0 else @import("counted_memory.zig").sizeOf(len, .@"1");
}

fn sizeOfData(value: *const Value) u64 {
    return switch (value.*) {
        .string => |*string| sizeOf(string.data.len),
        .list => |*list| sizeOfList(list),
        .set => |*set| switch (set.data) {
            .integers => |*integers| sizeOf(integers.data.capacity),
            .texts => sizeOfTexts(set),
        },
        .hash => |*hash| sizeOfHash(hash),
        .sorted_set => |*set| sizeOfSortedSet(set),
        .stream => |*stream| sizeOfStream(&stream.data),
        .hyperloglog => sizeOf(@sizeOf(memory.HyperLogLog.Registers)),
        .json => |*json| insideJson(json.root),
        .timeseries => |*series| sizeOf(series.samples.capacity * 16),
        .bloom => |*bloom| sum: {
            var total: u64 = 0;
            for (bloom.filters.items) |*filter| total += sizeOf(filter.bits.len);
            break :sum total;
        },
        .cuckoo => |*cuckoo| sum: {
            var total: u64 = 0;
            for (cuckoo.filters.items) |*filter| {
                if (filter.buckets.len == 0) continue;
                const bucket = &filter.buckets[0];
                const each = sizeOf(bucket.fingerprints.len);
                total += sizeOf(filter.buckets.len * @sizeOf(@TypeOf(bucket.*)));
                total += filter.buckets.len * each;
            }
            break :sum total;
        },
        .count_min_sketch => |*sketch| sketch.depth * sizeOf(@as(usize, sketch.width) * 8),
        .top_k => |*top| sum: {
            // The most frequent items are there one by one, up to `k` of them
            const cells = top.depth * sizeOf(@as(usize, top.width) * 16);
            break :sum cells + top.heap.items.len * 64;
        },
        .t_digest => |*digest| sizeOf(digest.centroids.capacity * 16),
        .vector_set => |*set| set.vectors.count() * (sizeOf(set.dimensionality * 4) + 256),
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

fn sizeOfList(list: *const Value.ListValue) u64 {
    const count = list.data.count();
    var sample: Sample = .{};
    while (sample.count < count and !sample.isFull()) {
        sample.add(sizeOf(list.data.at(sample.count).len) + 32);
    }
    return sample.of(count);
}

fn sizeOfTexts(set: *const Value.SetValue) u64 {
    var sample: Sample = .{};
    var it = set.data.iterator();
    while (!sample.isFull()) sample.add(sizeOf((it.next() orelse break).len) + 48);
    return sample.of(set.data.count());
}

fn sizeOfHash(hash: *const Value.HashValue) u64 {
    var sample: Sample = .{};
    // Fields that have expired take memory until somebody comes across them
    var it = hash.data.iterator(std.math.minInt(i64));
    while (!sample.isFull()) {
        const entry = it.next() orelse break;
        sample.add(sizeOf(entry.name.len) + sizeOf(entry.field.data.len) + 80);
    }
    return sample.of(hash.data.storedCount());
}

fn sizeOfSortedSet(set: *const Value.SortedSetValue) u64 {
    var sample: Sample = .{};
    var it = set.data.iterator(.{ .start = 0, .end = set.data.count() });
    while (!sample.isFull()) sample.add(sizeOf((it.next() orelse break).member.len) + 128);
    return sample.of(set.data.count());
}

fn sizeOfStream(stream: *const Stream) u64 {
    var sample: Sample = .{};
    var it = stream.entries.all();
    while (!sample.isFull()) sample.add(sizeOf((it.next() orelse break).item.bytes.len) + 48);
    var total = sample.of(stream.entries.count());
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
