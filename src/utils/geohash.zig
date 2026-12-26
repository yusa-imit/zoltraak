//! Places on the earth as numbers of 52 bits, close to each other where the places are.
//!
//! The map is cut in half 26 times from west to east and 26 times from south to north. Each cut
//! gives a bit that says in which half the place is, longitude and latitude in turn. So all
//! places in one cell of a coarser map have the first bits in common, and their numbers are a
//! range. The poles are not on the map: it ends at 85.05 degrees, as web maps do.
//!
//! Distances are calculated as Redis does it, down to the last digit. The numbers are others: it
//! cuts only the map from south to north, and here it is the whole way from pole to pole. To
//! change that would move all places in the files of older versions.

const std = @import("std");
const assert = std.debug.assert;

const steps_max = 26;
const earth_radius_m = 6372797.560856;
const longitude_max = 180.0;
const latitude_max = 85.05112878;
const pole = 90.0;
/// Half of the length of the equator on a web map.
const half_map_m = 20037726.37;

pub const Point = struct {
    longitude: f64,
    latitude: f64,

    /// Whether it is on the map.
    pub fn isValid(self: Point) bool {
        return @abs(self.longitude) <= longitude_max and @abs(self.latitude) <= latitude_max;
    }
};

/// The number of a place. The place has to be on the map.
pub fn encode(point: Point) u64 {
    return Cell.of(point, steps_max).first();
}

/// The middle of the smallest cell with this number. What is too large for a number is a place on
/// the edge of the map.
pub fn decode(number: u64) Point {
    const cell: Cell = .{
        .x = gather(number >> 1),
        .y = gather(number),
        .steps = steps_max,
    };
    const area = cell.area();
    const longitude = (area.west + area.east) / 2;
    const latitude = (area.south + area.north) / 2;
    return .{
        .longitude = std.math.clamp(longitude, -longitude_max, longitude_max),
        .latitude = std.math.clamp(latitude, -latitude_max, latitude_max),
    };
}

/// The name that other programs know for a place.
pub fn name(number: u64) [11]u8 {
    const alphabet = "0123456789bcdefghjkmnpqrstuvwxyz";
    const point = decode(number);
    const bits = spread(scale(point.longitude, longitude_max, steps_max)) << 1 |
        spread(scale(point.latitude, pole, steps_max));
    var text: [11]u8 = undefined;
    for (text[0..10], 0..) |*letter, i| {
        letter.* = alphabet[@as(u5, @truncate(bits >> @intCast(47 - 5 * i)))];
    }
    // Two bits are left, which is too few for a letter
    text[10] = alphabet[0];
    return text;
}

pub fn distance(a: Point, b: Point) f64 {
    const v = @sin((radians(b.longitude) - radians(a.longitude)) / 2);
    if (v == 0) return latitudeDistance(a.latitude, b.latitude);
    const a_latitude = radians(a.latitude);
    const b_latitude = radians(b.latitude);
    const u = @sin((b_latitude - a_latitude) / 2);
    const h = u * u + @cos(a_latitude) * @cos(b_latitude) * v * v;
    return 2.0 * earth_radius_m * std.math.asin(@sqrt(h));
}

fn latitudeDistance(a: f64, b: f64) f64 {
    return earth_radius_m * @abs(radians(b) - radians(a));
}

fn radians(degrees: f64) f64 {
    return degrees * (std.math.pi / 180.0);
}

fn degreesOf(angle: f64) f64 {
    return angle / (std.math.pi / 180.0);
}

/// What to search around a point. All lengths are in meters.
pub const Shape = union(enum) {
    radius: f64,
    box: struct { width: f64, height: f64 },

    /// The distance of `point` from the middle, or null if it is outside.
    pub fn distanceTo(self: Shape, middle: Point, point: Point) ?f64 {
        switch (self) {
            .radius => |radius| {
                const result = distance(middle, point);
                return if (result > radius) null else result;
            },
            .box => |box| {
                if (latitudeDistance(point.latitude, middle.latitude) > box.height / 2) return null;
                const beside: Point = .{
                    .longitude = middle.longitude,
                    .latitude = point.latitude,
                };
                if (distance(point, beside) > box.width / 2) return null;
                return distance(middle, point);
            },
        }
    }

    /// From the middle to the point that is the farthest away.
    fn reach(self: Shape) f64 {
        return switch (self) {
            .radius => |radius| radius,
            .box => |box| @sqrt((box.width / 2) * (box.width / 2) +
                (box.height / 2) * (box.height / 2)),
        };
    }
};

/// Numbers from `first` to `end`, without `end`.
pub const Range = struct { first: u64, end: u64 };

/// Some ranges, at most one for each cell around a point and its own.
pub const Ranges = struct {
    buffer: [9]Range = undefined,
    len: usize = 0,

    pub fn slice(self: *const Ranges) []const Range {
        return self.buffer[0..self.len];
    }
};

/// Ranges with the numbers of all places inside a shape, and of others near it.
pub fn rangesAround(middle: Point, shape: Shape) Ranges {
    const bounds = boundsOf(middle, shape);
    var steps = stepsFor(shape.reach(), middle.latitude);
    var cell: Cell = .of(middle, steps);
    if (steps > 1 and !cell.coversWithNeighbors(bounds)) {
        steps -= 1;
        cell = .of(middle, steps);
    }
    const area = cell.area();
    // Cells on a side where the shape does not go beyond the one in the middle are of no use
    const is_fine = steps >= 2;
    const skips_south = is_fine and area.south < bounds.south;
    const skips_north = is_fine and area.north > bounds.north;
    const skips_west = is_fine and area.west < bounds.west;
    const skips_east = is_fine and area.east > bounds.east;

    var ranges: Ranges = .{};
    var last_cell: ?Cell = null;
    // In the order of Redis, which is the order of its replies too
    for ([_][2]i2{
        .{ 0, 0 }, .{ 0, 1 },  .{ 0, -1 }, .{ 1, 0 },   .{ -1, 0 },
        .{ 1, 1 }, .{ -1, 1 }, .{ 1, -1 }, .{ -1, -1 },
    }) |move| {
        const dx, const dy = move;
        if ((dx < 0 and skips_west) or (dx > 0 and skips_east)) continue;
        if ((dy < 0 and skips_south) or (dy > 0 and skips_north)) continue;
        const neighbor = cell.neighbor(dx, dy);
        // Around the whole earth, the next cell may be the same one again
        if (last_cell) |last| if (last.x == neighbor.x and last.y == neighbor.y) continue;
        last_cell = neighbor;
        ranges.buffer[ranges.len] = .{ .first = neighbor.first(), .end = neighbor.end() };
        ranges.len += 1;
    }
    return ranges;
}

const Area = struct { west: f64, east: f64, south: f64, north: f64 };

fn boundsOf(middle: Point, shape: Shape) Area {
    const width, const height = switch (shape) {
        .radius => |radius| .{ radius, radius },
        .box => |box| .{ box.width / 2, box.height / 2 },
    };
    const latitude_delta = degreesOf(height / earth_radius_m);
    // A degree of longitude is shorter near the pole, so look at the side of the shape there
    const widest = if (middle.latitude < 0)
        middle.latitude - latitude_delta
    else
        middle.latitude + latitude_delta;
    const longitude_delta = degreesOf(width / earth_radius_m / @cos(radians(widest)));
    return .{
        .west = middle.longitude - longitude_delta,
        .east = middle.longitude + longitude_delta,
        .south = middle.latitude - latitude_delta,
        .north = middle.latitude + latitude_delta,
    };
}

/// How often to cut the map so that a cell is about as large as a shape.
fn stepsFor(reach_m: f64, latitude: f64) u5 {
    if (reach_m == 0) return steps_max;
    var steps: i32 = 1;
    var length = reach_m;
    while (length < half_map_m) : (length *= 2) steps += 1;
    steps -= 2;
    // The cells are narrower towards the poles
    if (@abs(latitude) > 66) steps -= 1;
    if (@abs(latitude) > 80) steps -= 1;
    return @intCast(std.math.clamp(steps, 1, steps_max));
}

/// One of the parts of the map after it was cut `steps` times in each direction.
const Cell = struct {
    x: u32,
    y: u32,
    steps: u5,

    fn of(point: Point, steps: u5) Cell {
        assert(point.isValid());
        return .{
            .x = scale(point.longitude, longitude_max, steps),
            .y = scale(point.latitude, pole, steps),
            .steps = steps,
        };
    }

    /// The least number of a place in this cell.
    fn first(self: Cell) u64 {
        const bits = spread(self.x) << 1 | spread(self.y);
        return bits << (2 * (steps_max - @as(u6, self.steps)));
    }

    fn end(self: Cell) u64 {
        return self.first() + (@as(u64, 1) << (2 * (steps_max - @as(u6, self.steps))));
    }

    /// The cell beside this one. What leaves the map on one side comes back on the other.
    fn neighbor(self: Cell, dx: i2, dy: i2) Cell {
        const mask = (@as(u32, 1) << self.steps) - 1;
        return .{
            .x = self.x +% @as(u32, @bitCast(@as(i32, dx))) & mask,
            .y = self.y +% @as(u32, @bitCast(@as(i32, dy))) & mask,
            .steps = self.steps,
        };
    }

    fn area(self: Cell) Area {
        return .{
            .west = edge(self.x, longitude_max, self.steps),
            .east = edge(self.x +% 1, longitude_max, self.steps),
            .south = edge(self.y, pole, self.steps),
            .north = edge(self.y +% 1, pole, self.steps),
        };
    }

    fn coversWithNeighbors(self: Cell, bounds: Area) bool {
        return self.neighbor(0, 1).area().north >= bounds.north and
            self.neighbor(0, -1).area().south <= bounds.south and
            self.neighbor(1, 0).area().east >= bounds.east and
            self.neighbor(-1, 0).area().west <= bounds.west;
    }
};

/// In which of the 2^steps parts between -max and max a value is.
fn scale(value: f64, max: f64, steps: u5) u32 {
    const offset = (value - -max) / (max - -max);
    const parts: f64 = @floatFromInt(@as(u32, 1) << steps);
    return @min(@as(u32, @intFromFloat(offset * parts)), (@as(u32, 1) << steps) - 1);
}

/// Where the part with this index begins.
fn edge(index: u32, max: f64, steps: u5) f64 {
    const parts: f64 = @floatFromInt(@as(u32, 1) << steps);
    return -max + (@as(f64, @floatFromInt(index)) * 1.0 / parts) * (max - -max);
}

/// Put a zero before each bit.
fn spread(value: u32) u64 {
    var result: u64 = 0;
    for (0..32) |i| result |= @as(u64, value >> @intCast(i) & 1) << @intCast(2 * i);
    return result;
}

/// Every second bit, beginning with the lowest one.
fn gather(bits: u64) u32 {
    var result: u32 = 0;
    for (0..32) |i| {
        const bit: u32 = @truncate(bits >> @intCast(2 * i) & 1);
        result |= bit << @intCast(i);
    }
    return result;
}

const testing = std.testing;

const palermo: Point = .{ .longitude = 13.361389, .latitude = 38.115556 };
const catania: Point = .{ .longitude = 15.087269, .latitude = 37.502669 };

test "the example of Redis' documentation" {
    try testing.expectEqual(3476004292229755, encode(palermo));
    try testing.expectEqual(3476216502357864, encode(catania));
    try testing.expectEqualStrings("sqc8b49rny0", &name(encode(palermo)));
    try testing.expectEqualStrings("sqdtr74hyu0", &name(encode(catania)));
    const from = decode(encode(palermo));
    const to = decode(encode(catania));
    try testing.expectApproxEqAbs(166274.15, distance(from, to), 0.1);
    try testing.expectApproxEqAbs(13.36138933897018433, from.longitude, 1e-14);
}

test "the edges of the map" {
    const northeast: Point = .{ .longitude = longitude_max, .latitude = latitude_max };
    const southwest: Point = .{ .longitude = -longitude_max, .latitude = -latitude_max };
    for ([_]Point{ northeast, southwest }) |point| {
        const found = decode(encode(point));
        try testing.expectApproxEqAbs(point.longitude, found.longitude, 1e-5);
        try testing.expectApproxEqAbs(point.latitude, found.latitude, 1e-5);
    }
    try testing.expect(!(Point{ .longitude = 180.1, .latitude = 0 }).isValid());
    try testing.expect(!(Point{ .longitude = 0, .latitude = std.math.nan(f64) }).isValid());
    _ = decode(std.math.maxInt(u64));
}

test "the ranges around a point have all that is inside a shape" {
    var prng: std.Random.DefaultPrng = .init(3);
    const random = prng.random();
    for (0..20_000) |_| {
        const middle: Point = .{
            .longitude = (random.float(f64) - 0.5) * 340,
            .latitude = (random.float(f64) - 0.5) * 140,
        };
        const size = std.math.pow(f64, 10, random.float(f64) * 6);
        const shape: Shape = if (random.boolean())
            .{ .radius = size }
        else
            .{ .box = .{ .width = size, .height = size / 3 } };
        // Somewhere near it
        const degrees = size / 60_000;
        const point: Point = .{
            .longitude = middle.longitude + (random.float(f64) - 0.5) * degrees,
            .latitude = middle.latitude + (random.float(f64) - 0.5) * degrees,
        };
        if (!point.isValid() or shape.distanceTo(middle, point) == null) continue;
        const number = encode(point);
        for (rangesAround(middle, shape).slice()) |range| {
            if (number >= range.first and number < range.end) break;
        } else return error.NotFound;
    }
}
