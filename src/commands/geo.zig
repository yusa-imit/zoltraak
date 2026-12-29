//! The commands for places on the earth.
//!
//! They are the members of a sorted set. Their scores are the numbers of `geohash`, in which
//! places near each other are near too, so that a search only has to look at some ranges.

const std = @import("std");
const geohash = @import("../utils/geohash.zig");
const numbers = @import("../utils/numbers.zig");
const sorted_members = @import("../storage/sorted_members.zig");
const sorted_sets = @import("sorted_sets.zig");
const Call = @import("call.zig").Call;
const Command = @import("call.zig").Command;

const Entry = sorted_members.Entry;
const Point = geohash.Point;
const SortedMembers = sorted_members.SortedMembers;

pub const commands = [_]struct { []const u8, Command }{
    .{ "GEOADD", geoadd },
    .{ "GEOPOS", geopos },
    .{ "GEOHASH", geohashCommand },
    .{ "GEODIST", geodist },
    .{ "GEOSEARCH", geosearch },
    .{ "GEOSEARCHSTORE", geosearchstore },
    .{ "GEORADIUS", georadius },
    .{ "GEORADIUS_RO", georadiusRo },
    .{ "GEORADIUSBYMEMBER", georadiusbymember },
    .{ "GEORADIUSBYMEMBER_RO", georadiusbymemberRo },
};

/// GEOADD key [NX|XX] [CH] longitude latitude member [longitude latitude member ...]
fn geoadd(call: *Call) !void {
    var options: sorted_sets.AddOptions = .{};
    var start: usize = 2;
    while (start < call.words.len) : (start += 1) {
        if (call.is(start, "NX")) {
            options.only_new = true;
        } else if (call.is(start, "XX")) {
            options.only_old = true;
        } else if (call.is(start, "CH")) {
            options.counts_changed = true;
        } else break;
    }
    const triples = call.words[start..];
    if (triples.len % 3 != 0 or (options.only_new and options.only_old)) return call.failSyntax();
    if (triples.len == 0) return call.failSyntax();
    const entries = try call.arena.alloc(Entry, triples.len / 3);
    for (entries, 0..) |*entry, i| {
        const point = try parsePoint(call, start + 3 * i);
        const number: f64 = @floatFromInt(geohash.encode(point));
        entry.* = .{ .score = number, .member = triples[3 * i + 2] };
    }
    try sorted_sets.addEntries(call, options, entries);
}

/// The longitude at `index` and the latitude after it.
fn parsePoint(call: *Call, index: usize) !Point {
    const point: Point = .{
        .longitude = try parseDegrees(call, index),
        .latitude = try parseDegrees(call, index + 1),
    };
    if (point.isValid()) return point;
    // With 64 bits for the digits, an integer that a client may send has all of its own
    const args = .{ @as(f80, point.longitude), @as(f80, point.latitude) };
    return call.fail("ERR invalid longitude,latitude pair {d:.6},{d:.6}", args);
}

fn parseDegrees(call: *Call, index: usize) !f64 {
    return numbers.parseFloat(f64, call.words[index]) catch
        call.fail("ERR value is not a valid float", .{});
}

fn findPlaces(call: *Call, key: []const u8) !?*const SortedMembers {
    const value = try call.storage.read(key, .sorted_set) orelse return null;
    return &value.data;
}

fn placeOf(places: ?*const SortedMembers, member: []const u8) ?Point {
    const present = places orelse return null;
    return geohash.decode(numberOf(present.scoreOf(member) orelse return null));
}

/// Any score can be there, because ZADD does not know that this is about places. What is no number
/// of a place becomes the same one as in Redis on a machine with x86.
fn numberOf(score: f64) u64 {
    if (score >= 1 << 64) return 0;
    if (score < 0) return @bitCast(std.math.lossyCast(i64, score));
    return @intFromFloat(score);
}

/// GEOPOS key [member [member ...]]
fn geopos(call: *Call) !void {
    const places = try findPlaces(call, call.key());
    const members = call.words[2..];
    try call.reply.array(members.len);
    for (members) |member| {
        if (placeOf(places, member)) |point| {
            try replyPoint(call, point);
        } else try call.reply.noArray();
    }
}

fn replyPoint(call: *Call, point: Point) !void {
    try call.reply.array(2);
    try call.reply.longDouble(point.longitude);
    try call.reply.longDouble(point.latitude);
}

/// GEOHASH key [member [member ...]]
fn geohashCommand(call: *Call) !void {
    const places = try findPlaces(call, call.key());
    const members = call.words[2..];
    try call.reply.array(members.len);
    for (members) |member| {
        const score = if (places) |present| present.scoreOf(member) else null;
        if (score) |present| {
            try call.reply.text(&geohash.name(numberOf(present)));
        } else try call.reply.nothing();
    }
}

/// GEODIST key member1 member2 [M|KM|FT|MI]
fn geodist(call: *Call) !void {
    const unit_m = if (call.words.len == 5) try parseUnit(call, 4) else 1;
    if (call.words.len > 5) return call.failSyntax();
    const places = try findPlaces(call, call.key());
    const from = placeOf(places, call.words[2]) orelse return call.reply.nothing();
    const to = placeOf(places, call.words[3]) orelse return call.reply.nothing();
    try replyDistance(call, geohash.distance(from, to) / unit_m);
}

/// The length of a unit in meters.
fn parseUnit(call: *Call, index: usize) !f64 {
    if (call.is(index, "M")) return 1;
    if (call.is(index, "KM")) return 1000;
    if (call.is(index, "FT")) return 0.3048;
    if (call.is(index, "MI")) return 1609.34;
    return call.fail("ERR unsupported unit provided. please use M, KM, FT, MI", .{});
}

/// A text in RESP3 too.
fn replyDistance(call: *Call, distance: f64) !void {
    try call.reply.text(try std.fmt.allocPrint(call.arena, "{d:.4}", .{distance}));
}

/// Which of the commands a search belongs to.
const Origin = enum { search, search_store, radius, radius_read };

const Search = struct {
    places: ?*const SortedMembers,
    /// Undefined if there are no places.
    middle: Point = undefined,
    has_middle: bool = false,
    shape: ?geohash.Shape = null,
    unit_m: f64 = 1,
    order: enum { none, ascending, descending } = .none,
    /// Zero stands for no limit.
    count: usize = 0,
    /// Take whatever is found first.
    takes_any: bool = false,
    with_distance: bool = false,
    with_hash: bool = false,
    with_point: bool = false,
    /// Where the result goes, if not to the client.
    destination: ?[]const u8 = null,
    stores_distance: bool = false,
};

const Hit = struct {
    member: []const u8,
    score: f64,
    distance_m: f64,

    fn isNearer(_: void, a: Hit, b: Hit) bool {
        return a.distance_m < b.distance_m;
    }

    fn isFarther(_: void, a: Hit, b: Hit) bool {
        return a.distance_m > b.distance_m;
    }
};

/// GEOSEARCH key FROMMEMBER member|FROMLONLAT longitude latitude
/// BYRADIUS radius unit|BYBOX width height unit
/// [ASC|DESC] [COUNT count [ANY]] [WITHCOORD] [WITHDIST] [WITHHASH]
fn geosearch(call: *Call) !void {
    var search: Search = .{ .places = try findPlaces(call, call.key()) };
    try parseOptions(call, 2, .search, &search);
    try run(call, search, "geosearchstore");
}

/// GEOSEARCHSTORE destination source, then the options of GEOSEARCH without WITH, and [STOREDIST]
fn geosearchstore(call: *Call) !void {
    var search: Search = .{
        .places = try findPlaces(call, call.words[2]),
        .destination = call.key(),
    };
    try parseOptions(call, 3, .search_store, &search);
    try run(call, search, "geosearchstore");
}

/// GEORADIUS key longitude latitude radius unit [WITHCOORD] [WITHDIST] [WITHHASH]
/// [COUNT count [ANY]] [ASC|DESC] [STORE key|STOREDIST key]
fn georadius(call: *Call) !void {
    try searchAroundPoint(call, .radius);
}

/// GEORADIUS_RO is GEORADIUS without STORE and STOREDIST
fn georadiusRo(call: *Call) !void {
    try searchAroundPoint(call, .radius_read);
}

fn searchAroundPoint(call: *Call, origin: Origin) !void {
    var search: Search = .{ .places = try findPlaces(call, call.key()) };
    search.middle = try parsePoint(call, 2);
    try parseRadius(call, 4, &search);
    try parseOptions(call, 6, origin, &search);
    try run(call, search, "georadiusstore");
}

/// GEORADIUSBYMEMBER key member radius unit, then the options of GEORADIUS
fn georadiusbymember(call: *Call) !void {
    try searchAroundMember(call, .radius);
}

/// GEORADIUSBYMEMBER_RO is GEORADIUSBYMEMBER without STORE and STOREDIST
fn georadiusbymemberRo(call: *Call) !void {
    try searchAroundMember(call, .radius_read);
}

fn searchAroundMember(call: *Call, origin: Origin) !void {
    var search: Search = .{ .places = try findPlaces(call, call.key()) };
    // Without places Redis does not look at the member and the radius either
    if (search.places != null) {
        search.middle = try findMiddle(call, search.places, call.words[2]);
        try parseRadius(call, 3, &search);
    }
    try parseOptions(call, 5, origin, &search);
    try run(call, search, "georadiusstore");
}

fn findMiddle(call: *Call, places: ?*const SortedMembers, member: []const u8) !Point {
    return placeOf(places, member) orelse
        call.fail("ERR could not decode requested zset member", .{});
}

/// A radius and its unit.
fn parseRadius(call: *Call, index: usize, search: *Search) !void {
    const radius = try parseLength(call, index, "need numeric radius");
    if (radius < 0) return call.fail("ERR radius cannot be negative", .{});
    search.unit_m = try parseUnit(call, index + 1);
    search.shape = .{ .radius = radius * search.unit_m };
}

/// A width, a height and their unit.
fn parseBox(call: *Call, index: usize, search: *Search) !void {
    const width = try parseLength(call, index, "need numeric width");
    const height = try parseLength(call, index + 1, "need numeric height");
    if (width < 0 or height < 0) {
        return call.fail("ERR height or width cannot be negative", .{});
    }
    search.unit_m = try parseUnit(call, index + 2);
    const unit_m = search.unit_m;
    search.shape = .{ .box = .{ .width = width * unit_m, .height = height * unit_m } };
}

fn parseLength(call: *Call, index: usize, comptime message: []const u8) !f64 {
    return numbers.parseFloat(f64, call.words[index]) catch call.fail("ERR " ++ message, .{});
}

fn parseOptions(call: *Call, start: usize, origin: Origin, search: *Search) !void {
    var index = start;
    while (index < call.words.len) {
        index += try parseReplyOption(call, index, search) orelse
            try parseSourceOption(call, index, origin, search) orelse
            return call.failSyntax();
    }
    if (search.destination != null and
        (search.with_distance or search.with_hash or search.with_point))
    {
        const name = if (origin == .search_store) "GEOSEARCHSTORE" else "STORE option in GEORADIUS";
        const format = "ERR {s} is not compatible with WITHDIST, WITHHASH and WITHCOORD options";
        return call.fail(format, .{name});
    }
    if (origin == .search or origin == .search_store) {
        const name = call.words[0];
        if (!search.has_middle) {
            const format = "ERR exactly one of FROMMEMBER or FROMLONLAT can be specified for {s}";
            return call.fail(format, .{name});
        }
        if (search.shape == null) {
            const format = "ERR exactly one of BYRADIUS and BYBOX can be specified for {s}";
            return call.fail(format, .{name});
        }
    }
    if (search.takes_any and search.count == 0) {
        return call.fail("ERR the ANY argument requires COUNT argument", .{});
    }
}

/// Options about the reply. Returns how many words they take, or null if it is another one.
fn parseReplyOption(call: *Call, index: usize, search: *Search) !?usize {
    if (call.is(index, "WITHDIST")) {
        search.with_distance = true;
    } else if (call.is(index, "WITHHASH")) {
        search.with_hash = true;
    } else if (call.is(index, "WITHCOORD")) {
        search.with_point = true;
    } else if (call.is(index, "ANY")) {
        search.takes_any = true;
    } else if (call.is(index, "ASC")) {
        search.order = .ascending;
    } else if (call.is(index, "DESC")) {
        search.order = .descending;
    } else if (call.is(index, "COUNT") and index + 1 < call.words.len) {
        const count = try call.integer(index + 1);
        if (count <= 0) return call.fail("ERR COUNT must be > 0", .{});
        search.count = @intCast(count);
        return 2;
    } else return null;
    return 1;
}

/// Options about where to look, and where the result goes. Returns the same.
fn parseSourceOption(call: *Call, index: usize, origin: Origin, search: *Search) !?usize {
    const left = call.words.len - index - 1;
    if (origin == .radius_read) return null;
    if (origin == .radius) {
        const stores_distance = call.is(index, "STOREDIST");
        if (left == 0 or !(stores_distance or call.is(index, "STORE"))) return null;
        search.stores_distance = stores_distance;
        search.destination = call.words[index + 1];
        return 2;
    }
    if (origin == .search_store and call.is(index, "STOREDIST")) {
        search.stores_distance = true;
        return 1;
    }
    const is_box = if (search.shape) |shape| shape == .box else null;
    if (call.is(index, "BYRADIUS") and left >= 2 and is_box != true) {
        try parseRadius(call, index + 1, search);
        return 3;
    }
    if (call.is(index, "BYBOX") and left >= 3 and is_box != false) {
        try parseBox(call, index + 1, search);
        return 4;
    }
    if (call.is(index, "FROMMEMBER") and left >= 1) {
        if (search.places != null) {
            search.middle = try findMiddle(call, search.places, call.words[index + 1]);
        }
        search.has_middle = true;
        return 2;
    }
    if (call.is(index, "FROMLONLAT") and left >= 2) {
        search.middle = try parsePoint(call, index + 1);
        search.has_middle = true;
        return 3;
    }
    return null;
}

/// `event` is for a result that is stored.
fn run(call: *Call, search: Search, event: []const u8) !void {
    const hits = if (search.places) |places| try find(call, places, search) else &.{};
    const destination = search.destination orelse {
        try call.reply.array(hits.len);
        for (hits) |hit| try replyHit(call, search, hit);
        return;
    };
    const entries = try call.arena.alloc(Entry, hits.len);
    for (entries, hits) |*entry, hit| {
        const score = if (search.stores_distance) hit.distance_m / search.unit_m else hit.score;
        entry.* = .{ .score = score, .member = hit.member };
    }
    SortedMembers.sort(entries);
    try sorted_sets.store(call, destination, entries, event);
}

fn find(call: *Call, places: *const SortedMembers, search: Search) ![]const Hit {
    const shape = search.shape.?;
    const hits_max = if (search.takes_any) search.count else std.math.maxInt(usize);
    var hits: std.ArrayList(Hit) = .empty;
    const ranges = geohash.rangesAround(search.middle, shape);
    for (ranges.slice()) |range| {
        const first: f64 = @floatFromInt(range.first);
        const end: f64 = @floatFromInt(range.end);
        const found = places.betweenScores(
            .{ .score = first },
            .{ .score = end, .is_included = false },
        );
        var it = places.iterator(found);
        while (it.next()) |entry| {
            if (hits.items.len == hits_max) break;
            const point = geohash.decode(numberOf(entry.score));
            const distance_m = shape.distanceTo(search.middle, point) orelse continue;
            try hits.append(call.arena, .{
                .member = entry.member,
                .score = entry.score,
                .distance_m = distance_m,
            });
        }
    }
    switch (search.order) {
        // A limit without an order would return any of them
        .none => if (search.count > 0 and !search.takes_any) {
            std.mem.sort(Hit, hits.items, {}, Hit.isNearer);
        },
        .ascending => std.mem.sort(Hit, hits.items, {}, Hit.isNearer),
        .descending => std.mem.sort(Hit, hits.items, {}, Hit.isFarther),
    }
    const len = hits.items.len;
    return hits.items[0..if (search.count > 0) @min(search.count, len) else len];
}

fn replyHit(call: *Call, search: Search, hit: Hit) !void {
    var details: usize = 0;
    for ([_]bool{ search.with_distance, search.with_hash, search.with_point }) |is_wanted| {
        details += @intFromBool(is_wanted);
    }
    if (details > 0) try call.reply.array(1 + details);
    try call.reply.text(hit.member);
    if (search.with_distance) try replyDistance(call, hit.distance_m / search.unit_m);
    if (search.with_hash) try call.reply.integer(numberOf(hit.score));
    if (search.with_point) try replyPoint(call, geohash.decode(numberOf(hit.score)));
}
