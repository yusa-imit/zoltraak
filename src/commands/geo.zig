const std = @import("std");
const numbers = @import("../utils/numbers.zig");
const protocol = @import("../protocol/parser.zig");
const writer_mod = @import("../protocol/writer.zig");
const storage_mod = @import("../storage/memory.zig");
const notifications_mod = @import("../storage/notifications.zig");
const pubsub_mod = @import("../storage/pubsub.zig");
const client_mod = @import("./client.zig");
const zuda = @import("zuda");

const RespValue = protocol.RespValue;
const Writer = writer_mod.Writer;
const Storage = storage_mod.Storage;
const PubSub = pubsub_mod.PubSub;
const Coord = zuda.algorithms.geometry.Coord;
const RespProtocol = client_mod.RespProtocol;

// Geospatial constants
const EARTH_RADIUS_METERS = 6372797.560856; // Earth radius in meters (WGS84)
const MIN_LAT = -85.05112878;
const MAX_LAT = 85.05112878;
const MIN_LON = -180.0;
const MAX_LON = 180.0;

/// GeoHash encoding parameters (52-bit precision like Redis)
const GEOHASH_STEP_MAX = 26; // 26 steps = 52 bits
const GEOHASH_LAT_RANGE = [2]f64{ -90.0, 90.0 };
const GEOHASH_LON_RANGE = [2]f64{ -180.0, 180.0 };

/// Publish keyspace notification for a sorted set command
fn notifyZsetEvent(
    allocator: std.mem.Allocator,
    storage: *Storage,
    pubsub_state: *PubSub,
    db_index: u32,
    key: []const u8,
    event_name: []const u8,
) void {
    const config_value = storage.config.getAsString("notify-keyspace-events") catch return;
    const config_str = config_value orelse return;
    const flags = notifications_mod.parseNotificationFlags(config_str);

    if (!notifications_mod.shouldNotify(flags, .sorted_set)) return;

    notifications_mod.publishNotification(allocator, pubsub_state, db_index, key, event_name, flags) catch {};
}

/// Encodes latitude and longitude into a 52-bit geohash
/// NOTE: Cannot migrate to zuda - zuda uses string-based encoding, Redis uses 52-bit integer
fn encodeGeohash(latitude: f64, longitude: f64) !u64 {
    if (latitude < MIN_LAT or latitude > MAX_LAT) return error.InvalidLatitude;
    if (longitude < MIN_LON or longitude > MAX_LON) return error.InvalidLongitude;

    var lat_range = GEOHASH_LAT_RANGE;
    var lon_range = GEOHASH_LON_RANGE;
    var hash: u64 = 0;
    var bit: u6 = 0;

    while (bit < GEOHASH_STEP_MAX * 2) : (bit += 1) {
        if (bit % 2 == 0) {
            // Even bit: longitude
            const mid = (lon_range[0] + lon_range[1]) / 2.0;
            if (longitude > mid) {
                hash |= @as(u64, 1) << @intCast(51 - bit);
                lon_range[0] = mid;
            } else {
                lon_range[1] = mid;
            }
        } else {
            // Odd bit: latitude
            const mid = (lat_range[0] + lat_range[1]) / 2.0;
            if (latitude > mid) {
                hash |= @as(u64, 1) << @intCast(51 - bit);
                lat_range[0] = mid;
            } else {
                lat_range[1] = mid;
            }
        }
    }

    return hash;
}

const Coords = struct { lat: f64, lon: f64 };

/// Decodes a 52-bit geohash into latitude and longitude
/// NOTE: Cannot migrate to zuda - zuda uses string-based encoding, Redis uses 52-bit integer
fn decodeGeohash(hash: u64) Coords {
    var lat_range = GEOHASH_LAT_RANGE;
    var lon_range = GEOHASH_LON_RANGE;
    var bit: u6 = 0;

    while (bit < GEOHASH_STEP_MAX * 2) : (bit += 1) {
        const is_set = (hash & (@as(u64, 1) << @intCast(51 - bit))) != 0;

        if (bit % 2 == 0) {
            // Even bit: longitude
            const mid = (lon_range[0] + lon_range[1]) / 2.0;
            if (is_set) {
                lon_range[0] = mid;
            } else {
                lon_range[1] = mid;
            }
        } else {
            // Odd bit: latitude
            const mid = (lat_range[0] + lat_range[1]) / 2.0;
            if (is_set) {
                lat_range[0] = mid;
            } else {
                lat_range[1] = mid;
            }
        }
    }

    return .{
        .lat = (lat_range[0] + lat_range[1]) / 2.0,
        .lon = (lon_range[0] + lon_range[1]) / 2.0,
    };
}

/// Constants for meter-to-degree conversion
const METERS_PER_DEGREE_LAT = 111_320.0; // ~111.32 km per degree latitude

/// Converts meters to degrees latitude
fn metersToDegreeLat(meters: f64) f64 {
    return meters / METERS_PER_DEGREE_LAT;
}

/// Converts meters to degrees longitude (latitude-dependent)
fn metersToDegreeLon(meters: f64, latitude: f64) f64 {
    const lat_rad = latitude * std.math.pi / 180.0;
    return meters / (METERS_PER_DEGREE_LAT * @cos(lat_rad));
}

/// Checks if a point is within a rectangular box
fn isInBox(point_lat: f64, point_lon: f64, center_lat: f64, center_lon: f64, width_meters: f64, height_meters: f64) bool {
    const lat_delta = metersToDegreeLat(height_meters / 2.0);
    const lon_delta = metersToDegreeLon(width_meters / 2.0, center_lat);

    const min_lat = center_lat - lat_delta;
    const max_lat = center_lat + lat_delta;
    const min_lon = center_lon - lon_delta;
    const max_lon = center_lon + lon_delta;

    return point_lat >= min_lat and point_lat <= max_lat and
        point_lon >= min_lon and point_lon <= max_lon;
}

/// Calculates distance between two points using Haversine formula
/// Migrated to zuda.algorithms.geometry.haversineDistanceM()
fn haversineDistance(lat1: f64, lon1: f64, lat2: f64, lon2: f64) f64 {
    const from = Coord.init(lat1, lon1);
    const to = Coord.init(lat2, lon2);
    return zuda.algorithms.geometry.haversineDistanceM(from, to);
}

/// Encodes a geohash into base32 string (11 character precision)
fn encodeGeohashBase32(hash: u64, buf: []u8) ![]const u8 {
    const base32 = "0123456789bcdefghjkmnpqrstuvwxyz";
    var result: [11]u8 = undefined;
    var h = hash;
    var i: usize = 0;

    while (i < 11) : (i += 1) {
        const idx = h & 0x1F; // Get lowest 5 bits
        result[10 - i] = base32[@intCast(idx)];
        h >>= 5;
    }

    @memcpy(buf[0..11], &result);
    return buf[0..11];
}

const wrongtype_message = "WRONGTYPE Operation against a key holding the wrong kind of value";

/// GEOADD key [NX | XX] [CH] longitude latitude member [longitude latitude member ...]
pub fn cmdGeoadd(allocator: std.mem.Allocator, storage: *Storage, args: []const RespValue) ![]const u8 {
    var w = Writer.init(allocator);
    defer w.deinit();

    // Minimum: GEOADD key lon lat member = 5 args (args[0]=cmd, args[1]=key, then 3N)
    if (args.len < 5) {
        return w.writeError("ERR wrong number of arguments for 'geoadd' command");
    }

    const key = switch (args[1]) {
        .bulk_string => |s| s,
        else => return w.writeError("ERR invalid key"),
    };

    // Parse optional NX/XX/CH flags
    var nx_flag = false;
    var xx_flag = false;
    var ch_flag = false;
    var triple_start: usize = 2;

    while (triple_start < args.len) {
        const arg = switch (args[triple_start]) {
            .bulk_string => |s| s,
            else => break,
        };
        if (std.ascii.eqlIgnoreCase(arg, "NX")) {
            nx_flag = true;
            triple_start += 1;
        } else if (std.ascii.eqlIgnoreCase(arg, "XX")) {
            xx_flag = true;
            triple_start += 1;
        } else if (std.ascii.eqlIgnoreCase(arg, "CH")) {
            ch_flag = true;
            triple_start += 1;
        } else {
            break;
        }
    }

    // After optional flags, remaining args must form complete triples
    const remaining = args.len - triple_start;
    if (remaining == 0 or remaining % 3 != 0) {
        return w.writeError("ERR wrong number of arguments for 'geoadd' command");
    }

    // Build options bitmask for zadd
    var options: u8 = 0;
    if (nx_flag) options |= 1;
    if (xx_flag) options |= 2;

    var added_count: usize = 0;
    var changed_count: usize = 0;
    var i: usize = triple_start;
    while (i < args.len) : (i += 3) {
        const lon_str = switch (args[i]) {
            .bulk_string => |s| s,
            else => return w.writeError("ERR invalid longitude"),
        };
        const lat_str = switch (args[i + 1]) {
            .bulk_string => |s| s,
            else => return w.writeError("ERR invalid latitude"),
        };
        const member = switch (args[i + 2]) {
            .bulk_string => |s| s,
            else => return w.writeError("ERR invalid member"),
        };

        const lon = numbers.parseFloat(f64, lon_str) catch
            return w.writeError("ERR invalid longitude");
        const lat = numbers.parseFloat(f64, lat_str) catch
            return w.writeError("ERR invalid latitude");

        // Encode coordinates as geohash
        const geohash = encodeGeohash(lat, lon) catch {
            return w.writeError("ERR invalid coordinates");
        };

        // Store as sorted set with geohash as score
        const score: f64 = @floatFromInt(geohash);
        const result = storage.zadd(key, &.{score}, &.{member}, options, null) catch |err| {
            return if (err == error.WrongType) w.writeError(wrongtype_message) else err;
        };
        added_count += result.added;
        changed_count += result.changed;
    }

    // CH flag: return count of changed (new + score-updated), otherwise just added
    if (ch_flag) {
        return w.writeInteger(@intCast(changed_count));
    }
    return w.writeInteger(@intCast(added_count));
}

/// GEOPOS key member [member ...]
/// RESP3: coordinates returned as native double type (,val\r\n); missing members as null (_\r\n).
/// RESP2: coordinates as bulk strings; missing members as null array (*-1\r\n).
pub fn cmdGeopos(allocator: std.mem.Allocator, storage: *Storage, args: []const RespValue, protocol_version: RespProtocol) ![]const u8 {
    if (args.len < 2) {
        var w = Writer.init(allocator);
        defer w.deinit();
        return w.writeError("ERR wrong number of arguments for 'geopos' command");
    }

    const key = switch (args[1]) {
        .bulk_string => |s| s,
        else => {
            var w = Writer.init(allocator);
            defer w.deinit();
            return w.writeError("ERR invalid key");
        },
    };

    // Build response array manually
    var buf = std.ArrayList(u8).empty;
    errdefer buf.deinit(allocator);

    const member_count = args.len - 2;
    try buf.print(allocator, "*{d}\r\n", .{member_count});

    var i: usize = 2;
    while (i < args.len) : (i += 1) {
        const member = switch (args[i]) {
            .bulk_string => |s| s,
            else => {
                buf.deinit(allocator);
                var w = Writer.init(allocator);
                defer w.deinit();
                return w.writeError("ERR invalid member");
            },
        };

        if (storage.zscore(key, member)) |score| {
            const geohash: u64 = std.math.lossyCast(u64, score);
            const coords = decodeGeohash(geohash);

            try buf.appendSlice(allocator, "*2\r\n");

            var lon_buf: [64]u8 = undefined;
            const lon_str = try std.fmt.bufPrint(&lon_buf, "{d:.6}", .{coords.lon});
            var lat_buf: [64]u8 = undefined;
            const lat_str = try std.fmt.bufPrint(&lat_buf, "{d:.6}", .{coords.lat});

            if (protocol_version == .RESP3) {
                try buf.print(allocator, ",{s}\r\n,{s}\r\n", .{ lon_str, lat_str });
            } else {
                try buf.print(allocator, "${d}\r\n{s}\r\n${d}\r\n{s}\r\n", .{ lon_str.len, lon_str, lat_str.len, lat_str });
            }
        } else {
            if (protocol_version == .RESP3) {
                try buf.appendSlice(allocator, "_\r\n");
            } else {
                try buf.appendSlice(allocator, "*-1\r\n");
            }
        }
    }

    return buf.toOwnedSlice(allocator);
}

/// GEODIST key member1 member2 [unit]
pub fn cmdGeodist(allocator: std.mem.Allocator, storage: *Storage, args: []const RespValue, protocol_version: RespProtocol) ![]const u8 {
    var w = Writer.init(allocator);
    defer w.deinit();

    if (args.len < 4 or args.len > 5) {
        return w.writeError("ERR wrong number of arguments for 'geodist' command");
    }

    const key = switch (args[1]) {
        .bulk_string => |s| s,
        else => return w.writeError("ERR invalid key"),
    };
    const member1 = switch (args[2]) {
        .bulk_string => |s| s,
        else => return w.writeError("ERR invalid member"),
    };
    const member2 = switch (args[3]) {
        .bulk_string => |s| s,
        else => return w.writeError("ERR invalid member"),
    };
    const unit = if (args.len == 5) switch (args[4]) {
        .bulk_string => |s| s,
        else => return w.writeError("ERR invalid unit"),
    } else "m";

    const score1 = storage.zscore(key, member1) orelse {
        return w.writeNull();
    };

    const score2 = storage.zscore(key, member2) orelse {
        return w.writeNull();
    };

    const geohash1: u64 = std.math.lossyCast(u64, score1);
    const geohash2: u64 = std.math.lossyCast(u64, score2);
    const coords1 = decodeGeohash(geohash1);
    const coords2 = decodeGeohash(geohash2);

    var distance = haversineDistance(coords1.lat, coords1.lon, coords2.lat, coords2.lon);

    // Convert to requested unit (case-insensitive per Redis spec)
    if (std.ascii.eqlIgnoreCase(unit, "m")) {
        // meters (default)
    } else if (std.ascii.eqlIgnoreCase(unit, "km")) {
        distance /= 1000.0;
    } else if (std.ascii.eqlIgnoreCase(unit, "mi")) {
        distance /= 1609.34;
    } else if (std.ascii.eqlIgnoreCase(unit, "ft")) {
        distance /= 0.3048;
    } else {
        return w.writeError("ERR unsupported unit provided. please use M, KM, FT, MI");
    }

    // RESP3: return native double type
    if (protocol_version == .RESP3) {
        return w.writeDouble(distance);
    }

    var dist_buf: [64]u8 = undefined;
    const dist_str = try std.fmt.bufPrint(&dist_buf, "{d:.4}", .{distance});
    return w.writeBulkString(dist_str);
}

/// GEOHASH key member [member ...]
pub fn cmdGeohash(allocator: std.mem.Allocator, storage: *Storage, args: []const RespValue) ![]const u8 {
    if (args.len < 2) {
        var w = Writer.init(allocator);
        defer w.deinit();
        return w.writeError("ERR wrong number of arguments for 'geohash' command");
    }

    const key = switch (args[1]) {
        .bulk_string => |s| s,
        else => {
            var w = Writer.init(allocator);
            defer w.deinit();
            return w.writeError("ERR invalid key");
        },
    };

    // Build response
    var buf = std.ArrayList(u8).empty;
    errdefer buf.deinit(allocator);

    const member_count = args.len - 2;
    try buf.print(allocator, "*{d}\r\n", .{member_count});

    var i: usize = 2;
    while (i < args.len) : (i += 1) {
        const member = switch (args[i]) {
            .bulk_string => |s| s,
            else => {
                buf.deinit(allocator);
                var w = Writer.init(allocator);
                defer w.deinit();
                return w.writeError("ERR invalid member");
            },
        };

        if (storage.zscore(key, member)) |score| {
            const geohash: u64 = std.math.lossyCast(u64, score);
            var hash_buf: [32]u8 = undefined;
            const hash_str = try encodeGeohashBase32(geohash, &hash_buf);
            try buf.print(allocator, "${d}\r\n{s}\r\n", .{ hash_str.len, hash_str });
        } else {
            try buf.appendSlice(allocator, "$-1\r\n");
        }
    }

    return buf.toOwnedSlice(allocator);
}

/// Result struct for georadius queries
const GeoResult = struct {
    member: []const u8,
    distance: f64,
    geohash: u64,
    coords: Coords,
};

/// GEORADIUS key longitude latitude radius m|km|ft|mi [WITHCOORD] [WITHDIST] [WITHHASH] [COUNT count [ANY]] [ASC|DESC] [STORE key] [STOREDIST key]
/// ps and db_index are needed for keyspace notifications when STORE/STOREDIST is used.
/// Pass ps=null to disable STORE support (used by GEORADIUS_RO).
/// RESP3: WITHDIST distances and WITHCOORD coordinates use native double type (,val\r\n).
pub fn cmdGeoradius(allocator: std.mem.Allocator, storage: *Storage, args: []const RespValue, ps: ?*PubSub, db_index: u32, protocol_version: RespProtocol) ![]const u8 {
    var w = Writer.init(allocator);
    defer w.deinit();

    if (args.len < 6) {
        return w.writeError("ERR wrong number of arguments for 'georadius' command");
    }

    const key = switch (args[1]) {
        .bulk_string => |s| s,
        else => return w.writeError("ERR invalid key"),
    };
    const lon_str = switch (args[2]) {
        .bulk_string => |s| s,
        else => return w.writeError("ERR invalid longitude"),
    };
    const lat_str = switch (args[3]) {
        .bulk_string => |s| s,
        else => return w.writeError("ERR invalid latitude"),
    };
    const radius_str = switch (args[4]) {
        .bulk_string => |s| s,
        else => return w.writeError("ERR invalid radius"),
    };
    const unit = switch (args[5]) {
        .bulk_string => |s| s,
        else => return w.writeError("ERR invalid unit"),
    };

    const lon = numbers.parseFloat(f64, lon_str) catch {
        return w.writeError("ERR invalid longitude");
    };
    const lat = numbers.parseFloat(f64, lat_str) catch {
        return w.writeError("ERR invalid latitude");
    };
    var radius = numbers.parseFloat(f64, radius_str) catch {
        return w.writeError("ERR invalid radius");
    };

    // Convert radius to meters (case-insensitive per Redis spec)
    if (std.ascii.eqlIgnoreCase(unit, "m")) {
        // meters (default)
    } else if (std.ascii.eqlIgnoreCase(unit, "km")) {
        radius *= 1000.0;
    } else if (std.ascii.eqlIgnoreCase(unit, "mi")) {
        radius *= 1609.34;
    } else if (std.ascii.eqlIgnoreCase(unit, "ft")) {
        radius *= 0.3048;
    } else {
        return w.writeError("ERR unsupported unit provided. please use M, KM, FT, MI");
    }

    // Parse options
    var with_coord = false;
    var with_dist = false;
    var with_hash = false;
    var count_limit: ?usize = null;
    var count_any = false;
    var sort_asc = false;
    var sort_desc = false;
    var store_key: ?[]const u8 = null;
    var store_dist = false;

    var i: usize = 6;
    while (i < args.len) {
        const arg_str = switch (args[i]) {
            .bulk_string => |s| s,
            else => return w.writeError("ERR syntax error"),
        };
        const arg_upper = try std.ascii.allocUpperString(allocator, arg_str);
        defer allocator.free(arg_upper);

        if (std.mem.eql(u8, arg_upper, "WITHCOORD")) {
            with_coord = true;
            i += 1;
        } else if (std.mem.eql(u8, arg_upper, "WITHDIST")) {
            with_dist = true;
            i += 1;
        } else if (std.mem.eql(u8, arg_upper, "WITHHASH")) {
            with_hash = true;
            i += 1;
        } else if (std.mem.eql(u8, arg_upper, "COUNT")) {
            if (i + 1 >= args.len) {
                return w.writeError("ERR syntax error");
            }
            const count_str = switch (args[i + 1]) {
                .bulk_string => |s| s,
                else => return w.writeError("ERR invalid count"),
            };
            count_limit = numbers.parseCount(count_str) catch {
                return w.writeError("ERR invalid count");
            };
            i += 2;
            // Optional ANY flag after COUNT value
            if (i < args.len) {
                const next_str = switch (args[i]) {
                    .bulk_string => |s| s,
                    else => continue,
                };
                const next_upper = try std.ascii.allocUpperString(allocator, next_str);
                defer allocator.free(next_upper);
                if (std.mem.eql(u8, next_upper, "ANY")) {
                    count_any = true;
                    i += 1;
                }
            }
        } else if (std.mem.eql(u8, arg_upper, "ASC")) {
            sort_asc = true;
            i += 1;
        } else if (std.mem.eql(u8, arg_upper, "DESC")) {
            sort_desc = true;
            i += 1;
        } else if (std.mem.eql(u8, arg_upper, "STORE")) {
            if (ps == null) return w.writeError("ERR syntax error");
            if (i + 1 >= args.len) return w.writeError("ERR syntax error");
            store_key = switch (args[i + 1]) {
                .bulk_string => |s| s,
                else => return w.writeError("ERR syntax error"),
            };
            store_dist = false;
            i += 2;
        } else if (std.mem.eql(u8, arg_upper, "STOREDIST")) {
            if (ps == null) return w.writeError("ERR syntax error");
            if (i + 1 >= args.len) return w.writeError("ERR syntax error");
            store_key = switch (args[i + 1]) {
                .bulk_string => |s| s,
                else => return w.writeError("ERR syntax error"),
            };
            store_dist = true;
            i += 2;
        } else {
            return w.writeError("ERR syntax error");
        }
    }

    // Get all members and filter by radius
    const all_members = try storage.zrange(allocator, key, 0, -1, false) orelse {
        // Key doesn't exist or is not a sorted set
        if (store_key != null) {
            var buf = std.ArrayList(u8).empty;
            defer buf.deinit(allocator);
            try buf.appendSlice(allocator, ":0\r\n");
            return buf.toOwnedSlice(allocator);
        }
        var buf = std.ArrayList(u8).empty;
        defer buf.deinit(allocator);
        try buf.appendSlice(allocator, "*0\r\n");
        return buf.toOwnedSlice(allocator);
    };
    defer allocator.free(all_members);

    var results = std.ArrayList(GeoResult).empty;
    defer results.deinit(allocator);

    for (all_members) |member| {
        if (storage.zscore(key, member)) |score| {
            const geohash: u64 = std.math.lossyCast(u64, score);
            const coords = decodeGeohash(geohash);
            const distance = haversineDistance(lat, lon, coords.lat, coords.lon);

            if (distance <= radius) {
                try results.append(allocator, .{
                    .member = member,
                    .distance = distance,
                    .geohash = geohash,
                    .coords = coords,
                });
            }
        }
    }

    // Sort by distance if requested (skip if ANY flag is set with a count limit — any results OK)
    const needs_sort = (sort_asc or sort_desc) and !(count_any and count_limit != null);
    if (needs_sort) {
        const Context = struct {
            fn lessThan(_: void, a: GeoResult, b: GeoResult) bool {
                return a.distance < b.distance;
            }
            fn greaterThan(_: void, a: GeoResult, b: GeoResult) bool {
                return a.distance > b.distance;
            }
        };

        if (sort_asc) {
            std.mem.sort(GeoResult, results.items, {}, Context.lessThan);
        } else {
            std.mem.sort(GeoResult, results.items, {}, Context.greaterThan);
        }
    }

    const result_count = if (count_limit) |limit| @min(limit, results.items.len) else results.items.len;

    // STORE / STOREDIST: save results into destination sorted set and return count
    if (store_key) |dest_key| {
        var members = std.ArrayList([]const u8).empty;
        defer {
            for (members.items) |m| allocator.free(m);
            members.deinit(allocator);
        }
        var scores = std.ArrayList(f64).empty;
        defer scores.deinit(allocator);

        for (results.items[0..result_count]) |result| {
            const member_copy = try allocator.dupe(u8, result.member);
            try members.append(allocator, member_copy);
            const score: f64 = if (store_dist) blk: {
                var dist = result.distance;
                if (std.ascii.eqlIgnoreCase(unit, "km")) {
                    dist /= 1000.0;
                } else if (std.ascii.eqlIgnoreCase(unit, "mi")) {
                    dist /= 1609.34;
                } else if (std.ascii.eqlIgnoreCase(unit, "ft")) {
                    dist /= 0.3048;
                }
                break :blk dist;
            } else @floatFromInt(result.geohash);
            try scores.append(allocator, score);
        }

        _ = storage.del(&[_][]const u8{dest_key});
        _ = try storage.zadd(dest_key, scores.items, members.items, 0, null);

        if (result_count > 0) {
            if (ps) |pub_sub| {
                notifyZsetEvent(allocator, storage, pub_sub, db_index, dest_key, "georadiusstore");
            }
        }

        var buf = std.ArrayList(u8).empty;
        defer buf.deinit(allocator);
        try buf.print(allocator, ":{d}\r\n", .{result_count});
        return buf.toOwnedSlice(allocator);
    }

    // Build regular response
    var buf = std.ArrayList(u8).empty;
    errdefer buf.deinit(allocator);

    try buf.print(allocator, "*{d}\r\n", .{result_count});

    for (results.items[0..result_count]) |result| {
        var field_count: usize = 1;
        if (with_dist) field_count += 1;
        if (with_hash) field_count += 1;
        if (with_coord) field_count += 1;

        if (field_count > 1) {
            try buf.print(allocator, "*{d}\r\n", .{field_count});
        }

        // Member name
        try buf.print(allocator, "${d}\r\n{s}\r\n", .{ result.member.len, result.member });

        // Distance
        if (with_dist) {
            var dist = result.distance;
            if (std.ascii.eqlIgnoreCase(unit, "km")) {
                dist /= 1000.0;
            } else if (std.ascii.eqlIgnoreCase(unit, "mi")) {
                dist /= 1609.34;
            } else if (std.ascii.eqlIgnoreCase(unit, "ft")) {
                dist /= 0.3048;
            }
            var dist_buf: [64]u8 = undefined;
            const dist_str = try std.fmt.bufPrint(&dist_buf, "{d:.4}", .{dist});
            if (protocol_version == .RESP3) {
                try buf.print(allocator, ",{s}\r\n", .{dist_str});
            } else {
                try buf.print(allocator, "${d}\r\n{s}\r\n", .{ dist_str.len, dist_str });
            }
        }

        // Geohash (always integer regardless of protocol)
        if (with_hash) {
            try buf.print(allocator, ":{d}\r\n", .{result.geohash});
        }

        // Coordinates
        if (with_coord) {
            try buf.appendSlice(allocator, "*2\r\n");
            var lon_buf: [64]u8 = undefined;
            const lon_str_result = try std.fmt.bufPrint(&lon_buf, "{d:.6}", .{result.coords.lon});
            var lat_buf: [64]u8 = undefined;
            const lat_str_result = try std.fmt.bufPrint(&lat_buf, "{d:.6}", .{result.coords.lat});
            if (protocol_version == .RESP3) {
                try buf.print(allocator, ",{s}\r\n,{s}\r\n", .{ lon_str_result, lat_str_result });
            } else {
                try buf.print(allocator, "${d}\r\n{s}\r\n${d}\r\n{s}\r\n", .{ lon_str_result.len, lon_str_result, lat_str_result.len, lat_str_result });
            }
        }
    }

    return buf.toOwnedSlice(allocator);
}

/// GEORADIUS_RO - read-only variant of GEORADIUS (deprecated but used by read-only replicas)
/// Syntax: GEORADIUS_RO key longitude latitude radius <M|KM|FT|MI> [WITHCOORD] [WITHDIST] [WITHHASH] [COUNT count [ANY]] [ASC|DESC]
/// Does NOT support STORE/STOREDIST (read-only).
pub fn cmdGeoradiusRo(allocator: std.mem.Allocator, storage: *Storage, args: []const RespValue, protocol_version: RespProtocol) ![]const u8 {
    // Pass ps=null to disable STORE/STOREDIST (returns ERR syntax error if attempted)
    return cmdGeoradius(allocator, storage, args, null, 0, protocol_version);
}

/// GEORADIUSBYMEMBER - radius query from a member's location
/// Syntax: GEORADIUSBYMEMBER key member radius <M|KM|FT|MI> [WITHCOORD] [WITHDIST] [WITHHASH] [COUNT count [ANY]] [ASC|DESC] [STORE key] [STOREDIST key]
/// ps and db_index are needed for keyspace notifications when STORE/STOREDIST is used.
/// Pass ps=null to disable STORE support (used by GEORADIUSBYMEMBER_RO).
/// RESP3: WITHDIST distances and WITHCOORD coordinates use native double type (,val\r\n).
pub fn cmdGeoradiusbymember(allocator: std.mem.Allocator, storage: *Storage, args: []const RespValue, ps: ?*PubSub, db_index: u32, protocol_version: RespProtocol) ![]const u8 {
    var w = Writer.init(allocator);
    defer w.deinit();

    if (args.len < 5) {
        return w.writeError("ERR wrong number of arguments for 'georadiusbymember' command");
    }

    const key = switch (args[1]) {
        .bulk_string => |s| s,
        else => return w.writeError("ERR invalid key"),
    };
    const member = switch (args[2]) {
        .bulk_string => |s| s,
        else => return w.writeError("ERR invalid member"),
    };
    const radius_str = switch (args[3]) {
        .bulk_string => |s| s,
        else => return w.writeError("ERR invalid radius"),
    };
    const unit = switch (args[4]) {
        .bulk_string => |s| s,
        else => return w.writeError("ERR invalid unit"),
    };

    // Look up member's position
    const score = storage.zscore(key, member) orelse {
        // Member not found - return empty array
        var buf = std.ArrayList(u8).empty;
        defer buf.deinit(allocator);
        try buf.appendSlice(allocator, "*0\r\n");
        return buf.toOwnedSlice(allocator);
    };

    const geohash: u64 = std.math.lossyCast(u64, score);
    const coords = decodeGeohash(geohash);
    const lat = coords.lat;
    const lon = coords.lon;

    var radius = numbers.parseFloat(f64, radius_str) catch {
        return w.writeError("ERR invalid radius");
    };

    // Convert radius to meters
    // Convert radius to meters (case-insensitive per Redis spec)
    if (std.ascii.eqlIgnoreCase(unit, "m")) {
        // meters (default)
    } else if (std.ascii.eqlIgnoreCase(unit, "km")) {
        radius *= 1000.0;
    } else if (std.ascii.eqlIgnoreCase(unit, "mi")) {
        radius *= 1609.34;
    } else if (std.ascii.eqlIgnoreCase(unit, "ft")) {
        radius *= 0.3048;
    } else {
        return w.writeError("ERR unsupported unit provided. please use M, KM, FT, MI");
    }

    // Parse options (same as GEORADIUS, including STORE/STOREDIST/ANY)
    var with_coord = false;
    var with_dist = false;
    var with_hash = false;
    var count_limit: ?usize = null;
    var count_any = false;
    var sort_asc = false;
    var sort_desc = false;
    var store_key: ?[]const u8 = null;
    var store_dist_flag = false;

    var i: usize = 5;
    while (i < args.len) {
        const arg_str = switch (args[i]) {
            .bulk_string => |s| s,
            else => return w.writeError("ERR syntax error"),
        };
        const arg_upper = try std.ascii.allocUpperString(allocator, arg_str);
        defer allocator.free(arg_upper);

        if (std.mem.eql(u8, arg_upper, "WITHCOORD")) {
            with_coord = true;
            i += 1;
        } else if (std.mem.eql(u8, arg_upper, "WITHDIST")) {
            with_dist = true;
            i += 1;
        } else if (std.mem.eql(u8, arg_upper, "WITHHASH")) {
            with_hash = true;
            i += 1;
        } else if (std.mem.eql(u8, arg_upper, "COUNT")) {
            if (i + 1 >= args.len) {
                return w.writeError("ERR syntax error");
            }
            const count_str = switch (args[i + 1]) {
                .bulk_string => |s| s,
                else => return w.writeError("ERR invalid count"),
            };
            count_limit = numbers.parseCount(count_str) catch {
                return w.writeError("ERR invalid count");
            };
            i += 2;
            // Optional ANY flag after COUNT value
            if (i < args.len) {
                const next_str = switch (args[i]) {
                    .bulk_string => |s| s,
                    else => continue,
                };
                const next_upper = try std.ascii.allocUpperString(allocator, next_str);
                defer allocator.free(next_upper);
                if (std.mem.eql(u8, next_upper, "ANY")) {
                    count_any = true;
                    i += 1;
                }
            }
        } else if (std.mem.eql(u8, arg_upper, "ASC")) {
            sort_asc = true;
            i += 1;
        } else if (std.mem.eql(u8, arg_upper, "DESC")) {
            sort_desc = true;
            i += 1;
        } else if (std.mem.eql(u8, arg_upper, "STORE")) {
            if (ps == null) return w.writeError("ERR syntax error");
            if (i + 1 >= args.len) return w.writeError("ERR syntax error");
            store_key = switch (args[i + 1]) {
                .bulk_string => |s| s,
                else => return w.writeError("ERR syntax error"),
            };
            store_dist_flag = false;
            i += 2;
        } else if (std.mem.eql(u8, arg_upper, "STOREDIST")) {
            if (ps == null) return w.writeError("ERR syntax error");
            if (i + 1 >= args.len) return w.writeError("ERR syntax error");
            store_key = switch (args[i + 1]) {
                .bulk_string => |s| s,
                else => return w.writeError("ERR syntax error"),
            };
            store_dist_flag = true;
            i += 2;
        } else {
            return w.writeError("ERR syntax error");
        }
    }

    // Get all members and filter by radius (reuse GEORADIUS logic)
    const all_members = try storage.zrange(allocator, key, 0, -1, false) orelse {
        if (store_key != null) {
            var buf = std.ArrayList(u8).empty;
            defer buf.deinit(allocator);
            try buf.appendSlice(allocator, ":0\r\n");
            return buf.toOwnedSlice(allocator);
        }
        var buf = std.ArrayList(u8).empty;
        defer buf.deinit(allocator);
        try buf.appendSlice(allocator, "*0\r\n");
        return buf.toOwnedSlice(allocator);
    };
    defer allocator.free(all_members);

    var results = std.ArrayList(GeoResult).empty;
    defer results.deinit(allocator);

    for (all_members) |m| {
        if (storage.zscore(key, m)) |member_score| {
            const member_geohash: u64 = std.math.lossyCast(u64, member_score);
            const member_coords = decodeGeohash(member_geohash);
            const distance = haversineDistance(lat, lon, member_coords.lat, member_coords.lon);

            if (distance <= radius) {
                try results.append(allocator, .{
                    .member = m,
                    .distance = distance,
                    .geohash = member_geohash,
                    .coords = member_coords,
                });
            }
        }
    }

    // Sort by distance if requested (skip if ANY flag is set with a count limit)
    const needs_sort_bymember = (sort_asc or sort_desc) and !(count_any and count_limit != null);
    if (needs_sort_bymember) {
        const Context = struct {
            fn lessThan(_: void, a: GeoResult, b: GeoResult) bool {
                return a.distance < b.distance;
            }
            fn greaterThan(_: void, a: GeoResult, b: GeoResult) bool {
                return a.distance > b.distance;
            }
        };

        if (sort_asc) {
            std.mem.sort(GeoResult, results.items, {}, Context.lessThan);
        } else {
            std.mem.sort(GeoResult, results.items, {}, Context.greaterThan);
        }
    }

    const result_count = if (count_limit) |limit| @min(limit, results.items.len) else results.items.len;

    // STORE / STOREDIST: save results into destination sorted set and return count
    if (store_key) |dest_key| {
        var members = std.ArrayList([]const u8).empty;
        defer {
            for (members.items) |m| allocator.free(m);
            members.deinit(allocator);
        }
        var scores = std.ArrayList(f64).empty;
        defer scores.deinit(allocator);

        for (results.items[0..result_count]) |result| {
            const member_copy = try allocator.dupe(u8, result.member);
            try members.append(allocator, member_copy);
            const stored_score: f64 = if (store_dist_flag) blk: {
                var dist = result.distance;
                if (std.ascii.eqlIgnoreCase(unit, "km")) {
                    dist /= 1000.0;
                } else if (std.ascii.eqlIgnoreCase(unit, "mi")) {
                    dist /= 1609.34;
                } else if (std.ascii.eqlIgnoreCase(unit, "ft")) {
                    dist /= 0.3048;
                }
                break :blk dist;
            } else @floatFromInt(result.geohash);
            try scores.append(allocator, stored_score);
        }

        _ = storage.del(&[_][]const u8{dest_key});
        _ = try storage.zadd(dest_key, scores.items, members.items, 0, null);

        if (result_count > 0) {
            if (ps) |pub_sub| {
                notifyZsetEvent(allocator, storage, pub_sub, db_index, dest_key, "georadiusbymemberstore");
            }
        }

        var buf = std.ArrayList(u8).empty;
        defer buf.deinit(allocator);
        try buf.print(allocator, ":{d}\r\n", .{result_count});
        return buf.toOwnedSlice(allocator);
    }

    // Build response (same format as GEORADIUS)
    var buf = std.ArrayList(u8).empty;
    errdefer buf.deinit(allocator);

    try buf.print(allocator, "*{d}\r\n", .{result_count});

    for (results.items[0..result_count]) |result| {
        var field_count: usize = 1;
        if (with_dist) field_count += 1;
        if (with_hash) field_count += 1;
        if (with_coord) field_count += 1;

        if (field_count > 1) {
            try buf.print(allocator, "*{d}\r\n", .{field_count});
        }

        // Member name
        try buf.print(allocator, "${d}\r\n{s}\r\n", .{ result.member.len, result.member });

        // Distance
        if (with_dist) {
            var dist = result.distance;
            if (std.ascii.eqlIgnoreCase(unit, "km")) {
                dist /= 1000.0;
            } else if (std.ascii.eqlIgnoreCase(unit, "mi")) {
                dist /= 1609.34;
            } else if (std.ascii.eqlIgnoreCase(unit, "ft")) {
                dist /= 0.3048;
            }
            var dist_buf: [64]u8 = undefined;
            const dist_str = try std.fmt.bufPrint(&dist_buf, "{d:.4}", .{dist});
            if (protocol_version == .RESP3) {
                try buf.print(allocator, ",{s}\r\n", .{dist_str});
            } else {
                try buf.print(allocator, "${d}\r\n{s}\r\n", .{ dist_str.len, dist_str });
            }
        }

        // Geohash (always integer regardless of protocol)
        if (with_hash) {
            try buf.print(allocator, ":{d}\r\n", .{result.geohash});
        }

        // Coordinates
        if (with_coord) {
            try buf.appendSlice(allocator, "*2\r\n");
            var lon_buf: [64]u8 = undefined;
            const lon_str_result = try std.fmt.bufPrint(&lon_buf, "{d:.6}", .{result.coords.lon});
            var lat_buf: [64]u8 = undefined;
            const lat_str_result = try std.fmt.bufPrint(&lat_buf, "{d:.6}", .{result.coords.lat});
            if (protocol_version == .RESP3) {
                try buf.print(allocator, ",{s}\r\n,{s}\r\n", .{ lon_str_result, lat_str_result });
            } else {
                try buf.print(allocator, "${d}\r\n{s}\r\n${d}\r\n{s}\r\n", .{ lon_str_result.len, lon_str_result, lat_str_result.len, lat_str_result });
            }
        }
    }

    return buf.toOwnedSlice(allocator);
}

/// GEORADIUSBYMEMBER_RO - read-only variant of GEORADIUSBYMEMBER (deprecated but used by read-only replicas)
/// Syntax: GEORADIUSBYMEMBER_RO key member radius <M|KM|FT|MI> [WITHCOORD] [WITHDIST] [WITHHASH] [COUNT count [ANY]] [ASC|DESC]
/// Does NOT support STORE/STOREDIST (read-only).
pub fn cmdGeoradiusbymemberRo(allocator: std.mem.Allocator, storage: *Storage, args: []const RespValue, protocol_version: RespProtocol) ![]const u8 {
    // Pass ps=null to disable STORE/STOREDIST (returns ERR syntax error if attempted)
    return cmdGeoradiusbymember(allocator, storage, args, null, 0, protocol_version);
}

/// GEOSEARCH - simplified implementation (BYRADIUS only)
/// RESP3: WITHDIST distances and WITHCOORD coordinates use native double type (,val\r\n).
pub fn cmdGeosearch(allocator: std.mem.Allocator, storage: *Storage, args: []const RespValue, protocol_version: RespProtocol) ![]const u8 {
    var w = Writer.init(allocator);
    defer w.deinit();

    if (args.len < 4) {
        return w.writeError("ERR wrong number of arguments for 'geosearch' command");
    }

    const key = switch (args[1]) {
        .bulk_string => |s| s,
        else => return w.writeError("ERR invalid key"),
    };

    // Parse FROM clause
    var lat: f64 = undefined;
    var lon: f64 = undefined;
    var idx: usize = 2;

    if (idx >= args.len) {
        return w.writeError("ERR syntax error");
    }

    const from_clause = switch (args[idx]) {
        .bulk_string => |s| s,
        else => return w.writeError("ERR syntax error"),
    };
    const from_upper = try std.ascii.allocUpperString(allocator, from_clause);
    defer allocator.free(from_upper);

    if (std.mem.eql(u8, from_upper, "FROMMEMBER")) {
        if (idx + 1 >= args.len) {
            return w.writeError("ERR syntax error");
        }
        const member = switch (args[idx + 1]) {
            .bulk_string => |s| s,
            else => return w.writeError("ERR invalid member"),
        };
        const score = storage.zscore(key, member) orelse {
            // Return empty array if member not found
            var buf = std.ArrayList(u8).empty;
            defer buf.deinit(allocator);
            try buf.appendSlice(allocator, "*0\r\n");
            return buf.toOwnedSlice(allocator);
        };
        const geohash: u64 = std.math.lossyCast(u64, score);
        const coords = decodeGeohash(geohash);
        lat = coords.lat;
        lon = coords.lon;
        idx += 2;
    } else if (std.mem.eql(u8, from_upper, "FROMLONLAT")) {
        if (idx + 2 >= args.len) {
            return w.writeError("ERR syntax error");
        }
        const lon_str = switch (args[idx + 1]) {
            .bulk_string => |s| s,
            else => return w.writeError("ERR invalid longitude"),
        };
        const lat_str = switch (args[idx + 2]) {
            .bulk_string => |s| s,
            else => return w.writeError("ERR invalid latitude"),
        };
        lon = numbers.parseFloat(f64, lon_str) catch {
            return w.writeError("ERR invalid longitude");
        };
        lat = numbers.parseFloat(f64, lat_str) catch {
            return w.writeError("ERR invalid latitude");
        };
        idx += 3;
    } else {
        return w.writeError("ERR syntax error");
    }

    // Parse BY clause (BYRADIUS or BYBOX)
    if (idx >= args.len) {
        return w.writeError("ERR syntax error");
    }
    const by_clause = switch (args[idx]) {
        .bulk_string => |s| s,
        else => return w.writeError("ERR syntax error"),
    };
    const by_upper = try std.ascii.allocUpperString(allocator, by_clause);
    defer allocator.free(by_upper);

    const SearchType = enum { byradius, bybox };
    var search_type: SearchType = undefined;
    var radius_meters: f64 = 0;
    var width_meters: f64 = 0;
    var height_meters: f64 = 0;
    var unit_str: []const u8 = "";

    if (std.mem.eql(u8, by_upper, "BYRADIUS")) {
        search_type = .byradius;

        if (idx + 2 >= args.len) {
            return w.writeError("ERR syntax error");
        }

        const radius_str = switch (args[idx + 1]) {
            .bulk_string => |s| s,
            else => return w.writeError("ERR invalid radius"),
        };
        unit_str = switch (args[idx + 2]) {
            .bulk_string => |s| s,
            else => return w.writeError("ERR invalid unit"),
        };

        const radius = numbers.parseFloat(f64, radius_str) catch {
            return w.writeError("ERR invalid radius");
        };
        idx += 3;

        // Convert radius to meters (case-insensitive per Redis spec)
        if (std.ascii.eqlIgnoreCase(unit_str, "m")) {
            radius_meters = radius;
        } else if (std.ascii.eqlIgnoreCase(unit_str, "km")) {
            radius_meters = radius * 1000.0;
        } else if (std.ascii.eqlIgnoreCase(unit_str, "mi")) {
            radius_meters = radius * 1609.34;
        } else if (std.ascii.eqlIgnoreCase(unit_str, "ft")) {
            radius_meters = radius * 0.3048;
        } else {
            return w.writeError("ERR unsupported unit provided. please use M, KM, FT, MI");
        }
    } else if (std.mem.eql(u8, by_upper, "BYBOX")) {
        search_type = .bybox;

        if (idx + 3 >= args.len) {
            return w.writeError("ERR syntax error");
        }

        const width_str = switch (args[idx + 1]) {
            .bulk_string => |s| s,
            else => return w.writeError("ERR invalid width"),
        };
        const height_str = switch (args[idx + 2]) {
            .bulk_string => |s| s,
            else => return w.writeError("ERR invalid height"),
        };
        unit_str = switch (args[idx + 3]) {
            .bulk_string => |s| s,
            else => return w.writeError("ERR invalid unit"),
        };

        const width = numbers.parseFloat(f64, width_str) catch {
            return w.writeError("ERR invalid width");
        };
        const height = numbers.parseFloat(f64, height_str) catch {
            return w.writeError("ERR invalid height");
        };
        idx += 4;

        // Convert dimensions to meters (case-insensitive per Redis spec)
        if (std.ascii.eqlIgnoreCase(unit_str, "m")) {
            width_meters = width;
            height_meters = height;
        } else if (std.ascii.eqlIgnoreCase(unit_str, "km")) {
            width_meters = width * 1000.0;
            height_meters = height * 1000.0;
        } else if (std.ascii.eqlIgnoreCase(unit_str, "mi")) {
            width_meters = width * 1609.34;
            height_meters = height * 1609.34;
        } else if (std.ascii.eqlIgnoreCase(unit_str, "ft")) {
            width_meters = width * 0.3048;
            height_meters = height * 0.3048;
        } else {
            return w.writeError("ERR unsupported unit provided. please use M, KM, FT, MI");
        }
    } else {
        return w.writeError("ERR syntax error");
    }

    // Parse options (same as GEORADIUS)
    var with_coord = false;
    var with_dist = false;
    var with_hash = false;
    var count_limit: ?usize = null;
    var sort_asc = false;
    var sort_desc = false;

    while (idx < args.len) {
        const arg_str = switch (args[idx]) {
            .bulk_string => |s| s,
            else => return w.writeError("ERR syntax error"),
        };
        const arg_upper = try std.ascii.allocUpperString(allocator, arg_str);
        defer allocator.free(arg_upper);

        if (std.mem.eql(u8, arg_upper, "WITHCOORD")) {
            with_coord = true;
            idx += 1;
        } else if (std.mem.eql(u8, arg_upper, "WITHDIST")) {
            with_dist = true;
            idx += 1;
        } else if (std.mem.eql(u8, arg_upper, "WITHHASH")) {
            with_hash = true;
            idx += 1;
        } else if (std.mem.eql(u8, arg_upper, "COUNT")) {
            if (idx + 1 >= args.len) {
                return w.writeError("ERR syntax error");
            }
            const count_str = switch (args[idx + 1]) {
                .bulk_string => |s| s,
                else => return w.writeError("ERR invalid count"),
            };
            count_limit = numbers.parseCount(count_str) catch {
                return w.writeError("ERR invalid count");
            };
            idx += 2;
        } else if (std.mem.eql(u8, arg_upper, "ASC")) {
            sort_asc = true;
            idx += 1;
        } else if (std.mem.eql(u8, arg_upper, "DESC")) {
            sort_desc = true;
            idx += 1;
        } else {
            return w.writeError("ERR syntax error");
        }
    }

    // Reuse GEORADIUS logic
    const all_members = try storage.zrange(allocator, key, 0, -1, false) orelse {
        // Key doesn't exist or is not a sorted set
        var buf = std.ArrayList(u8).empty;
        defer buf.deinit(allocator);
        try buf.appendSlice(allocator, "*0\r\n");
        return buf.toOwnedSlice(allocator);
    };
    defer allocator.free(all_members);

    var results = std.ArrayList(GeoResult).empty;
    defer results.deinit(allocator);

    for (all_members) |member| {
        if (storage.zscore(key, member)) |score| {
            const geohash: u64 = std.math.lossyCast(u64, score);
            const coords = decodeGeohash(geohash);
            const distance = haversineDistance(lat, lon, coords.lat, coords.lon);

            const matches = switch (search_type) {
                .byradius => distance <= radius_meters,
                .bybox => isInBox(coords.lat, coords.lon, lat, lon, width_meters, height_meters),
            };

            if (matches) {
                try results.append(allocator, .{
                    .member = member,
                    .distance = distance,
                    .geohash = geohash,
                    .coords = coords,
                });
            }
        }
    }

    // Sort and output (same as GEORADIUS)
    if (sort_asc or sort_desc) {
        const Context = struct {
            fn lessThan(_: void, a: GeoResult, b: GeoResult) bool {
                return a.distance < b.distance;
            }
            fn greaterThan(_: void, a: GeoResult, b: GeoResult) bool {
                return a.distance > b.distance;
            }
        };

        if (sort_asc) {
            std.mem.sort(GeoResult, results.items, {}, Context.lessThan);
        } else {
            std.mem.sort(GeoResult, results.items, {}, Context.greaterThan);
        }
    }

    const result_count = if (count_limit) |limit| @min(limit, results.items.len) else results.items.len;

    var buf = std.ArrayList(u8).empty;
    errdefer buf.deinit(allocator);

    try buf.print(allocator, "*{d}\r\n", .{result_count});

    for (results.items[0..result_count]) |result| {
        var field_count: usize = 1;
        if (with_dist) field_count += 1;
        if (with_hash) field_count += 1;
        if (with_coord) field_count += 1;

        if (field_count > 1) {
            try buf.print(allocator, "*{d}\r\n", .{field_count});
        }

        try buf.print(allocator, "${d}\r\n{s}\r\n", .{ result.member.len, result.member });

        if (with_dist) {
            var dist = result.distance;
            if (std.ascii.eqlIgnoreCase(unit_str, "km")) {
                dist /= 1000.0;
            } else if (std.ascii.eqlIgnoreCase(unit_str, "mi")) {
                dist /= 1609.34;
            } else if (std.ascii.eqlIgnoreCase(unit_str, "ft")) {
                dist /= 0.3048;
            }
            var dist_buf: [64]u8 = undefined;
            const dist_str = try std.fmt.bufPrint(&dist_buf, "{d:.4}", .{dist});
            if (protocol_version == .RESP3) {
                try buf.print(allocator, ",{s}\r\n", .{dist_str});
            } else {
                try buf.print(allocator, "${d}\r\n{s}\r\n", .{ dist_str.len, dist_str });
            }
        }

        if (with_hash) {
            try buf.print(allocator, ":{d}\r\n", .{result.geohash});
        }

        if (with_coord) {
            try buf.appendSlice(allocator, "*2\r\n");
            var lon_buf: [64]u8 = undefined;
            const lon_str_result = try std.fmt.bufPrint(&lon_buf, "{d:.6}", .{result.coords.lon});
            var lat_buf: [64]u8 = undefined;
            const lat_str_result = try std.fmt.bufPrint(&lat_buf, "{d:.6}", .{result.coords.lat});
            if (protocol_version == .RESP3) {
                try buf.print(allocator, ",{s}\r\n,{s}\r\n", .{ lon_str_result, lat_str_result });
            } else {
                try buf.print(allocator, "${d}\r\n{s}\r\n${d}\r\n{s}\r\n", .{ lon_str_result.len, lon_str_result, lat_str_result.len, lat_str_result });
            }
        }
    }

    return buf.toOwnedSlice(allocator);
}

/// GEOSEARCHSTORE destination source <FROMMEMBER member | FROMLONLAT lon lat>
///   <BYRADIUS radius <M|KM|FT|MI> | BYBOX width height <M|KM|FT|MI>>
///   [ASC|DESC] [COUNT count [ANY]] [STOREDIST]
pub fn cmdGeosearchstore(allocator: std.mem.Allocator, storage: *Storage, args: []const RespValue, ps: *PubSub, db_index: u32) ![]const u8 {
    var w = Writer.init(allocator);

    if (args.len < 6) {
        return w.writeError("ERR wrong number of arguments for 'geosearchstore' command");
    }

    // Parse destination and source keys
    const dest_key = switch (args[1]) {
        .bulk_string => |s| s,
        else => return w.writeError("ERR invalid destination key"),
    };
    const key = switch (args[2]) {
        .bulk_string => |s| s,
        else => return w.writeError("ERR invalid source key"),
    };

    var idx: usize = 3;

    // Parse FROM clause (FROMMEMBER or FROMLONLAT)
    if (idx >= args.len) {
        return w.writeError("ERR syntax error");
    }
    const from_clause = switch (args[idx]) {
        .bulk_string => |s| s,
        else => return w.writeError("ERR syntax error"),
    };
    const from_upper = try std.ascii.allocUpperString(allocator, from_clause);
    defer allocator.free(from_upper);

    var lat: f64 = 0;
    var lon: f64 = 0;

    if (std.mem.eql(u8, from_upper, "FROMMEMBER")) {
        if (idx + 1 >= args.len) {
            return w.writeError("ERR syntax error");
        }
        const member = switch (args[idx + 1]) {
            .bulk_string => |s| s,
            else => return w.writeError("ERR invalid member"),
        };
        const score = storage.zscore(key, member) orelse {
            // FROMMEMBER not found - return 0 and don't modify destination
            var buf = std.ArrayList(u8).empty;
            defer buf.deinit(allocator);
            try buf.appendSlice(allocator, ":0\r\n");
            return buf.toOwnedSlice(allocator);
        };
        const geohash: u64 = std.math.lossyCast(u64, score);
        const coords = decodeGeohash(geohash);
        lat = coords.lat;
        lon = coords.lon;
        idx += 2;
    } else if (std.mem.eql(u8, from_upper, "FROMLONLAT")) {
        if (idx + 2 >= args.len) {
            return w.writeError("ERR syntax error");
        }
        const lon_str = switch (args[idx + 1]) {
            .bulk_string => |s| s,
            else => return w.writeError("ERR invalid longitude"),
        };
        const lat_str = switch (args[idx + 2]) {
            .bulk_string => |s| s,
            else => return w.writeError("ERR invalid latitude"),
        };
        lon = numbers.parseFloat(f64, lon_str) catch {
            return w.writeError("ERR invalid longitude");
        };
        lat = numbers.parseFloat(f64, lat_str) catch {
            return w.writeError("ERR invalid latitude");
        };
        idx += 3;
    } else {
        return w.writeError("ERR syntax error");
    }

    // Parse BY clause (BYRADIUS or BYBOX)
    if (idx >= args.len) {
        return w.writeError("ERR syntax error");
    }
    const by_clause = switch (args[idx]) {
        .bulk_string => |s| s,
        else => return w.writeError("ERR syntax error"),
    };
    const by_upper = try std.ascii.allocUpperString(allocator, by_clause);
    defer allocator.free(by_upper);

    const SearchType = enum { byradius, bybox };
    var search_type: SearchType = undefined;
    var radius_meters: f64 = 0;
    var width_meters: f64 = 0;
    var height_meters: f64 = 0;
    var unit_str: []const u8 = "";

    if (std.mem.eql(u8, by_upper, "BYRADIUS")) {
        search_type = .byradius;

        if (idx + 2 >= args.len) {
            return w.writeError("ERR syntax error");
        }

        const radius_str = switch (args[idx + 1]) {
            .bulk_string => |s| s,
            else => return w.writeError("ERR invalid radius"),
        };
        unit_str = switch (args[idx + 2]) {
            .bulk_string => |s| s,
            else => return w.writeError("ERR invalid unit"),
        };

        const radius = numbers.parseFloat(f64, radius_str) catch {
            return w.writeError("ERR invalid radius");
        };
        idx += 3;

        // Convert radius to meters (case-insensitive per Redis spec)
        if (std.ascii.eqlIgnoreCase(unit_str, "m")) {
            radius_meters = radius;
        } else if (std.ascii.eqlIgnoreCase(unit_str, "km")) {
            radius_meters = radius * 1000.0;
        } else if (std.ascii.eqlIgnoreCase(unit_str, "mi")) {
            radius_meters = radius * 1609.34;
        } else if (std.ascii.eqlIgnoreCase(unit_str, "ft")) {
            radius_meters = radius * 0.3048;
        } else {
            return w.writeError("ERR unsupported unit provided. please use M, KM, FT, MI");
        }
    } else if (std.mem.eql(u8, by_upper, "BYBOX")) {
        search_type = .bybox;

        if (idx + 3 >= args.len) {
            return w.writeError("ERR syntax error");
        }

        const width_str = switch (args[idx + 1]) {
            .bulk_string => |s| s,
            else => return w.writeError("ERR invalid width"),
        };
        const height_str = switch (args[idx + 2]) {
            .bulk_string => |s| s,
            else => return w.writeError("ERR invalid height"),
        };
        unit_str = switch (args[idx + 3]) {
            .bulk_string => |s| s,
            else => return w.writeError("ERR invalid unit"),
        };

        const width = numbers.parseFloat(f64, width_str) catch {
            return w.writeError("ERR invalid width");
        };
        const height = numbers.parseFloat(f64, height_str) catch {
            return w.writeError("ERR invalid height");
        };
        idx += 4;

        // Convert dimensions to meters (case-insensitive per Redis spec)
        if (std.ascii.eqlIgnoreCase(unit_str, "m")) {
            width_meters = width;
            height_meters = height;
        } else if (std.ascii.eqlIgnoreCase(unit_str, "km")) {
            width_meters = width * 1000.0;
            height_meters = height * 1000.0;
        } else if (std.ascii.eqlIgnoreCase(unit_str, "mi")) {
            width_meters = width * 1609.34;
            height_meters = height * 1609.34;
        } else if (std.ascii.eqlIgnoreCase(unit_str, "ft")) {
            width_meters = width * 0.3048;
            height_meters = height * 0.3048;
        } else {
            return w.writeError("ERR unsupported unit provided. please use M, KM, FT, MI");
        }
    } else {
        return w.writeError("ERR syntax error");
    }

    // Parse options
    var count_limit: ?usize = null;
    var sort_asc = false;
    var sort_desc = false;
    var store_dist = false;

    while (idx < args.len) {
        const arg_str = switch (args[idx]) {
            .bulk_string => |s| s,
            else => return w.writeError("ERR syntax error"),
        };
        const arg_upper = try std.ascii.allocUpperString(allocator, arg_str);
        defer allocator.free(arg_upper);

        if (std.mem.eql(u8, arg_upper, "COUNT")) {
            if (idx + 1 >= args.len) {
                return w.writeError("ERR syntax error");
            }
            const count_str = switch (args[idx + 1]) {
                .bulk_string => |s| s,
                else => return w.writeError("ERR invalid count"),
            };
            count_limit = numbers.parseCount(count_str) catch {
                return w.writeError("ERR invalid count");
            };
            idx += 2;
            // Skip ANY flag if present
            if (idx < args.len) {
                const next_arg = switch (args[idx]) {
                    .bulk_string => |s| s,
                    else => continue,
                };
                const next_upper = try std.ascii.allocUpperString(allocator, next_arg);
                defer allocator.free(next_upper);
                if (std.mem.eql(u8, next_upper, "ANY")) {
                    idx += 1;
                }
            }
        } else if (std.mem.eql(u8, arg_upper, "ASC")) {
            sort_asc = true;
            idx += 1;
        } else if (std.mem.eql(u8, arg_upper, "DESC")) {
            sort_desc = true;
            idx += 1;
        } else if (std.mem.eql(u8, arg_upper, "STOREDIST")) {
            store_dist = true;
            idx += 1;
        } else {
            return w.writeError("ERR syntax error");
        }
    }

    // Get all members from source key
    const all_members = try storage.zrange(allocator, key, 0, -1, false) orelse {
        // Source key doesn't exist - return 0
        var buf = std.ArrayList(u8).empty;
        defer buf.deinit(allocator);
        try buf.appendSlice(allocator, ":0\r\n");
        return buf.toOwnedSlice(allocator);
    };
    defer allocator.free(all_members);

    // Filter members
    var results = std.ArrayList(GeoResult).empty;
    defer results.deinit(allocator);

    for (all_members) |member| {
        if (storage.zscore(key, member)) |score| {
            const geohash: u64 = std.math.lossyCast(u64, score);
            const coords = decodeGeohash(geohash);
            const distance = haversineDistance(lat, lon, coords.lat, coords.lon);

            const matches = switch (search_type) {
                .byradius => distance <= radius_meters,
                .bybox => isInBox(coords.lat, coords.lon, lat, lon, width_meters, height_meters),
            };

            if (matches) {
                try results.append(allocator, .{
                    .member = member,
                    .distance = distance,
                    .geohash = geohash,
                    .coords = coords,
                });
            }
        }
    }

    // Sort if requested
    if (sort_asc or sort_desc) {
        const Context = struct {
            fn lessThan(_: void, a: GeoResult, b: GeoResult) bool {
                return a.distance < b.distance;
            }
            fn greaterThan(_: void, a: GeoResult, b: GeoResult) bool {
                return a.distance > b.distance;
            }
        };

        if (sort_asc) {
            std.mem.sort(GeoResult, results.items, {}, Context.lessThan);
        } else {
            std.mem.sort(GeoResult, results.items, {}, Context.greaterThan);
        }
    }

    // Apply count limit
    const result_count = if (count_limit) |limit| @min(limit, results.items.len) else results.items.len;

    // Store results in destination key
    if (result_count == 0) {
        // Empty result set - delete destination if it exists
        _ = storage.del(&[_][]const u8{dest_key});
        var buf = std.ArrayList(u8).empty;
        defer buf.deinit(allocator);
        try buf.appendSlice(allocator, ":0\r\n");
        return buf.toOwnedSlice(allocator);
    }

    // Prepare members and scores for zadd
    var members = std.ArrayList([]const u8).empty;
    defer members.deinit(allocator);
    var scores = std.ArrayList(f64).empty;
    defer scores.deinit(allocator);

    for (results.items[0..result_count]) |result| {
        const member_copy = try allocator.dupe(u8, result.member);
        try members.append(allocator, member_copy);

        const score: f64 = if (store_dist) blk: {
            // Store distance in specified unit (case-insensitive per Redis spec)
            var dist = result.distance;
            if (std.ascii.eqlIgnoreCase(unit_str, "km")) {
                dist /= 1000.0;
            } else if (std.ascii.eqlIgnoreCase(unit_str, "mi")) {
                dist /= 1609.34;
            } else if (std.ascii.eqlIgnoreCase(unit_str, "ft")) {
                dist /= 0.3048;
            }
            break :blk dist;
        } else blk: {
            // Store geohash
            break :blk @floatFromInt(result.geohash);
        };
        try scores.append(allocator, score);
    }

    // Clear destination key first (GEOSEARCHSTORE overwrites)
    _ = storage.del(&[_][]const u8{dest_key});

    // Store results
    const added = try storage.zadd(dest_key, scores.items, members.items, 0, null);
    _ = added; // We return the count, not added count

    // Notify for geosearchstore command (only when results > 0)
    if (result_count > 0) {
        notifyZsetEvent(allocator, storage, ps, db_index, dest_key, "geosearchstore");
    }

    // Free member copies (zadd duplicates them internally)
    for (members.items) |member| {
        allocator.free(member);
    }

    var buf = std.ArrayList(u8).empty;
    defer buf.deinit(allocator);
    try buf.print(allocator, ":{d}\r\n", .{result_count});
    return buf.toOwnedSlice(allocator);
}

// Unit tests
test "geohash encoding and decoding" {
    const testing = std.testing;

    // Test San Francisco coordinates
    const lat: f64 = 37.7749;
    const lon: f64 = -122.4194;

    const hash = try encodeGeohash(lat, lon);
    const decoded = decodeGeohash(hash);

    // Should be within ~1 meter precision
    try testing.expect(@abs(decoded.lat - lat) < 0.0001);
    try testing.expect(@abs(decoded.lon - lon) < 0.0001);
}

test "haversine distance calculation" {
    const testing = std.testing;

    // Distance from San Francisco to Los Angeles
    const sf_lat = 37.7749;
    const sf_lon = -122.4194;
    const la_lat = 34.0522;
    const la_lon = -118.2437;

    const distance = haversineDistance(sf_lat, sf_lon, la_lat, la_lon);

    // Should be approximately 559 km (559000 meters)
    try testing.expect(distance > 550000.0 and distance < 570000.0);
}

test "geohash base32 encoding" {
    const testing = std.testing;

    var buf: [32]u8 = undefined;
    const hash: u64 = 3471157880845414; // Example geohash
    const encoded = try encodeGeohashBase32(hash, &buf);

    try testing.expect(encoded.len == 11);
}

test "GEORADIUSBYMEMBER command" {
    const testing = std.testing;

    var storage = Storage.init(testing.allocator, std.testing.io);
    defer storage.deinit();

    // Add San Francisco and Los Angeles
    const sf_lat = 37.7749;
    const sf_lon = -122.4194;
    const la_lat = 34.0522;
    const la_lon = -118.2437;

    const sf_hash = try encodeGeohash(sf_lat, sf_lon);
    const la_hash = try encodeGeohash(la_lat, la_lon);

    _ = try storage.zadd("cities", &[_]f64{ @floatFromInt(sf_hash), @floatFromInt(la_hash) }, &[_][]const u8{ "San Francisco", "Los Angeles" }, 0, null);

    // Query within 600km of San Francisco
    const args = [_]RespValue{
        .{ .bulk_string = "GEORADIUSBYMEMBER" },
        .{ .bulk_string = "cities" },
        .{ .bulk_string = "San Francisco" },
        .{ .bulk_string = "600" },
        .{ .bulk_string = "km" },
    };

    const result = try cmdGeoradiusbymember(testing.allocator, &storage, &args, null, 0, .RESP2);
    defer testing.allocator.free(result);

    // Should return both cities (SF is 0km, LA is ~559km)
    try testing.expect(std.mem.find(u8, result, "San Francisco") != null);
    try testing.expect(std.mem.find(u8, result, "Los Angeles") != null);
}

test "GEORADIUSBYMEMBER_RO command" {
    const testing = std.testing;

    var storage = Storage.init(testing.allocator, std.testing.io);
    defer storage.deinit();

    // Add San Francisco
    const sf_lat = 37.7749;
    const sf_lon = -122.4194;
    const sf_hash = try encodeGeohash(sf_lat, sf_lon);

    _ = try storage.zadd("cities", &[_]f64{@floatFromInt(sf_hash)}, &[_][]const u8{"San Francisco"}, 0, null);

    // Query with _RO variant
    const args = [_]RespValue{
        .{ .bulk_string = "GEORADIUSBYMEMBER_RO" },
        .{ .bulk_string = "cities" },
        .{ .bulk_string = "San Francisco" },
        .{ .bulk_string = "100" },
        .{ .bulk_string = "km" },
    };

    const result = try cmdGeoradiusbymemberRo(testing.allocator, &storage, &args, .RESP2);
    defer testing.allocator.free(result);

    // Should return San Francisco
    try testing.expect(std.mem.find(u8, result, "San Francisco") != null);
}

test "GEORADIUS_RO command" {
    const testing = std.testing;

    var storage = Storage.init(testing.allocator, std.testing.io);
    defer storage.deinit();

    // Add San Francisco
    const sf_lat = 37.7749;
    const sf_lon = -122.4194;
    const sf_hash = try encodeGeohash(sf_lat, sf_lon);

    _ = try storage.zadd("cities", &[_]f64{@floatFromInt(sf_hash)}, &[_][]const u8{"San Francisco"}, 0, null);

    // Query with _RO variant
    const args = [_]RespValue{
        .{ .bulk_string = "GEORADIUS_RO" },
        .{ .bulk_string = "cities" },
        .{ .bulk_string = "-122.4194" }, // SF longitude
        .{ .bulk_string = "37.7749" }, // SF latitude
        .{ .bulk_string = "100" },
        .{ .bulk_string = "km" },
    };

    const result = try cmdGeoradiusRo(testing.allocator, &storage, &args, .RESP2);
    defer testing.allocator.free(result);

    // Should return San Francisco
    try testing.expect(std.mem.find(u8, result, "San Francisco") != null);
}

test "GEOADD basic - single member" {
    const testing = std.testing;
    var storage = Storage.init(testing.allocator, std.testing.io);
    defer storage.deinit();

    const args = [_]RespValue{
        .{ .bulk_string = "GEOADD" },
        .{ .bulk_string = "mygeo" },
        .{ .bulk_string = "13.361389" },
        .{ .bulk_string = "38.115556" },
        .{ .bulk_string = "Palermo" },
    };
    const result = try cmdGeoadd(testing.allocator, &storage, &args);
    defer testing.allocator.free(result);
    try testing.expectEqualStrings(":1\r\n", result);
}

test "GEOADD basic - multiple members" {
    const testing = std.testing;
    var storage = Storage.init(testing.allocator, std.testing.io);
    defer storage.deinit();

    const args = [_]RespValue{
        .{ .bulk_string = "GEOADD" },
        .{ .bulk_string = "mygeo" },
        .{ .bulk_string = "13.361389" },
        .{ .bulk_string = "38.115556" },
        .{ .bulk_string = "Palermo" },
        .{ .bulk_string = "15.087269" },
        .{ .bulk_string = "37.502669" },
        .{ .bulk_string = "Catania" },
    };
    const result = try cmdGeoadd(testing.allocator, &storage, &args);
    defer testing.allocator.free(result);
    try testing.expectEqualStrings(":2\r\n", result);
}

test "GEOADD with NX flag - skip existing" {
    const testing = std.testing;
    var storage = Storage.init(testing.allocator, std.testing.io);
    defer storage.deinit();

    // Add initial member
    const args1 = [_]RespValue{
        .{ .bulk_string = "GEOADD" },
        .{ .bulk_string = "mygeo" },
        .{ .bulk_string = "13.361389" },
        .{ .bulk_string = "38.115556" },
        .{ .bulk_string = "Palermo" },
    };
    const r1 = try cmdGeoadd(testing.allocator, &storage, &args1);
    defer testing.allocator.free(r1);
    try testing.expectEqualStrings(":1\r\n", r1);

    // Try to update with NX - should skip (returns 0)
    const args2 = [_]RespValue{
        .{ .bulk_string = "GEOADD" },
        .{ .bulk_string = "mygeo" },
        .{ .bulk_string = "NX" },
        .{ .bulk_string = "15.0" },
        .{ .bulk_string = "39.0" },
        .{ .bulk_string = "Palermo" },
    };
    const r2 = try cmdGeoadd(testing.allocator, &storage, &args2);
    defer testing.allocator.free(r2);
    try testing.expectEqualStrings(":0\r\n", r2);
}

test "GEOADD with XX flag - only update existing" {
    const testing = std.testing;
    var storage = Storage.init(testing.allocator, std.testing.io);
    defer storage.deinit();

    // Try to add new member with XX - should skip (returns 0)
    const args1 = [_]RespValue{
        .{ .bulk_string = "GEOADD" },
        .{ .bulk_string = "mygeo" },
        .{ .bulk_string = "XX" },
        .{ .bulk_string = "13.361389" },
        .{ .bulk_string = "38.115556" },
        .{ .bulk_string = "Palermo" },
    };
    const r1 = try cmdGeoadd(testing.allocator, &storage, &args1);
    defer testing.allocator.free(r1);
    try testing.expectEqualStrings(":0\r\n", r1);
}

test "GEOADD with CH flag - return changed count" {
    const testing = std.testing;
    var storage = Storage.init(testing.allocator, std.testing.io);
    defer storage.deinit();

    // Add initial member
    const args1 = [_]RespValue{
        .{ .bulk_string = "GEOADD" },
        .{ .bulk_string = "mygeo" },
        .{ .bulk_string = "13.361389" },
        .{ .bulk_string = "38.115556" },
        .{ .bulk_string = "Palermo" },
    };
    const r1 = try cmdGeoadd(testing.allocator, &storage, &args1);
    defer testing.allocator.free(r1);
    try testing.expectEqualStrings(":1\r\n", r1);

    // Update with CH flag - should return 1 (changed)
    const args2 = [_]RespValue{
        .{ .bulk_string = "GEOADD" },
        .{ .bulk_string = "mygeo" },
        .{ .bulk_string = "CH" },
        .{ .bulk_string = "15.0" },
        .{ .bulk_string = "39.0" },
        .{ .bulk_string = "Palermo" },
    };
    const r2 = try cmdGeoadd(testing.allocator, &storage, &args2);
    defer testing.allocator.free(r2);
    try testing.expectEqualStrings(":1\r\n", r2);
}

test "GEOADD wrong arg count" {
    const testing = std.testing;
    var storage = Storage.init(testing.allocator, std.testing.io);
    defer storage.deinit();

    // Missing member - should return error
    const args = [_]RespValue{
        .{ .bulk_string = "GEOADD" },
        .{ .bulk_string = "mygeo" },
        .{ .bulk_string = "13.361389" },
        .{ .bulk_string = "38.115556" },
    };
    const result = try cmdGeoadd(testing.allocator, &storage, &args);
    defer testing.allocator.free(result);
    try testing.expect(std.mem.startsWith(u8, result, "-ERR"));
}

test "GEODIST - accepts uppercase unit KM" {
    const testing = std.testing;
    var storage = Storage.init(testing.allocator, std.testing.io);
    defer storage.deinit();

    // Add two members
    const add_args = [_]RespValue{
        .{ .bulk_string = "GEOADD" },
        .{ .bulk_string = "mygeo" },
        .{ .bulk_string = "13.361389" },
        .{ .bulk_string = "38.115556" },
        .{ .bulk_string = "Palermo" },
        .{ .bulk_string = "15.087269" },
        .{ .bulk_string = "37.502669" },
        .{ .bulk_string = "Catania" },
    };
    _ = try cmdGeoadd(testing.allocator, &storage, &add_args);

    // Test GEODIST with uppercase KM
    const dist_args = [_]RespValue{
        .{ .bulk_string = "GEODIST" },
        .{ .bulk_string = "mygeo" },
        .{ .bulk_string = "Palermo" },
        .{ .bulk_string = "Catania" },
        .{ .bulk_string = "KM" },
    };
    const result = try cmdGeodist(testing.allocator, &storage, &dist_args, .RESP2);
    defer testing.allocator.free(result);
    // Should return a bulk string with a numeric distance, not an error
    try testing.expect(std.mem.startsWith(u8, result, "$"));
    try testing.expect(!std.mem.startsWith(u8, result, "-ERR"));
}

test "GEODIST - accepts mixed case unit Km" {
    const testing = std.testing;
    var storage = Storage.init(testing.allocator, std.testing.io);
    defer storage.deinit();

    const add_args = [_]RespValue{
        .{ .bulk_string = "GEOADD" },
        .{ .bulk_string = "mygeo2" },
        .{ .bulk_string = "13.361389" },
        .{ .bulk_string = "38.115556" },
        .{ .bulk_string = "Palermo" },
        .{ .bulk_string = "15.087269" },
        .{ .bulk_string = "37.502669" },
        .{ .bulk_string = "Catania" },
    };
    _ = try cmdGeoadd(testing.allocator, &storage, &add_args);

    const dist_args = [_]RespValue{
        .{ .bulk_string = "GEODIST" },
        .{ .bulk_string = "mygeo2" },
        .{ .bulk_string = "Palermo" },
        .{ .bulk_string = "Catania" },
        .{ .bulk_string = "Km" },
    };
    const result = try cmdGeodist(testing.allocator, &storage, &dist_args, .RESP2);
    defer testing.allocator.free(result);
    try testing.expect(std.mem.startsWith(u8, result, "$"));
    try testing.expect(!std.mem.startsWith(u8, result, "-ERR"));
}

test "GEORADIUS - accepts uppercase unit KM" {
    const testing = std.testing;
    var storage = Storage.init(testing.allocator, std.testing.io);
    defer storage.deinit();

    const add_args = [_]RespValue{
        .{ .bulk_string = "GEOADD" },
        .{ .bulk_string = "mygeo3" },
        .{ .bulk_string = "13.361389" },
        .{ .bulk_string = "38.115556" },
        .{ .bulk_string = "Palermo" },
    };
    _ = try cmdGeoadd(testing.allocator, &storage, &add_args);

    const radius_args = [_]RespValue{
        .{ .bulk_string = "GEORADIUS" },
        .{ .bulk_string = "mygeo3" },
        .{ .bulk_string = "15.0" },
        .{ .bulk_string = "37.0" },
        .{ .bulk_string = "300" },
        .{ .bulk_string = "KM" },
    };
    const result = try cmdGeoradius(testing.allocator, &storage, &radius_args, null, 0, .RESP2);
    defer testing.allocator.free(result);
    // Should return an array, not an error
    try testing.expect(!std.mem.startsWith(u8, result, "-ERR"));
}

test "GEOSEARCH - accepts uppercase unit KM" {
    const testing = std.testing;
    var storage = Storage.init(testing.allocator, std.testing.io);
    defer storage.deinit();

    const add_args = [_]RespValue{
        .{ .bulk_string = "GEOADD" },
        .{ .bulk_string = "mygeo4" },
        .{ .bulk_string = "13.361389" },
        .{ .bulk_string = "38.115556" },
        .{ .bulk_string = "Palermo" },
    };
    _ = try cmdGeoadd(testing.allocator, &storage, &add_args);

    const search_args = [_]RespValue{
        .{ .bulk_string = "GEOSEARCH" },
        .{ .bulk_string = "mygeo4" },
        .{ .bulk_string = "FROMLONLAT" },
        .{ .bulk_string = "15.0" },
        .{ .bulk_string = "37.0" },
        .{ .bulk_string = "BYRADIUS" },
        .{ .bulk_string = "300" },
        .{ .bulk_string = "KM" },
        .{ .bulk_string = "ASC" },
    };
    const result = try cmdGeosearch(testing.allocator, &storage, &search_args, .RESP2);
    defer testing.allocator.free(result);
    try testing.expect(!std.mem.startsWith(u8, result, "-ERR"));
}

test "GEORADIUS STORE - stores results in destination sorted set" {
    const testing = std.testing;
    var storage = Storage.init(testing.allocator, std.testing.io);
    defer storage.deinit();

    // Add two cities
    const palermo_hash = try encodeGeohash(38.115556, 13.361389);
    const catania_hash = try encodeGeohash(37.502669, 15.087269);
    _ = try storage.zadd("sicily", &[_]f64{ @floatFromInt(palermo_hash), @floatFromInt(catania_hash) }, &[_][]const u8{ "Palermo", "Catania" }, 0, null);

    // GEORADIUS with STORE
    var pubsub = try @import("../storage/pubsub.zig").PubSub.init(testing.allocator);
    defer pubsub.deinit();

    const args = [_]RespValue{
        .{ .bulk_string = "GEORADIUS" },
        .{ .bulk_string = "sicily" },
        .{ .bulk_string = "15" },
        .{ .bulk_string = "37" },
        .{ .bulk_string = "200" },
        .{ .bulk_string = "km" },
        .{ .bulk_string = "STORE" },
        .{ .bulk_string = "destination" },
    };
    const result = try cmdGeoradius(testing.allocator, &storage, &args, &pubsub, 0, .RESP2);
    defer testing.allocator.free(result);
    // Returns count of stored elements as integer
    try testing.expectEqualStrings(":2\r\n", result);

    // Verify destination key exists and has 2 members
    const dest_card = storage.zcard("destination") orelse 0;
    try testing.expectEqual(@as(usize, 2), dest_card);
}

test "GEORADIUS STOREDIST - stores distance as score in destination" {
    const testing = std.testing;
    var storage = Storage.init(testing.allocator, std.testing.io);
    defer storage.deinit();

    const palermo_hash = try encodeGeohash(38.115556, 13.361389);
    const catania_hash = try encodeGeohash(37.502669, 15.087269);
    _ = try storage.zadd("sicily2", &[_]f64{ @floatFromInt(palermo_hash), @floatFromInt(catania_hash) }, &[_][]const u8{ "Palermo", "Catania" }, 0, null);

    var pubsub = try @import("../storage/pubsub.zig").PubSub.init(testing.allocator);
    defer pubsub.deinit();

    const args = [_]RespValue{
        .{ .bulk_string = "GEORADIUS" },
        .{ .bulk_string = "sicily2" },
        .{ .bulk_string = "15" },
        .{ .bulk_string = "37" },
        .{ .bulk_string = "200" },
        .{ .bulk_string = "km" },
        .{ .bulk_string = "STOREDIST" },
        .{ .bulk_string = "dists" },
    };
    const result = try cmdGeoradius(testing.allocator, &storage, &args, &pubsub, 0, .RESP2);
    defer testing.allocator.free(result);
    try testing.expectEqualStrings(":2\r\n", result);

    // Verify destination key exists
    const dest_card = storage.zcard("dists") orelse 0;
    try testing.expectEqual(@as(usize, 2), dest_card);
}

test "GEORADIUS_RO rejects STORE option with syntax error" {
    const testing = std.testing;
    var storage = Storage.init(testing.allocator, std.testing.io);
    defer storage.deinit();

    const hash = try encodeGeohash(38.115556, 13.361389);
    _ = try storage.zadd("geo_ro_test", &[_]f64{@floatFromInt(hash)}, &[_][]const u8{"Palermo"}, 0, null);

    const args = [_]RespValue{
        .{ .bulk_string = "GEORADIUS_RO" },
        .{ .bulk_string = "geo_ro_test" },
        .{ .bulk_string = "15" },
        .{ .bulk_string = "37" },
        .{ .bulk_string = "200" },
        .{ .bulk_string = "km" },
        .{ .bulk_string = "STORE" },
        .{ .bulk_string = "dest" },
    };
    const result = try cmdGeoradiusRo(testing.allocator, &storage, &args, .RESP2);
    defer testing.allocator.free(result);
    // _RO variant should reject STORE
    try testing.expect(std.mem.startsWith(u8, result, "-ERR syntax error"));
}

test "GEORADIUS COUNT ANY - returns up to count results without full sort" {
    const testing = std.testing;
    var storage = Storage.init(testing.allocator, std.testing.io);
    defer storage.deinit();

    const palermo_hash = try encodeGeohash(38.115556, 13.361389);
    const catania_hash = try encodeGeohash(37.502669, 15.087269);
    _ = try storage.zadd("sicily3", &[_]f64{ @floatFromInt(palermo_hash), @floatFromInt(catania_hash) }, &[_][]const u8{ "Palermo", "Catania" }, 0, null);

    const args = [_]RespValue{
        .{ .bulk_string = "GEORADIUS" },
        .{ .bulk_string = "sicily3" },
        .{ .bulk_string = "15" },
        .{ .bulk_string = "37" },
        .{ .bulk_string = "200" },
        .{ .bulk_string = "km" },
        .{ .bulk_string = "COUNT" },
        .{ .bulk_string = "1" },
        .{ .bulk_string = "ANY" },
    };
    const result = try cmdGeoradius(testing.allocator, &storage, &args, null, 0, .RESP2);
    defer testing.allocator.free(result);
    // Should return exactly 1 result
    try testing.expect(!std.mem.startsWith(u8, result, "-ERR"));
    try testing.expectEqualStrings("*1\r\n", result[0..4]);
}

test "GEORADIUSBYMEMBER STORE - stores results in destination sorted set" {
    const testing = std.testing;
    var storage = Storage.init(testing.allocator, std.testing.io);
    defer storage.deinit();

    const sf_hash = try encodeGeohash(37.7749, -122.4194);
    const la_hash = try encodeGeohash(34.0522, -118.2437);
    _ = try storage.zadd("cities", &[_]f64{ @floatFromInt(sf_hash), @floatFromInt(la_hash) }, &[_][]const u8{ "San Francisco", "Los Angeles" }, 0, null);

    var pubsub = try @import("../storage/pubsub.zig").PubSub.init(testing.allocator);
    defer pubsub.deinit();

    const args = [_]RespValue{
        .{ .bulk_string = "GEORADIUSBYMEMBER" },
        .{ .bulk_string = "cities" },
        .{ .bulk_string = "San Francisco" },
        .{ .bulk_string = "1000" },
        .{ .bulk_string = "km" },
        .{ .bulk_string = "STORE" },
        .{ .bulk_string = "nearby" },
    };
    const result = try cmdGeoradiusbymember(testing.allocator, &storage, &args, &pubsub, 0, .RESP2);
    defer testing.allocator.free(result);
    try testing.expectEqualStrings(":2\r\n", result);

    const dest_card = storage.zcard("nearby") orelse 0;
    try testing.expectEqual(@as(usize, 2), dest_card);
}

test "GEORADIUSBYMEMBER_RO rejects STORE option with syntax error" {
    const testing = std.testing;
    var storage = Storage.init(testing.allocator, std.testing.io);
    defer storage.deinit();

    const hash = try encodeGeohash(37.7749, -122.4194);
    _ = try storage.zadd("cities_ro", &[_]f64{@floatFromInt(hash)}, &[_][]const u8{"San Francisco"}, 0, null);

    const args = [_]RespValue{
        .{ .bulk_string = "GEORADIUSBYMEMBER_RO" },
        .{ .bulk_string = "cities_ro" },
        .{ .bulk_string = "San Francisco" },
        .{ .bulk_string = "100" },
        .{ .bulk_string = "km" },
        .{ .bulk_string = "STORE" },
        .{ .bulk_string = "dest" },
    };
    const result = try cmdGeoradiusbymemberRo(testing.allocator, &storage, &args, .RESP2);
    defer testing.allocator.free(result);
    try testing.expect(std.mem.startsWith(u8, result, "-ERR syntax error"));
}
