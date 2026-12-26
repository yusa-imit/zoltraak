//! The commands for places on the earth, with what Redis answers. The numbers of the places are
//! others, and so are the last digits of what is calculated from them.

const std = @import("std");
const testing = std.testing;
const answers = @import("answers.zig");
const running_server = @import("running_server.zig");

const Running = running_server.Running;
const exchange = running_server.exchange;

const sicily = "GEOADD g 13.361389 38.115556 Palermo 15.087269 37.502669 Catania";

fn expectAnswers(cases: []const answers.Case) !void {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try answers.expect(client, cases);
}

test "a place is found where it was put" {
    try expectAnswers(&.{
        .{ sicily, "2" },
        .{ "ZSCORE g Palermo", "3476004292229755" },
        .{ "GEOPOS g Palermo none", "[[13.36138933897018433 38.11555668711662293] nil]" },
        .{ "GEOHASH g Palermo none Catania", "[sqc8b49rny0 nil sqdtr74hyu0]" },
        .{ "GEODIST g Palermo Catania", "166274.1264" },
        .{ "GEODIST g Palermo Catania km", "166.2741" },
        .{ "GEODIST g Palermo Catania MI", "103.3182" },
        .{ "GEODIST g Palermo Catania ft", "545518.7873" },
        .{ "GEODIST g Palermo none", "nil" },
        .{ "GEODIST none a b", "nil" },
        .{ "GEOPOS none a", "[nil]" },
        .{ "GEODIST g Palermo Catania yards", "ERR unsupported unit provided. please use" },
        .{ "GEOADD g CH 13.361389 38.115556 Palermo 1 1 Catania", "1" },
        .{ "GEOADD g NX 2 2 Catania 3 3 new", "1" },
        .{ "GEOADD g XX 2 2 Catania 3 3 other", "0" },
        .{ "GEOPOS g Catania other", "[[2.00000256299972534 2.0000012218952179] nil]" },
        .{ "GEOADD g NX XX 1 1 a", "ERR syntax error" },
    });
}

test "a place that is not on the map changes nothing" {
    const invalid = "ERR invalid longitude,latitude pair ";
    try expectAnswers(&.{
        .{ "GEOADD g 1 1 a 181 1 b", invalid ++ "181.000000,1.000000" },
        .{ "GEOADD g 1 1 a 1 -85.1 b", invalid ++ "1.000000,-85.100000" },
        .{ "GEOADD g 1 1 a x 1 b", "ERR value is not a valid float" },
        .{ "EXISTS g", "0" },
        .{ "GEOSEARCH g FROMLONLAT 1 86 BYRADIUS 1 km", invalid ++ "1.000000,86.000000" },
        .{ "SET s v", "OK" },
        .{ "GEOADD s 1 1 a", "WRONGTYPE Operation against a key holding the wrong kind of value" },
        .{ "GEOPOS s a", "WRONGTYPE Operation against a key holding the wrong kind of value" },
    });
}

test "a search finds what is inside" {
    try expectAnswers(&.{
        .{ sicily ++ " 12.758489 38.788135 edge1 17.241510 38.788135 edge2", "4" },
        .{ "GEOSEARCH g FROMLONLAT 15 37 BYRADIUS 200 km ASC", "[Catania Palermo]" },
        .{ "GEOSEARCH g FROMLONLAT 15 37 BYRADIUS 200 km DESC", "[Palermo Catania]" },
        .{ "GEOSEARCH g FROMLONLAT 15 37 BYRADIUS 200 km COUNT 1", "[Catania]" },
        .{
            "GEOSEARCH g FROMLONLAT 15 37 BYBOX 400 400 km ASC WITHDIST",
            "[[Catania 56.4413] [Palermo 190.4425] [edge2 279.7403] [edge1 279.7404]]",
        },
        .{
            "GEOSEARCH g FROMMEMBER Catania BYRADIUS 0 m WITHHASH WITHCOORD WITHDIST",
            "[[Catania 0.0000 3476216502357864 [15.08726745843887329 37.50266924500465393]]]",
        },
        .{ "GEORADIUS g 15 37 100 km", "[Catania]" },
        .{ "GEORADIUS_RO g 15 37 200 km COUNT 1 DESC", "[Palermo]" },
        .{ "GEORADIUSBYMEMBER g Palermo 200 km ASC", "[Palermo edge1 Catania]" },
        .{ "GEORADIUSBYMEMBER_RO g Palermo 1 m", "[Palermo]" },
        .{ "GEORADIUSBYMEMBER g none 1 m", "ERR could not decode requested zset member" },
        .{ "GEOSEARCH none FROMLONLAT 15 37 BYRADIUS 200 km", "[]" },
        .{ "GEOSEARCH g BYRADIUS 200 km ASC WITHDIST", "ERR exactly one of FROMMEMBER or FROMLONLAT" },
        .{ "GEOSEARCH g FROMLONLAT 15 37 ASC WITHDIST", "ERR exactly one of BYRADIUS and BYBOX" },
        .{ "GEOSEARCH g FROMLONLAT 15 37 BYRADIUS 1 km BYBOX 1 1 km", "ERR syntax error" },
        .{ "GEOSEARCH g FROMLONLAT 15 37 BYRADIUS -1 km", "ERR radius cannot be negative" },
        .{ "GEOSEARCH g FROMLONLAT 15 37 BYRADIUS 1 km COUNT 0", "ERR COUNT must be > 0" },
        .{ "GEOSEARCH g FROMLONLAT 15 37 BYRADIUS 1 km ANY", "ERR the ANY argument requires" },
        .{ "GEORADIUS_RO g 15 37 1 km STORE d", "ERR syntax error" },
        .{ "GEORADIUS g 15 37 1 km STORE d WITHDIST", "ERR STORE option in GEORADIUS is not" },
    });
}

test "a stored search takes the place of the destination" {
    try expectAnswers(&.{
        .{ sicily, "2" },
        .{ "ZADD d 1 old", "1" },
        .{ "GEOSEARCHSTORE d g FROMLONLAT 15 37 BYRADIUS 200 km", "2" },
        .{ "ZRANGE d 0 -1 WITHSCORES", "[Palermo 3476004292229755 Catania 3476216502357864]" },
        .{ "GEOSEARCHSTORE d g FROMLONLAT 15 37 BYRADIUS 200 km ASC COUNT 1 STOREDIST", "1" },
        .{ "ZRANGE d 0 -1 WITHSCORES", "[Catania 56.44134839569932]" },
        .{ "GEORADIUS g 15 37 200 km STORE d", "2" },
        .{ "GEORADIUSBYMEMBER g Palermo 1 km STOREDIST d", "1" },
        .{ "ZRANGE d 0 -1 WITHSCORES", "[Palermo 0]" },
        .{ "GEORADIUS g 15 37 1 km STORE d", "0" },
        .{ "EXISTS d", "0" },
        .{ "SET d old", "OK" },
        .{ "GEOSEARCHSTORE d none FROMLONLAT 15 37 BYRADIUS 200 km", "0" },
        .{ "EXISTS d", "0" },
    });
}

test "a search goes over the edge of the map in the east" {
    // Redis never finds the place at 180 degrees, because its number is outside of all ranges
    try expectAnswers(&.{
        .{ "GEOADD g 179.9 0 west -179.85 0 east 0 0 far 180 0 edge", "4" },
        .{ "GEOSEARCH g FROMLONLAT 179.96 0 BYRADIUS 50 km ASC", "[edge west east]" },
        .{ "GEOSEARCH g FROMLONLAT -179.95 0 BYRADIUS 50 km ASC", "[edge east west]" },
        .{ "GEOSEARCH g FROMLONLAT 180 0 BYBOX 50 50 km ASC", "[edge west east]" },
    });
}

test "a client that speaks RESP3 gets numbers" {
    var running: Running = undefined;
    try running.start();
    defer running.deinit();
    const client = try running.connect();
    defer client.close(testing.io);
    try running_server.speak_resp3(client);
    try exchange(client, "GEOADD g 0 0 a\r\n", ":1\r\n");
    const point = "*2\r\n,0.00000268220901489\r\n,0.00000134110450745\r\n";
    try exchange(client, "GEOPOS g a b\r\n", "*2\r\n" ++ point ++ "_\r\n");
    try exchange(client, "GEODIST g a a\r\n", "$6\r\n0.0000\r\n");
    const found = "*3\r\n$1\r\na\r\n$6\r\n0.3335\r\n" ++ point;
    const search = "GEOSEARCH g FROMLONLAT 0 0 BYRADIUS 1 m WITHDIST WITHCOORD\r\n";
    try exchange(client, search, "*1\r\n" ++ found);
}
