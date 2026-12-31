//! Types that versions up to 0.3.0 had, and this one has not. A server that finds a value of one
//! in its data does not start and changes nothing, because its next snapshot would be without it.

const std = @import("std");

/// What a type was called. The byte stood for it where `value_codec.TypeByte` stands for those that
/// are still there.
pub fn nameOf(type_byte: u8) ?[]const u8 {
    return switch (type_byte) {
        0xF7 => "vector set",
        0xF8 => "t-digest",
        0xF9 => "top-k",
        0xFA => "count-min sketch",
        0xFB => "cuckoo filter",
        0xFC => "Bloom filter",
        0xFD => "time series",
        else => null,
    };
}

/// Whether the log of an older version can have a command of that name, for one of the types.
pub fn hasCommand(name: []const u8) bool {
    for ([_][]const u8{ "TS.", "BF.", "CF.", "CMS.", "TOPK.", "TDIGEST." }) |prefix| {
        if (std.ascii.startsWithIgnoreCase(name, prefix)) return true;
    }
    for ([_][]const u8{ "VADD", "VREM", "VSETATTR" }) |removed| {
        if (std.ascii.eqlIgnoreCase(name, removed)) return true;
    }
    return false;
}

/// What a client hears that wants to RESTORE such a value.
pub const refusal = "ERR The value has a type that was removed after version 0.3.0";

const advice = "Nothing has been changed. Start version 0.3.0 with this data, delete what has " ++
    "a type that this version does not know, run BGREWRITEAOF there, and come back";

/// Values of such types in one snapshot.
pub const Found = struct {
    count: usize = 0,
    first_type: []const u8 = "",
    first_key: []const u8 = "",
    first_database: usize = 0,

    /// `key` has to live as long as this.
    pub fn add(self: *Found, database: usize, type_name: []const u8, key: []const u8) void {
        self.count += 1;
        if (self.count > 1) return;
        self.first_type = type_name;
        self.first_key = key;
        self.first_database = database;
    }

    pub fn refuse(self: *const Found) error{RemovedType}!void {
        if (self.count == 0) return;
        std.log.err("{d} keys have a type that was removed after version 0.3.0. The first one, " ++
            "'{f}' in database {d}, is a {s}. {s}", .{
            self.count,          std.ascii.hexEscape(self.first_key, .lower),
            self.first_database, self.first_type,
            advice,
        });
        return error.RemovedType;
    }
};

/// The log has a command for such a value, and nothing says that the key is gone by its end.
pub fn refuseCommand(name: []const u8, key: []const u8) error{RemovedType} {
    std.log.err("The log has {s} for the key '{f}', whose type was removed after version 0.3.0. " ++
        "{s}", .{ name, std.ascii.hexEscape(key, .lower), advice });
    return error.RemovedType;
}
