//! Checksums of files. Those of the standard library take the bytes one by one, and these eight at
//! a time, in a third of the time.

const std = @import("std");

/// At the end of the files and dumps of Redis.
pub const Crc64 = Crc(u64, 0xad93d23594c935a9, 0);

/// At the end of our own snapshots.
pub const Crc32 = Crc(u32, 0x04c11db7, 0xffffffff);

/// It begins with `ends`, and turns those bits around at the end.
fn Crc(comptime Word: type, comptime polynomial: Word, comptime ends: Word) type {
    return struct {
        word: Word = ends,

        const Self = @This();

        /// What a byte does to the checksum if so many others come behind it.
        const tables: [8][256]Word = tables: {
            @setEvalBranchQuota(20_000);
            var all: [8][256]Word = undefined;
            for (&all[0], 0..) |*entry, byte| {
                entry.* = byte;
                for (0..8) |_| {
                    const has_bit = entry.* & 1 == 1;
                    entry.* = (entry.* >> 1) ^ if (has_bit) @bitReverse(polynomial) else 0;
                }
            }
            for (1..8) |behind| for (&all[behind], all[behind - 1]) |*entry, before| {
                entry.* = (before >> 8) ^ all[0][@as(u8, @truncate(before))];
            };
            break :tables all;
        };

        pub fn init() Self {
            return .{};
        }

        pub fn update(self: *Self, bytes: []const u8) void {
            var rest = bytes;
            while (rest.len >= 8) : (rest = rest[8..]) {
                const eight = self.word ^ std.mem.readInt(u64, rest[0..8], .little);
                self.word = 0;
                inline for (0..8) |place| {
                    self.word ^= tables[7 - place][@as(u8, @truncate(eight >> (8 * place)))];
                }
            }
            for (rest) |byte| {
                self.word = (self.word >> 8) ^ tables[0][@as(u8, @truncate(self.word)) ^ byte];
            }
        }

        pub fn final(self: Self) Word {
            return self.word ^ ends;
        }

        pub fn hash(bytes: []const u8) Word {
            var self: Self = .init();
            self.update(bytes);
            return self.final();
        }
    };
}

const testing = std.testing;

test "the same as byte by byte, in one piece and in two" {
    var source: std.Random.DefaultPrng = .init(testing.random_seed);
    const random = source.random();
    var bytes: [300]u8 = undefined;
    random.bytes(&bytes);
    inline for (.{
        .{ Crc64, std.hash.crc.@"CRC-64/REDIS", 0xe9c6d914c4b8d9ca },
        .{ Crc32, std.hash.Crc32, 0xcbf43926 },
    }) |case| {
        const Ours, const Theirs, const of_digits = case;
        try testing.expectEqual(of_digits, Ours.hash("123456789"));
        for (0..bytes.len + 1) |len| {
            try testing.expectEqual(Theirs.hash(bytes[0..len]), Ours.hash(bytes[0..len]));
            const middle = random.uintAtMost(usize, len);
            var in_two: Ours = .init();
            in_two.update(bytes[0..middle]);
            in_two.update(bytes[middle..len]);
            try testing.expectEqual(Theirs.hash(bytes[0..len]), in_two.final());
        }
    }
}
