//! The patterns of KEYS, SCAN and others: `*` is any text, `?` any byte, `[a-c]` one of these
//! bytes and `[^a-c]` one of the others. After `\` a byte stands for itself.

const std = @import("std");

/// Takes no longer than the product of the two lengths.
pub fn matchGlob(pattern: []const u8, text: []const u8) bool {
    var in_pattern: usize = 0;
    var in_text: usize = 0;
    // Behind the last star, and where the text goes on that it does not stand for
    var star: ?struct { in_pattern: usize, in_text: usize } = null;
    while (in_text < text.len) {
        if (in_pattern < pattern.len) {
            if (pattern[in_pattern] == '*') {
                in_pattern += 1;
                star = .{ .in_pattern = in_pattern, .in_text = in_text };
                continue;
            }
            const byte = matchByte(pattern[in_pattern..], text[in_text]);
            if (byte.is_match) {
                in_pattern += byte.length;
                in_text += 1;
                continue;
            }
        }
        // The star stands for one byte more
        if (star) |*last| last.in_text += 1 else return false;
        in_pattern = star.?.in_pattern;
        in_text = star.?.in_text;
    }
    return std.mem.trimStart(u8, pattern[in_pattern..], "*").len == 0;
}

/// Whether a byte is what a pattern begins with, and how long that is.
fn matchByte(pattern: []const u8, byte: u8) struct { is_match: bool, length: usize } {
    switch (pattern[0]) {
        '?' => return .{ .is_match = true, .length = 1 },
        '\\' => if (pattern.len > 1) return .{ .is_match = pattern[1] == byte, .length = 2 },
        '[' => {
            const is_not = pattern.len > 1 and pattern[1] == '^';
            var index: usize = if (is_not) 2 else 1;
            var is_match = false;
            // Without its end it goes to the end of the pattern
            while (index < pattern.len and pattern[index] != ']') {
                const rest = pattern[index..];
                if (rest.len > 1 and rest[0] == '\\') {
                    is_match = is_match or rest[1] == byte;
                    index += 2;
                } else if (rest.len > 2 and rest[1] == '-') {
                    const least = @min(rest[0], rest[2]);
                    const most = @max(rest[0], rest[2]);
                    is_match = is_match or (byte >= least and byte <= most);
                    index += 3;
                } else {
                    is_match = is_match or rest[0] == byte;
                    index += 1;
                }
            }
            return .{ .is_match = is_match != is_not, .length = @min(index + 1, pattern.len) };
        },
        else => {},
    }
    return .{ .is_match = pattern[0] == byte, .length = 1 };
}

test "patterns" {
    const yes = [_][2][]const u8{
        .{ "", "" },             .{ "*", "" },             .{ "***", "any" },
        .{ "h*llo", "heeello" }, .{ "h*l*o", "hello" },    .{ "*ab", "aab" },
        .{ "h?llo", "hallo" },   .{ "h[ae]llo", "hello" }, .{ "h[a-c]*", "hb" },
        .{ "h[c-a]", "hb" },     .{ "h[^a-c]", "hd" },     .{ "[\\]]", "]" },
        .{ "a\\*b", "a*b" },     .{ "a\\", "a\\" },        .{ "[ab", "b" },
        .{ "[a-", "-" },         .{ "\\[a]", "[a]" },      .{ "*[0-9]*", "key7x" },
    };
    for (yes) |pair| try std.testing.expect(matchGlob(pair[0], pair[1]));
    const no = [_][2][]const u8{
        .{ "", "a" },           .{ "a", "" },         .{ "hello", "hell" },
        .{ "hello", "hello " }, .{ "h?llo", "hllo" }, .{ "h[ae]llo", "hillo" },
        .{ "h[^a-c]", "ha" },   .{ "a\\*b", "axb" },  .{ "[]a]", "a" },
        .{ "*b", "abc" },       .{ "A", "a" },        .{ "a*b*c", "a-b-" },
    };
    for (no) |pair| try std.testing.expect(!matchGlob(pair[0], pair[1]));
    const stars = "*a*a*a*a*a*a*a*a*a*a*a*a*b";
    try std.testing.expect(!matchGlob(stars, &@as([4000]u8, @splat('a'))));
}
