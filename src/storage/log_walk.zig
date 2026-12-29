//! Goes through the frames of a damaged log, past all damage. The `Reader` of strata stops at the
//! first, as a server has to. This one is for somebody who wants to know what can still be kept,
//! and what is lost.
//!
//! The LSN of a frame is its place in the stream of all frames, and every frame says it. So one
//! that is whole can be found again behind any damage, and shows how much is missing before it.
//!
//! Allocation: one file of the log at a time, as a whole. Nobody may write to the log meanwhile.

const std = @import("std");
const wal = @import("strata").wal;

const Allocator = std.mem.Allocator;
const Io = std.Io;
const Lsn = wal.frame.Lsn;
const Place = @import("aof_directory.zig").Place;
const assert = std.debug.assert;
const header_size = wal.segment.segment_header_size;

pub const Gap = struct {
    /// Where the damage begins.
    place: Place,
    /// All frames from this LSN on are missing. It is 0 if nobody can know what came first.
    from: Lsn,
    /// This one is there again. It is `wal.frame.lsn_limit` if none is, and the same as `from` if
    /// only the header of a file is damaged.
    to: Lsn,
    /// Some bytes there are wrong. Else they are not there at all.
    is_damage: bool,

    pub fn isLoss(self: Gap) bool {
        return self.from != self.to;
    }
};

pub const Step = union(enum) { frame: wal.Frame, gap: Gap };

pub const Walk = struct {
    io: Io,
    gpa: Allocator,
    dir: Io.Dir,
    /// Of all files, in order.
    indexes: []const u32,
    /// How many of them have been read. The last one of these is in `bytes`.
    read_count: usize = 0,
    bytes: []u8 = &.{},
    offset: usize = 0,
    /// Of the first frame in this file. Null if its header is damaged.
    first_lsn: ?Lsn = null,
    /// What the next frame should have. It is 0 before the first one.
    expected: Lsn = 0,
    /// Where the bytes begin that have led to no frame yet.
    damage: ?Place = null,

    /// `dir` has to be open with leave to list it.
    pub fn init(io: Io, gpa: Allocator, dir: Io.Dir) !Walk {
        var indexes: std.ArrayList(u32) = .empty;
        errdefer indexes.deinit(gpa);
        var it = dir.iterate();
        while (try it.next(io)) |entry| {
            const index = wal.segment.parse_name(entry.name) catch continue orelse continue;
            try indexes.append(gpa, index);
        }
        std.mem.sort(u32, indexes.items, {}, std.sort.asc(u32));
        return .{ .io = io, .gpa = gpa, .dir = dir, .indexes = try indexes.toOwnedSlice(gpa) };
    }

    pub fn deinit(self: *Walk) void {
        self.gpa.free(self.bytes);
        self.gpa.free(self.indexes);
        self.* = undefined;
    }

    /// The next frame, or what is missing before it. The frame is valid until the next call.
    pub fn next(self: *Walk) !?Step {
        while (true) {
            if (self.frameHere()) |frame| {
                if (self.damage == null and (self.expected == 0 or self.expected == frame.lsn)) {
                    const len = wal.frame.frame_header_size + frame.payload.len;
                    self.offset += len;
                    self.expected = frame.lsn + len;
                    return .{ .frame = frame };
                }
                return .{ .gap = self.takeGap(frame.lsn) };
            }
            if (self.offset < self.bytes.len) {
                if (self.damage == null) {
                    // The system may have made room for more than has been written
                    if (std.mem.allEqual(u8, self.bytes[self.offset..], 0)) {
                        self.offset = self.bytes.len;
                        continue;
                    }
                    self.damage = self.here();
                }
                self.offset += 1;
                continue;
            }
            if (try self.readNext()) continue;
            if (self.damage == null) return null;
            return .{ .gap = self.takeGap(wal.frame.lsn_limit) };
        }
    }

    fn takeGap(self: *Walk, to: Lsn) Gap {
        assert(to >= self.expected);
        defer {
            self.expected = to;
            self.damage = null;
        }
        return .{
            .place = self.damage orelse self.here(),
            .from = self.expected,
            .to = to,
            .is_damage = self.damage != null,
        };
    }

    fn here(self: *const Walk) Place {
        return .{ .segment_index = self.indexes[self.read_count - 1], .offset = self.offset };
    }

    fn frameHere(self: *const Walk) ?wal.Frame {
        const rest = self.bytes[self.offset..];
        if (rest.len < wal.frame.frame_header_size) return null;
        const lsn_end = wal.frame.offset_type;
        const lsn = std.mem.readInt(u64, rest[lsn_end - 8 ..][0..8], .little);
        if (lsn < @max(self.expected, wal.frame.lsn_first)) return null;
        if (lsn >= wal.frame.lsn_limit) return null;
        if (self.first_lsn) |first| if (lsn != first + (self.offset - header_size)) return null;
        const image = rest[0..@min(rest.len, wal.frame.frame_bytes_max)];
        return wal.frame.decode(image, lsn) catch null;
    }

    fn readNext(self: *Walk) !bool {
        if (self.read_count == self.indexes.len) return false;
        const index = self.indexes[self.read_count];
        var name: [wal.segment.name_size]u8 = undefined;
        wal.segment.format_name(index, &name);
        const bytes = try self.dir.readFileAlloc(self.io, &name, self.gpa, .unlimited);
        self.gpa.free(self.bytes);
        self.bytes = bytes;
        self.read_count += 1;
        self.offset = 0;
        self.first_lsn = null;
        const header = wal.segment.decode_header(
            bytes[0..@min(bytes.len, header_size)],
            index,
        ) catch |err| {
            const is_new = err == error.Unwritten; // The server ended before it had begun the file
            if (!is_new and self.damage == null) self.damage = self.here();
            return true;
        };
        self.first_lsn = header.first_lsn;
        self.offset = header_size;
        return true;
    }
};
