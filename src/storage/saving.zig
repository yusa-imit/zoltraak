//! SAVE and BGSAVE: `dump.rdb` as of one moment, written while others go on and change the data.
//!
//! Only one file is on its way at a time. Whoever begins one has the turn, and so does everyone
//! who looks at how far it is. A task of the server writes it (`Server.saveFiles`), which needs the
//! turn only to put the file in its place.
//!
//! Allocation: that of `data_copy.zig`.

const std = @import("std");
const clock = @import("../utils/clock.zig");
const persistence = @import("persistence.zig");
const DataCopy = @import("data_copy.zig").DataCopy;
const Storage = @import("memory.zig").Storage;

const Io = std.Io;
const assert = std.debug.assert;

pub const Saving = struct {
    /// Whether there is a task that writes what `begin` begins. Without one, `begin` is of no use.
    has_task: bool = false,
    /// Wakes that task.
    wanted: Io.Event = .unset,
    under_way: ?UnderWay = null,
    /// How many files `begin` has begun.
    count: u64 = 0,
    /// Which one failed last. Zero if none did.
    failed: u64 = 0,
    /// Which one ended last, and how long it took.
    ended: u64 = 0,
    last_us: i64 = 0,

    const UnderWay = struct {
        copy: DataCopy,
        since_us: i64,
        /// Changes until then, which the file has.
        dirty_count: u64,
        /// Another file has all of this and more.
        is_dropped: bool = false,
    };

    const path = persistence.default_path;
    const new_path = path ++ ".new";

    /// Begin a file, which nobody else may have done, and return its number.
    pub fn begin(self: *Saving, databases: []Storage) !u64 {
        assert(self.has_task and self.under_way == null);
        const server = databases[0].server;
        self.under_way = .{
            .copy = try .take(databases, .redis_file),
            .since_us = clock.awake_us(server.io),
            .dirty_count = server.dirty_count.load(.monotonic),
        };
        self.count += 1;
        self.wanted.set(server.io);
        return self.count;
    }

    /// Whether the file with this number is not there yet.
    pub fn isBusyWith(self: *const Saving, number: u64) bool {
        return self.ended < number;
    }

    /// Whether the file with this number has failed. It says so also if a later one has.
    pub fn hasFailed(self: *const Saving, number: u64) bool {
        return self.failed >= number;
    }

    /// Whoever calls this writes the file right after, with all that there is now.
    pub fn drop(self: *Saving) void {
        if (self.under_way) |*under_way| under_way.is_dropped = true;
    }

    // ---- for the task that writes --------------------------------------------------------------

    /// Bring the file to the disk under another name. Nobody needs the turn for that.
    pub fn write(self: *Saving, io: Io) !void {
        const copy = &self.under_way.?.copy;
        const file = try persistence.createLike(io, path, new_path);
        defer file.close(io);
        const part = try std.heap.page_allocator.alloc(u8, 256 * 1024);
        defer std.heap.page_allocator.free(part);
        while (true) {
            const len = try copy.read(part);
            if (len == 0) break;
            try file.writeStreamingAll(io, part[0..len]);
        }
        try persistence.bringToDisk(io, file);
    }

    /// Put the file in its place. If nothing has the newer data, it is `Dropped`.
    pub fn putInPlace(self: *Saving, io: Io) !void {
        if (self.under_way.?.is_dropped) return error.Dropped;
        const cwd = Io.Dir.cwd();
        try cwd.rename(new_path, cwd, path, io);
    }

    /// The file is there and on the disk, or it has failed.
    pub fn end(self: *Saving, storage: *Storage, result: anyerror!void) void {
        const io = storage.io;
        // The task has to hear itself that it is canceled, and that is only said once
        const protection = io.swapCancelProtection(.blocked);
        defer _ = io.swapCancelProtection(protection);
        const under_way = &self.under_way.?;
        under_way.copy.deinit();
        self.last_us = clock.awake_us(io) - under_way.since_us;
        self.ended = self.count;
        const dirty_count = under_way.dirty_count;
        self.under_way = null;
        if (result) |_| {
            storage.server.noteSaved(dirty_count);
        } else |err| {
            self.failed = self.count;
            Io.Dir.cwd().deleteFile(io, new_path) catch {};
            if (err != error.Dropped and err != error.Canceled) {
                std.log.warn("could not write {s}: {t}", .{ path, err });
            }
        }
    }
};
