//! Gets rid of keys that have expired and that nobody asks for any more.
//!
//! A command that comes across such a key removes it itself. This is for the others, which would
//! take memory for ever. It goes through the databases again and again, a part of one at a time, so
//! that no client has to wait for long.
//!
//! Allocation: none. What it removes was made with the allocator of the storage.

const std = @import("std");
const assert = std.debug.assert;
const Lane = @import("../utils/parted_map.zig").Lane;
const Map = @import("key_map.zig").Map;
const Storage = @import("memory.zig").Storage;

pub const Cleaner = struct {
    /// Where the next step goes on.
    database: usize = 0,
    lane: Lane = 0,

    pub const Step = struct {
        /// How many keys this step has removed.
        removed_count: u32 = 0,
        /// Whether it was the last one before the first database comes again.
        is_end: bool = false,
    };

    /// Whoever calls this may change the data. It is then what `Storage.nowMs` says.
    pub fn step(self: *Cleaner, databases: []Storage) Step {
        assert(self.database < databases.len);
        const storage = &databases[self.database];
        const map = &storage.data.map;
        var result: Step = .{};
        if (map.expiring_count > 0 or map.places.isSparse()) {
            result.removed_count = look(storage, self.lane);
            // If there is no memory for smaller parts, they stay as they are
            map.places.giveBack(map.gpa, self.lane) catch {};
            if (map.places.nextLane(self.lane)) |lane| {
                self.lane = lane;
                return result;
            }
        }
        self.lane = 0;
        self.database = (self.database + 1) % databases.len;
        result.is_end = self.database == 0;
        return result;
    }

    /// Look at one part, which takes some microseconds.
    fn look(storage: *Storage, lane: Lane) u32 {
        const map = &storage.data.map;
        const now_ms = storage.nowMs();
        var removed_count: u32 = 0;
        var it = map.places.iteratorAt(lane);
        while (it.next()) |found| {
            if (found.value_ptr.expires_at_ms > now_ms) continue;
            const value = &found.value_ptr.slot.value;
            const entry: Map.Entry = .{ .key_ptr = found.key_ptr, .value_ptr = value };
            if (value.isExpired(now_ms)) {
                storage.expireEntry(entry);
                removed_count += 1;
            } else {
                if (value.* == .hash) storage.expireFields(entry);
                map.noteExpiration(found.value_ptr);
                assert(found.value_ptr.expires_at_ms > now_ms);
            }
        }
        return removed_count;
    }
};
