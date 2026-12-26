//! Gets rid of keys that have expired and that nobody asks for any more.
//!
//! A command that comes across such a key removes it itself. This is for the others, which would
//! take memory for ever. It goes through the databases again and again, a few places at a time, so
//! that no client has to wait for long.
//!
//! Allocation: none. What it removes was made with the allocator of the storage.

const std = @import("std");
const assert = std.debug.assert;
const Map = @import("key_map.zig").Map;
const Storage = @import("memory.zig").Storage;

/// How many places of a map one step looks at. That takes some microseconds.
const places_max = 1024;

pub const Cleaner = struct {
    /// Where the next step goes on.
    database: usize = 0,
    place: u32 = 0,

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
        if (map.expiring_count > 0 and self.place < map.places.capacity()) {
            result.removed_count = self.look(storage);
            if (self.place < map.places.capacity()) return result;
        }
        // If there is no memory for smaller maps, they stay as they are
        map.giveBack() catch {};
        self.place = 0;
        self.database = (self.database + 1) % databases.len;
        result.is_end = self.database == 0;
        return result;
    }

    fn look(self: *Cleaner, storage: *Storage) u32 {
        const map = &storage.data.map;
        const now_ms = storage.nowMs();
        const end = @min(self.place +| places_max, map.places.capacity());
        var removed_count: u32 = 0;
        var it = map.places.iterator();
        it.index = self.place;
        // It may find the next key far behind the end, which the next step finds again
        while (it.next()) |found| {
            if (it.index > end) break;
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
        self.place = end;
        return removed_count;
    }
};
