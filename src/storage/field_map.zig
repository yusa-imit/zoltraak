//! The fields of a hash that has many of them, or a long one, or one that may expire.
//!
//! Each is one block of memory: how long its texts are, the time when it expires if there is one,
//! its name and its value. The map has the blocks in the order in which the fields came, and finds
//! one by its name.
//!
//! Allocation: the allocator is the same in all calls. Names and values are copied into it.

const std = @import("std");

const Allocator = std.mem.Allocator;

const hashString = std.array_hash_map.hashString;

/// A field, with its texts behind it.
pub const Field = struct {
    facts: packed struct(u64) {
        name_len: u31,
        data_len: u32,
        may_expire: bool,
    },

    fn create(
        gpa: Allocator,
        name_text: []const u8,
        data_text: []const u8,
        expires_at: ?i64,
    ) Allocator.Error!*Field {
        const head: Field = .{ .facts = .{
            .name_len = std.math.cast(u31, name_text.len) orelse return error.OutOfMemory,
            .data_len = std.math.cast(u32, data_text.len) orelse return error.OutOfMemory,
            .may_expire = expires_at != null,
        } };
        const field: *Field = @ptrCast(try gpa.alignedAlloc(u8, .of(Field), head.size()));
        field.* = head;
        if (expires_at) |at_ms| field.expiry().?.* = at_ms;
        @memcpy(field.texts()[0..name_text.len], name_text);
        @memcpy(field.texts()[name_text.len..], data_text);
        return field;
    }

    fn destroy(self: *Field, gpa: Allocator) void {
        gpa.free(self.block());
    }

    fn size(self: *const Field) usize {
        return self.textsStart() + self.facts.name_len + self.facts.data_len;
    }

    fn block(self: *const Field) []align(@alignOf(Field)) u8 {
        const start: [*]align(@alignOf(Field)) u8 = @ptrCast(@constCast(self));
        return start[0..self.size()];
    }

    fn textsStart(self: *const Field) usize {
        return if (self.facts.may_expire) @sizeOf(Field) + @sizeOf(i64) else @sizeOf(Field);
    }

    fn texts(self: *const Field) []u8 {
        return self.block()[self.textsStart()..];
    }

    /// The time in it, if it has one.
    fn expiry(self: *const Field) ?*align(@alignOf(Field)) i64 {
        return if (self.facts.may_expire) @ptrCast(self.block()[@sizeOf(Field)..]) else null;
    }

    pub fn name(self: *const Field) []const u8 {
        return self.texts()[0..self.facts.name_len];
    }

    pub fn data(self: *const Field) []const u8 {
        return self.texts()[self.facts.name_len..];
    }

    pub fn expiresAt(self: *const Field) ?i64 {
        return (self.expiry() orelse return null).*;
    }
};

pub const FieldMap = struct {
    fields: std.ArrayHashMapUnmanaged(*Field, void, OfField, true) = .empty,

    const OfField = struct {
        pub fn hash(_: OfField, field: *Field) u32 {
            return hashString(field.name());
        }

        pub fn eql(_: OfField, field: *Field, other: *Field, _: usize) bool {
            return std.mem.eql(u8, field.name(), other.name());
        }
    };

    const OfName = struct {
        pub fn hash(_: OfName, name: []const u8) u32 {
            return hashString(name);
        }

        pub fn eql(_: OfName, name: []const u8, field: *Field, _: usize) bool {
            return std.mem.eql(u8, name, field.name());
        }
    };

    pub fn deinit(self: *FieldMap, gpa: Allocator) void {
        for (self.fields.keys()) |field| field.destroy(gpa);
        self.fields.deinit(gpa);
        self.* = undefined;
    }

    pub fn count(self: *const FieldMap) usize {
        return self.fields.count();
    }

    pub fn find(self: *const FieldMap, name: []const u8) ?usize {
        return self.fields.getIndexAdapted(name, OfName{});
    }

    /// What this returns is good until that field changes.
    pub fn at(self: *const FieldMap, index: usize) *const Field {
        return self.fields.keys()[index];
    }

    /// Copy a field that is not there into the last place.
    pub fn add(
        self: *FieldMap,
        gpa: Allocator,
        name: []const u8,
        data: []const u8,
        expires_at: ?i64,
    ) Allocator.Error!void {
        const field: *Field = try .create(gpa, name, data, expires_at);
        errdefer field.destroy(gpa);
        try self.fields.putNoClobber(gpa, field, {});
    }

    /// The value may be the one that it has. After an error the field is as it was.
    pub fn change(
        self: *FieldMap,
        gpa: Allocator,
        index: usize,
        data: []const u8,
        expires_at: ?i64,
    ) Allocator.Error!void {
        const field = self.fields.keys()[index];
        const facts = field.facts;
        if (data.len == facts.data_len and (expires_at != null) == facts.may_expire) {
            if (expires_at) |at_ms| field.expiry().?.* = at_ms;
            @memmove(field.texts()[facts.name_len..], data);
            return;
        }
        const changed: *Field = try .create(gpa, field.name(), data, expires_at);
        self.fields.keys()[index] = changed;
        field.destroy(gpa);
    }

    /// All behind it move one place.
    pub fn removeInOrder(self: *FieldMap, gpa: Allocator, index: usize) void {
        const field = self.fields.keys()[index];
        self.fields.orderedRemoveAt(index);
        field.destroy(gpa);
    }

    /// The last one takes its place.
    pub fn remove(self: *FieldMap, gpa: Allocator, index: usize) void {
        const field = self.fields.keys()[index];
        self.fields.swapRemoveAt(index);
        field.destroy(gpa);
    }
};
