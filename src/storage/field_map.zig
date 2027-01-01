//! The fields of a hash that has many of them, or a long one, or one that may expire.
//!
//! Each is one block of memory: how long its texts are, the time when it expires if there is one,
//! its name and its value. The map has the blocks in the order in which the fields came, and finds
//! one by its name.
//!
//! Allocation: the allocator is the same in all calls. Names and values are copied into it.

const std = @import("std");
const assert = std.debug.assert;
const OrderedMap = @import("../utils/ordered_map.zig").OrderedMap;

const Allocator = std.mem.Allocator;

/// A field, with its texts behind it.
pub const Field = struct {
    facts: packed struct(u32) { name_len: u31, may_expire: bool },
    data_len: u32,
    /// Which one it is in the map.
    place: u32,

    fn create(
        gpa: Allocator,
        name_text: []const u8,
        data_text: []const u8,
        expires_at: ?i64,
    ) Allocator.Error!*Field {
        const data_len = std.math.cast(u32, data_text.len) orelse return error.OutOfMemory;
        const head: Field = .{ .facts = .{
            .name_len = std.math.cast(u31, name_text.len) orelse return error.OutOfMemory,
            .may_expire = expires_at != null,
        }, .data_len = data_len, .place = undefined };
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
        return self.textsStart() + self.facts.name_len + self.data_len;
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
    fields: OrderedMap(Field) = .{},

    pub fn deinit(self: *FieldMap, gpa: Allocator) void {
        for (0..self.count()) |place| self.fields.at(place).destroy(gpa);
        self.fields.deinit(gpa);
        self.* = undefined;
    }

    pub fn count(self: *const FieldMap) usize {
        return self.fields.count();
    }

    /// What this returns is good until that field changes.
    pub fn get(self: *FieldMap, name: []const u8) ?*const Field {
        return self.fields.get(name);
    }

    pub fn at(self: *const FieldMap, place: usize) *const Field {
        return self.fields.at(place);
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
        try self.fields.add(gpa, field);
    }

    /// The value may be the one that it has. After an error the field is as it was.
    pub fn change(
        self: *FieldMap,
        gpa: Allocator,
        old: *const Field,
        data: []const u8,
        expires_at: ?i64,
    ) Allocator.Error!void {
        const field = self.fields.at(old.place);
        assert(field == old);
        if (data.len == field.data_len and (expires_at != null) == field.facts.may_expire) {
            if (expires_at) |at_ms| field.expiry().?.* = at_ms;
            @memmove(field.texts()[field.facts.name_len..], data);
            return;
        }
        const changed: *Field = try .create(gpa, field.name(), data, expires_at);
        self.fields.replace(field, changed);
        field.destroy(gpa);
    }

    /// See `OrderedMap.remove`.
    pub fn remove(self: *FieldMap, gpa: Allocator, field: *const Field, moved_max: usize) void {
        const removed = self.fields.at(field.place);
        assert(removed == field);
        self.fields.remove(gpa, removed, moved_max);
        removed.destroy(gpa);
    }
};
