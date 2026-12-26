//! What the server asks of the heap of the C library, from which it takes its memory.
//!
//! Only glibc is asked. Others do well by themselves, or have nothing to ask.

const std = @import("std");
const builtin = @import("builtin");
const assert = std.debug.assert;

/// What `INFO` calls it. A build for development has an allocator that finds mistakes.
pub const name = switch (builtin.mode) {
    .debug, .safe => "zig-safe",
    .fast, .small => "libc",
};

const is_glibc = builtin.link_libc and builtin.target.isGnuLibC();

const c = struct {
    const M_ARENA_MAX = -8; // malloc.h
    extern "c" fn mallopt(param: c_int, value: c_int) c_int;
    extern "c" fn malloc_trim(pad: usize) c_int;
};

/// Threads get a heap of their own otherwise. What one of them leaves free is of no use to the
/// others then. They need no such thing, since commands run one after the other.
pub fn haveOne() void {
    if (!is_glibc) return;
    const is_set = c.mallopt(c.M_ARENA_MAX, 1);
    assert(is_set == 1);
}

/// Give the system the pages back in which nothing is left. It takes the longer the more there is
/// that is free.
pub fn giveBack() void {
    if (is_glibc) _ = c.malloc_trim(0);
}
