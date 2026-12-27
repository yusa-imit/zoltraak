//! Which version this is, and as which one of Redis it wants to be treated.
//!
//! Allocation: none.

/// The version of this program, from `build.zig.zon`.
pub const own = @import("build_options").version;

/// Client libraries and scripts look at this one to find out what they can use. The commands are
/// those of Redis 7.0, and OBJECT ENCODING and a few others answer as 7.2 does.
pub const redis = "7.2.0";

/// The same as scripts get it: a byte for each part.
pub const redis_number = 0x070200;
