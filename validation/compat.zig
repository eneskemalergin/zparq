//! Helpers that differ between Zig 0.16 and Zig 0.17. Private to the validation package.

// Zig 0.17's `zig fmt` rewrites `@intFromEnum` to `@backingInt`, which Zig 0.16
// cannot compile. The conversions go through this shim, whose body the
// formatter leaves alone, so both versions format the same source.
// zig fmt: off

/// The integer value of an enum: `@intFromEnum` on both versions. Zig 0.17's
/// formatter rewrites that builtin to `@backingInt`, which Zig 0.16 lacks.
pub fn enumToInt(e: anytype) @typeInfo(@TypeOf(e)).@"enum".tag_type {
    return @intFromEnum(e);
}

// zig fmt: on
