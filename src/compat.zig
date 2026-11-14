//! Helpers for source that builds on both Zig 0.16 and Zig 0.17. Private to the module.

// Zig 0.17's `zig fmt` rewrites `@intFromEnum` to `@backingInt` and
// `@enumFromInt` to `@fromBackingInt(@intCast(...))`, which Zig 0.16 cannot
// compile. The conversions go through these shims, whose bodies the formatter
// leaves alone, so both versions format the same source.
// zig fmt: off

/// The integer value of an enum: `@intFromEnum` on both versions. Zig 0.17's
/// formatter rewrites that builtin to `@backingInt`, which Zig 0.16 lacks.
pub fn enumToInt(e: anytype) @typeInfo(@TypeOf(e)).@"enum".tag_type {
    return @intFromEnum(e);
}

/// The value of enum `E` for the integer `raw`: `@enumFromInt` on both versions.
/// Zig 0.17's formatter rewrites that builtin to `@fromBackingInt`, which Zig
/// 0.16 lacks. `raw` must name a value of `E` unless `E` is non-exhaustive.
pub fn enumFromInt(comptime E: type, raw: anytype) E {
    return @enumFromInt(raw);
}

// zig fmt: on

/// The bytes of `s` repeated `n` times, as a comptime-known slice. Zig 0.17
/// removed the `**` operator on arrays and slices, so tests and fixtures
/// repeat a string through this helper. Call it in a `comptime` context.
pub fn repeatSlice(comptime s: []const u8, comptime n: usize) []const u8 {
    comptime {
        @setEvalBranchQuota(n * s.len * 16 + 1000);
        var out: []const u8 = "";
        for (0..n) |_| out = out ++ s;
        return out;
    }
}
