//! Shims for source that builds with both Zig 0.16 and Zig 0.17. The formatter of 0.17 rewrites
//! `@intFromEnum` and `@enumFromInt` to builtins that 0.16 does not have, so both conversions go
//! through functions that it leaves alone. `repeatSlice` stands in for `**`, which 0.17 no
//! longer has, and is for `comptime` contexts. Internal.

// zig fmt: off

pub fn enumToInt(e: anytype) @typeInfo(@TypeOf(e)).@"enum".tag_type {
    return @intFromEnum(e);
}

pub fn enumFromInt(comptime E: type, raw: anytype) E {
    return @enumFromInt(raw);
}

// zig fmt: on

pub fn repeatSlice(comptime s: []const u8, comptime n: usize) []const u8 {
    comptime {
        @setEvalBranchQuota(n * s.len * 16 + 1000);
        var out: []const u8 = "";
        for (0..n) |_| out = out ++ s;
        return out;
    }
}
