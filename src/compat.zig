//! Helpers for code that compiles with both Zig 0.16 and Zig 0.17. Internal.
//!
//! `zig fmt` of 0.17 rewrites `@intFromEnum` and `@enumFromInt` to builtins that 0.16 does not
//! have, so both conversions go through functions here. `repeatSlice` replaces the operator `**`,
//! which 0.17 removed. `defaultOf` returns the default value of a struct field, which the two
//! versions describe differently. The last two are for comptime use.

const std = @import("std");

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

pub fn defaultOf(comptime T: type, comptime name: []const u8) ?@FieldType(T, name) {
    comptime {
        const info = @typeInfo(T).@"struct";
        const index = std.meta.fieldIndex(T, name).?;
        const pointer = if (@hasField(@TypeOf(info), "field_attrs")) info.field_attrs[index].default_value_ptr else info.fields[index].default_value_ptr;
        const value: *const @FieldType(T, name) = @ptrCast(@alignCast(pointer orelse return null));
        return value.*;
    }
}
