//! What the parts of a case of `random` share. zparq allocates with `gpa`, which finds every leak,
//! and the case keeps its own things in `arena`. `file` lies in memory. `step` says what the case
//! is at, and `what` how it went wrong there. A refused case had a broken source, or a row larger
//! than a row group may be, and skipped rows are those that a filter left out.

const std = @import("std");

const Source = @import("source.zig").Source;

pub const Case = struct {
    io: std.Io,
    file: std.Io.File,
    gpa: std.mem.Allocator,
    arena: std.mem.Allocator,
    random: std.Random,
    totals: *Totals,
    source: Source = undefined,
    step: []const u8 = "",
    what: []const u8 = "",

    pub const Totals = struct { refused: u64 = 0, files: u64 = 0, rows: u64 = 0, skipped: u64 = 0 };

    pub fn at(case: *Case, comptime format: []const u8, args: anytype) !void {
        case.step = try std.fmt.allocPrint(case.arena, format ++ ": ", args);
    }

    pub fn fail(case: *Case, comptime format: []const u8, args: anytype) error{ Failed, OutOfMemory } {
        case.what = try std.fmt.allocPrint(case.arena, format, args);
        return error.Failed;
    }

    pub fn oneIn(case: *Case, count: u32) bool {
        return case.random.uintLessThan(u32, count) == 0;
    }

    pub fn usually(case: *Case, usual: usize, least: usize, most: usize) usize {
        return if (case.random.boolean()) usual else case.random.intRangeAtMost(usize, least, most);
    }
};
