//! What every part of a case of `validate random` shares: its random numbers, its memory, its
//! source, and what to say when it fails.

const std = @import("std");

const Source = @import("source.zig").Source;

pub const Totals = struct {
    cases: u64 = 0,
    /// Broken sources, and tables with a row that is larger than a row group may be.
    refused: u64 = 0,
    files: u64 = 0,
    rows: u64 = 0,
    /// Rows that a filter left out.
    skipped: u64 = 0,
};

pub const Case = struct {
    io: std.Io,
    /// A file in memory, for the reads from a file.
    file: std.Io.File,
    /// Where zparq allocates, and where the case keeps its own things.
    gpa: std.mem.Allocator,
    arena: std.mem.Allocator,
    random: std.Random,
    totals: *Totals,
    source: Source = undefined,
    /// What the case is at, and what went wrong there.
    step: []const u8 = "",
    what: []const u8 = "",

    pub fn at(case: *Case, comptime format: []const u8, args: anytype) !void {
        case.step = try std.fmt.allocPrint(case.arena, format ++ ": ", args);
    }

    pub fn fail(case: *Case, comptime format: []const u8, args: anytype) error{ Failed, OutOfMemory } {
        case.what = try std.fmt.allocPrint(case.arena, format, args);
        return error.Failed;
    }

    /// Whether one of `count` chances comes up.
    pub fn oneIn(case: *Case, count: u32) bool {
        return case.random.uintLessThan(u32, count) == 0;
    }

    /// `usual`, or as often a number from `least` to `most`.
    pub fn usually(case: *Case, usual: usize, least: usize, most: usize) usize {
        return if (case.random.boolean()) usual else case.random.intRangeAtMost(usize, least, most);
    }
};
