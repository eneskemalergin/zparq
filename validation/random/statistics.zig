//! What a file states of its column chunks and pages, compared with the source. A `Summary` has the
//! least and the greatest value of some rows, of the NaN values only when there are no others.
//!
//! A file states each bound that is not too long, when there are values. A stated bound is the
//! value itself, or a shorter byte array that bounds it as well, and is a text if the value is one.

const std = @import("std");
const zparq = @import("zparq");

const cells = @import("cells");
const Case = @import("case.zig").Case;

const Cell = cells.Cell;
const metadata = zparq.metadata;

pub const Summary = struct {
    nulls: u64 = 0,
    nans: u64 = 0,
    values: u64 = 0,
    least: ?Cell = null,
    greatest: ?Cell = null,

    pub fn add(summary: *Summary, value: ?Cell) void {
        const present = value orelse {
            summary.nulls += 1;
            return;
        };
        const nan = present.isNan();
        const only_nans = summary.values == summary.nans;
        summary.values += 1;
        if (nan) summary.nans += 1;
        if (nan and !only_nans) return;
        const first = summary.least == null or (only_nans and !nan);
        if (first or present.precedes(summary.least.?)) summary.least = present;
        if (first or summary.greatest.?.precedes(present)) summary.greatest = present;
    }
};

pub fn compare(case: *Case, reader: *const zparq.Reader, number: usize, options: zparq.writer.WriterOptions) !void {
    const column = reader.metadata.columns[number];
    const leaf = case.source.leaves[number];
    const bounds: Bounds = .{ .column = column, .options = options };
    var first: usize = 0;
    for (reader.metadata.row_groups, 0..) |group, g| {
        const chunk = group.columns[number];
        const rows: usize = @intCast(group.num_rows);
        defer first += rows;
        const summary = case.source.summarize(leaf, first, rows);
        if (chunk.statistics) |stated| {
            if (stated.null_count != @as(i64, @intCast(summary.nulls))) return case.fail("column {d} of group {d}: {?d} nulls of {d}", .{ number, g, stated.null_count, summary.nulls });
            if (stated.nan_count) |nans| if (nans != summary.nans) return case.fail("column {d} of group {d}: {d} NaNs of {d}", .{ number, g, nans, summary.nans });
            if (!bounds.states(summary, stated.min_value, stated.max_value, stated.is_min_value_exact, stated.is_max_value_exact))
                return case.fail("column {d} of group {d}: bounds {?x} to {?x}", .{ number, g, stated.min_value, stated.max_value });
        } else if (options.statistics) return case.fail("column {d} of group {d} has no statistics", .{ number, g });

        const offsets = chunk.offset_index orelse {
            if (options.page_index) return case.fail("column {d} of group {d} has no page index", .{ number, g });
            continue;
        };
        var buffers: [2]std.ArrayList(u8) = @splat(.empty);
        defer for (&buffers) |*buffer| buffer.deinit(case.gpa);
        const pages = try metadata.parseOffsetIndex(case.arena, try reader.indexBytes(&buffers[0], offsets));
        const index: ?metadata.ColumnIndex = if (chunk.column_index) |location| try metadata.parseColumnIndex(case.arena, try reader.indexBytes(&buffers[1], location)) else null;
        var fits = true;
        for (pages, 0..) |page, p| {
            const start: usize = @intCast(page.first_row);
            const end = if (p + 1 < pages.len) @as(usize, @intCast(pages[p + 1].first_row)) else rows;
            const held = case.source.summarize(leaf, first + start, end - start);
            fits = fits and bounds.fit(held);
            const stated = index orelse continue;
            if (p >= stated.null_pages.len or stated.null_pages[p] != (held.values == 0) or stated.null_counts.?[p] != held.nulls)
                return case.fail("column {d} of group {d}: page {d}, of rows {d} to {d}, has {d} nulls", .{ number, g, p, start, end, held.nulls });
            if (held.values > 0 and !bounds.states(held, stated.min_values[p], stated.max_values[p], null, null))
                return case.fail("column {d} of group {d}: page {d}, of rows {d} to {d}, has bounds {x} to {x}", .{ number, g, p, start, end, stated.min_values[p], stated.max_values[p] });
        }
        if (index == null and fits) return case.fail("column {d} of group {d} has no bounds of its pages", .{ number, g });
    }
}

const Bounds = struct {
    column: metadata.Column,
    options: zparq.writer.WriterOptions,

    fn states(bounds: Bounds, summary: Summary, min: ?[]const u8, max: ?[]const u8, min_exact: ?bool, max_exact: ?bool) bool {
        return bounds.isStated(summary.least, min, false, min_exact) and bounds.isStated(summary.greatest, max, true, max_exact);
    }

    fn isStated(bounds: Bounds, value: ?Cell, stated: ?[]const u8, is_max: bool, exact: ?bool) bool {
        const present = value orelse return stated == null;
        var buffer: [16]u8 = undefined;
        const bound = stated orelse return bounds.plain(present, &buffer).len > bounds.options.max_bound_bytes;
        return bounds.isBound(present, bound, is_max, exact);
    }

    fn fit(bounds: Bounds, summary: Summary) bool {
        var buffer: [16]u8 = undefined;
        for ([_]?Cell{ summary.least, summary.greatest }) |value| {
            if (bounds.plain(value orelse continue, &buffer).len > bounds.options.max_bound_bytes) return false;
        }
        return true;
    }

    fn plain(bounds: Bounds, value: Cell, buffer: *[16]u8) []const u8 {
        return value.plain(bounds.column.physical_type, @intCast(@max(0, bounds.column.type_length)), buffer);
    }

    fn isBound(bounds: Bounds, value: Cell, stated: []const u8, is_max: bool, exact: ?bool) bool {
        var buffer: [16]u8 = undefined;
        const whole = bounds.plain(value, &buffer);
        if (std.mem.eql(u8, stated, whole)) return exact orelse true;
        const limit = bounds.options.truncate_bounds orelse return false;
        if (exact orelse false or bounds.column.physical_type != .byte_array or stated.len > limit or whole.len <= limit) return false;
        if (cells.isText(value.schema) and !std.unicode.utf8ValidateSlice(stated)) return false;
        return if (is_max) std.mem.order(u8, stated, whole) == .gt else std.mem.startsWith(u8, whole, stated);
    }
};
