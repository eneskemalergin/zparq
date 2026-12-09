//! Random filters, and the rows that they must keep.

const std = @import("std");
const zparq = @import("zparq");

const cells = @import("cells.zig");
const Case = @import("case.zig").Case;
const Leaf = @import("source.zig").Leaf;
const firstRow = @import("read.zig").firstRow;

const predicate = zparq.predicate;

/// One or two conditions, or none when a row may have several values of the chosen leaves.
pub fn choose(case: *Case, reader: *const zparq.Reader) ![]const predicate.Term {
    var terms: std.ArrayList(predicate.Term) = .empty;
    for (0..case.random.intRangeAtMost(usize, 1, 2)) |_| {
        const number = case.random.uintLessThan(usize, case.source.leaves.len);
        if (!case.source.leaves[number].listed) try terms.append(case.arena, try chooseTerm(case, reader, number));
    }
    return terms.items;
}

fn chooseTerm(case: *Case, reader: *const zparq.Reader, number: usize) !predicate.Term {
    const random = case.random;
    const leaf = case.source.leaves[number];
    const physical = reader.metadata.columns[number].physical_type;
    var term: predicate.Term = .{ .op = if (random.boolean()) .is_null else .is_not_null };
    if (leaf.path.len == 0 and random.boolean()) term.field = leaf.field else term.column = number;
    const lo = try chooseLiteral(case, leaf, physical) orelse return term;
    const hi = try chooseLiteral(case, leaf, physical) orelse return term;
    switch (random.uintLessThan(u8, 8)) {
        0 => term.op = .{ .eq = lo },
        1 => term.op = .{ .lt = lo },
        2 => term.op = .{ .le = lo },
        3 => term.op = .{ .gt = lo },
        4 => term.op = .{ .ge = lo },
        5, 6 => term.op = .{ .between = .{ .lo = lo, .hi = hi } },
        else => {},
    }
    return term;
}

/// A value of `leaf` in some row, or one close to it. Null when it finds none, and when filters
/// do not compare values of the type.
fn chooseLiteral(case: *Case, leaf: Leaf, physical: zparq.PhysicalType) !?predicate.Literal {
    const random = case.random;
    const rows = case.source.rows.len;
    if (physical == .boolean or physical == .fixed_len_byte_array or rows == 0) return null;
    const value = for (0..8) |_| {
        if (case.source.value(random.uintLessThan(usize, rows), leaf)) |found| break found;
    } else return null;
    if (physical == .byte_array) {
        const bytes = value.bytes();
        return .{ .bytes = switch (random.uintLessThan(u8, 4)) {
            0 => bytes[0 .. bytes.len / 2],
            1 => try std.mem.concat(case.arena, u8, &.{ bytes, "\x00" }),
            else => bytes,
        } };
    }
    if (value.float()) |number| {
        if (std.math.isNan(number)) return .{ .float = 0 };
        // The next DOUBLE lies between two values of a FLOAT.
        const toward: f64 = if (random.boolean()) std.math.inf(f64) else -std.math.inf(f64);
        return .{ .float = if (random.boolean()) number else std.math.nextAfter(f64, number, toward) };
    }
    const unsigned = cells.isUnsigned(leaf.schema);
    const signed_most: i128 = if (physical == .int32) std.math.maxInt(i32) else std.math.maxInt(i64);
    const most = if (unsigned) 2 * signed_most + 1 else signed_most;
    const least = if (unsigned) 0 else -signed_most - 1;
    const number = std.math.clamp(value.integer().? + random.intRangeAtMost(i8, -1, 1), least, most);
    if (number > std.math.maxInt(i64) or (number >= 0 and random.boolean())) return .{ .unsigned = @intCast(number) };
    return .{ .signed = @intCast(number) };
}

/// The rows of `rows` that a stream reads under the filter of `options`. It may leave out any
/// row that does not match.
pub fn compare(case: *Case, reader: *const zparq.Reader, options: zparq.RecordBatchReaderOptions, rows: []const usize) ![]const usize {
    // A stream that gathers no ranges names the rows of each batch.
    var stream = try zparq.RecordBatchReader.init(case.gpa, reader, .{ .fields = &.{0}, .rows = options.rows, .row_groups = options.row_groups, .filter = options.filter, .max_rows = case.usually(65_536, 1, 200) });
    defer stream.deinit();
    var read: std.ArrayList(usize) = .empty;
    while (try stream.next()) |batch| {
        const range = stream.batchRange();
        if (range.end - range.start != batch.rows) return case.fail("a batch of {d} rows names those from {d} to {d}", .{ batch.rows, range.start, range.end });
        try read.appendSlice(case.arena, case.source.rows[firstRow(reader, range.group)..][@intCast(range.start)..@intCast(range.end)]);
    }
    var next: usize = 0;
    for (rows) |row| {
        if (next < read.items.len and read.items[next] == row) {
            next += 1;
        } else if (matches(case, row, options.filter)) return case.fail("row {d} matches and is not read", .{row});
    }
    if (next != read.items.len) return case.fail("row {d} is not one of the rows asked for", .{read.items[next]});
    case.totals.skipped += rows.len - read.items.len;
    return read.items;
}

fn matches(case: *const Case, row: usize, terms: []const predicate.Term) bool {
    for (terms) |term| {
        const leaf = case.source.leaves[term.column orelse case.source.firstLeaf(term.field.?)];
        const value = case.source.value(row, leaf);
        if (if (value) |present| !present.matches(term.op) else term.op != .is_null) return false;
    }
    return true;
}
