//! Reads a file of a case on every path, and compares it with the source.

const std = @import("std");
const zparq = @import("zparq");

const cells = @import("cells.zig");
const filter = @import("filter.zig");
const statistics = @import("statistics.zig");
const write = @import("write.zig");
const Case = @import("case.zig").Case;

const Cell = cells.Cell;
const ColumnView = zparq.ColumnView;
const Io = std.Io;
const RecordBatchReader = zparq.RecordBatchReader;
const Wyhash = std.hash.Wyhash;
const arrow = zparq.arrow;

/// What a stream is asked for, and the fields, leaves, and rows of the source that it must give.
pub const Reading = struct {
    options: zparq.RecordBatchReaderOptions = .{},
    fields: []const usize,
    kept: []const bool,
    rows: []const usize,
    /// Whether the types are those of the source, which a Parquet file does not keep as they are.
    typed: bool = false,

    pub fn everything(case: *Case) !Reading {
        const kept = try case.arena.alloc(bool, case.source.leaves.len);
        @memset(kept, true);
        return .{ .fields = case.source.fields, .kept = kept, .rows = case.source.rows };
    }

    /// Any fields or leaves, any rows, and any other options.
    pub fn choose(case: *Case, reader: *const zparq.Reader) !Reading {
        const random = case.random;
        const arena = case.arena;
        const source = case.source;
        var reading: Reading = try .everything(case);
        const options = &reading.options;
        options.large_offsets = random.boolean();
        options.gather = random.boolean();
        options.max_rows = case.usually(65_536, 1, 70);
        options.max_output_bytes = case.usually(8 << 20, 2000, 40_000);

        var fields: std.ArrayList(usize) = .empty;
        if (case.oneIn(3)) {
            // Some leaves, which bring the fields that they lie in.
            const kept = try arena.alloc(bool, source.leaves.len);
            for (source.fields) |field| {
                const type_of = source.typeOf(field);
                _ = markLeaves(case, type_of, kept[source.firstLeaf(field)..][0..cells.leafCount(type_of)]);
            }
            if (std.mem.indexOfScalar(bool, kept, true) == null) @memset(kept, true);
            var columns: std.ArrayList(usize) = .empty;
            for (kept, 0..) |has, leaf| if (has) try columns.append(arena, leaf);
            random.shuffle(usize, columns.items);
            for (columns.items) |leaf| {
                const field = source.leaves[leaf].field;
                if (std.mem.indexOfScalar(usize, fields.items, field) == null) try fields.append(arena, field);
            }
            options.columns = columns.items;
            reading.kept = kept;
        } else {
            try fields.appendSlice(arena, source.fields);
            random.shuffle(usize, fields.items);
            fields.items.len = random.intRangeAtMost(usize, 1, fields.items.len);
            options.fields = fields.items;
        }
        reading.fields = fields.items;

        var dictionaries: std.ArrayList(usize) = .empty;
        var views: std.ArrayList(usize) = .empty;
        for (fields.items) |field| if (cells.kindOf(source.typeOf(field)) == .bytes) switch (random.uintLessThan(u8, 3)) {
            0 => try dictionaries.append(arena, field),
            1 => try views.append(arena, field),
            else => {},
        };
        options.dictionary_fields = dictionaries.items;
        options.view_fields = views.items;

        switch (random.uintLessThan(u8, 4)) {
            0 => options.row_groups = try chooseGroups(case, reader),
            1 => options.rows = try chooseRows(case, reader),
            else => {},
        }
        if (random.boolean()) options.filter = try filter.choose(case, reader);
        reading.rows = try rowsOf(case, reader, options.*);
        if (options.filter.len > 0) {
            try case.at("filter ({s})", .{try reading.describe(case)});
            reading.rows = try filter.compare(case, reader, options.*, reading.rows);
        }
        return reading;
    }

    pub fn describe(reading: Reading, case: *Case) ![]const u8 {
        const o = reading.options;
        var out: Io.Writer.Allocating = .init(case.arena);
        const w = &out.writer;
        try w.print("up to {d} rows, {d} bytes", .{ o.max_rows, o.max_output_bytes });
        if (o.fields.len > 0) try w.print(", fields {any}", .{o.fields});
        if (o.columns.len > 0) try w.print(", columns {any}", .{o.columns});
        if (o.dictionary_fields.len > 0) try w.print(", dictionaries {any}", .{o.dictionary_fields});
        if (o.view_fields.len > 0) try w.print(", views {any}", .{o.view_fields});
        if (o.large_offsets) try w.writeAll(", large offsets");
        if (o.row_groups) |groups| try w.print(", groups {any}", .{groups});
        if (o.rows) |ranges| for (ranges) |range| try w.print(", {d}:{d}-{d}", .{ range.group, range.start, range.end });
        for (o.filter) |term| try w.print(", field {?d} column {?d} {any}", .{ term.field, term.column, term.op });
        if (o.gather) try w.writeAll(", gathered");
        return out.written();
    }
};

/// Marks some of the leaves of a type, and says whether it marked any. A map keeps some leaves
/// of its keys and some of its values, or none.
fn markLeaves(case: *Case, schema: *const arrow.Schema, kept: []bool) bool {
    if (schema.n_children == 0) {
        kept[0] = case.random.boolean();
        return kept[0];
    }
    const map = std.mem.span(schema.format.?)[1] == 'm';
    const parent = if (map) schema.children.?[0] else schema;
    var any = false;
    var every = true;
    var first: usize = 0;
    for (parent.children.?[0..@intCast(parent.n_children)]) |child| {
        const leaves = kept[first..][0..cells.leafCount(child)];
        const some = markLeaves(case, child, leaves);
        any = any or some;
        every = every and some;
        first += leaves.len;
    }
    if (map and any and !every) @memset(kept, true);
    return any;
}

/// Some of the row groups, in any order.
fn chooseGroups(case: *Case, reader: *const zparq.Reader) ![]const usize {
    const groups = try case.arena.alloc(usize, reader.metadata.row_groups.len);
    for (groups, 0..) |*group, i| group.* = i;
    case.random.shuffle(usize, groups);
    return groups[0..case.random.uintAtMost(usize, groups.len)];
}

/// Ranges of rows that do not overlap, in the order of the file or in any other.
fn chooseRows(case: *Case, reader: *const zparq.Reader) ![]const zparq.RowRange {
    var ranges: std.ArrayList(zparq.RowRange) = .empty;
    for (reader.metadata.row_groups, 0..) |group, g| {
        const rows: u64 = @intCast(group.num_rows);
        var row: u64 = 0;
        while (row < rows and !case.oneIn(6)) {
            const start = row + case.random.uintLessThan(u64, rows - row);
            row = start + 1 + case.random.uintLessThan(u64, rows - start);
            try ranges.append(case.arena, .{ .group = g, .start = start, .end = row });
        }
    }
    if (case.random.boolean()) case.random.shuffle(zparq.RowRange, ranges.items);
    return ranges.items;
}

/// The rows that a stream with these options has to choose from, in their order.
fn rowsOf(case: *Case, reader: *const zparq.Reader, options: zparq.RecordBatchReaderOptions) ![]const usize {
    const all = case.source.rows;
    var rows: std.ArrayList(usize) = .empty;
    if (options.rows) |ranges| {
        for (ranges) |range| try rows.appendSlice(case.arena, all[firstRow(reader, range.group)..][@intCast(range.start)..@intCast(range.end)]);
    } else if (options.row_groups) |groups| {
        for (groups) |group| try rows.appendSlice(case.arena, all[firstRow(reader, group)..firstRow(reader, group + 1)]);
    } else return all;
    return rows.items;
}

/// The rows of a file before row group `group`.
pub fn firstRow(reader: *const zparq.Reader, group: usize) usize {
    var row: usize = 0;
    for (reader.metadata.row_groups[0..group]) |before| row += @intCast(before.num_rows);
    return row;
}

/// A reader of `bytes`, or of a file that holds them somewhere.
fn open(case: *Case, bytes: []const u8) !zparq.Reader {
    if (case.random.boolean()) return zparq.openBuffer(case.gpa, bytes, .{});
    const start = case.usually(0, 1, 100);
    try case.file.setLength(case.io, 0);
    try case.file.writePositionalAll(case.io, bytes, start);
    return zparq.openFileRegion(case.gpa, case.io, case.file, start, bytes.len, .{});
}

/// Reads a file that was written with `options`: what it states of its columns, its records
/// three times, one row group at once, and each flat column.
pub fn compare(case: *Case, bytes: []const u8, written: []const u8, options: zparq.writer.WriterOptions) !void {
    const random = case.random;
    var reader = try open(case, bytes);
    defer reader.deinit();
    const groups = reader.metadata.row_groups;
    const rows = firstRow(&reader, groups.len);
    if (rows != case.source.rows.len) return case.fail("the file has {d} rows of {d}", .{ rows, case.source.rows.len });

    try case.at("{s}statistics", .{written});
    for (0..reader.metadata.columns.len) |leaf| try statistics.compare(case, &reader, leaf, options);

    for (0..3) |i| {
        const reading = try if (i == 0) Reading.everything(case) else Reading.choose(case, &reader);
        try case.at("{s}read as records ({s})", .{ written, try reading.describe(case) });
        var stream = try RecordBatchReader.init(case.gpa, &reader, reading.options);
        defer stream.deinit();
        if (case.oneIn(4)) {
            for (0..random.uintLessThan(usize, 4)) |_| _ = stream.next() catch |err| if (err != error.OutputTooLarge) return err else break;
            stream.rewind();
        }
        try compareArrays(case, &stream, reading);
    }

    if (groups.len > 0) {
        const group = random.uintLessThan(usize, groups.len);
        var reading: Reading = try .everything(case);
        reading.rows = reading.rows[firstRow(&reader, group)..firstRow(&reader, group + 1)];
        if (random.boolean()) reading.fields = reading.fields[random.uintLessThan(usize, reading.fields.len)..];
        const some = reading.fields.len < case.source.fields.len;
        try case.at("{s}row group {d} read at once", .{ written, group });
        var read = if (some) try zparq.readRowGroupFields(case.gpa, &reader, group, reading.fields) else try zparq.readRowGroup(case.gpa, &reader, group);
        defer read.deinit();
        try compareTypes(case, &read.schema, reading);
        try compareRows(case, &read.schema, &read.array, reading, 0);
    }

    var cursor: ?zparq.ColumnCursor = null;
    defer if (cursor) |*one| one.deinit();
    for (reader.metadata.columns, 0..) |column, leaf| {
        if (column.max_repetition_level != 0 or column.max_definition_level > 1) continue;
        try case.at("{s}column {d} read by a cursor", .{ written, leaf });
        if (try cursorHash(case, &reader, &cursor, leaf) != try columnHash(case, &reader, leaf)) return case.fail("differs from the column read whole", .{});
        if (column.path.len > 1 or !cells.isPrimitive(case.source.leaves[leaf].schema) or groups.len == 0) continue;
        const group = random.uintLessThan(usize, groups.len);
        try case.at("{s}column {d} of group {d} exported", .{ written, leaf, group });
        var batch = try reader.readColumn(case.gpa, group, leaf, .{});
        defer batch.deinit(case.gpa);
        try compareExport(case, &batch, case.source.leaves[leaf].field, case.source.rows[firstRow(&reader, group)..firstRow(&reader, group + 1)]);
    }
}

/// Takes the arrays of a stream, and compares each with the source, some of them only after
/// others have been read.
pub fn compareArrays(case: *Case, stream: anytype, reading: Reading) !void {
    const random = case.random;
    var schema = try stream.arrowSchema();
    defer schema.release.?(&schema);
    try compareTypes(case, &schema, reading);
    const Held = struct { array: arrow.Array, first: usize };
    var held: [3]?Held = @splat(null);
    defer for (&held) |*slot| if (slot.*) |*one| one.array.release.?(&one.array);
    var first: usize = 0;
    while (true) {
        var array = (stream.nextArray() catch |err| {
            // A record may be larger than the smallest batch.
            if (@as(anyerror, err) == error.OutputTooLarge and reading.options.max_output_bytes < 8 << 20) return;
            return err;
        }) orelse break;
        const slot = &held[random.uintLessThan(usize, held.len)];
        const keeps = case.oneIn(3);
        defer if (!keeps) array.release.?(&array);
        if (@TypeOf(stream) == *RecordBatchReader) {
            // The stream names the first and the last row of the batch.
            const range = stream.batchRange();
            const before = firstRow(stream.reader, range.group);
            const rows = reading.rows[@min(first, reading.rows.len)..@min(first + @as(usize, @intCast(array.length)), reading.rows.len)];
            if (rows.len == 0 or rows[0] != before + range.start or rows[rows.len - 1] + 1 != before + range.end) return case.fail("batch at row {d} names rows {d} to {d} of group {d}", .{ first, range.start, range.end, range.group });
        }
        if (slot.*) |*one| {
            try compareRows(case, &schema, &one.array, reading, one.first);
            one.array.release.?(&one.array);
            slot.* = null;
        }
        if (keeps) slot.* = .{ .array = array, .first = first } else try compareRows(case, &schema, &array, reading, first);
        first += @intCast(array.length);
    }
    if (first != reading.rows.len) return case.fail("{d} rows of {d}", .{ first, reading.rows.len });
    for (&held) |*slot| if (slot.*) |*one| try compareRows(case, &schema, &one.array, reading, one.first);
}

fn compareTypes(case: *Case, schema: *const arrow.Schema, reading: Reading) !void {
    if (schema.n_children != reading.fields.len) return case.fail("{d} fields of {d}", .{ schema.n_children, reading.fields.len });
    const options = reading.options;
    for (reading.fields, 0..) |field, k| {
        const source = case.source.typeOf(field);
        const read = schema.children.?[k];
        const equal = if (reading.typed) cells.isType(source, read) else cells.isRead(source, read, .{
            .large = options.large_offsets,
            .view = std.mem.indexOfScalar(usize, options.view_fields, field) != null,
            .dictionary = std.mem.indexOfScalar(usize, options.dictionary_fields, field) != null,
        }, reading.kept, case.source.firstLeaf(field));
        if (!equal or !std.mem.eql(u8, std.mem.span(source.name.?), std.mem.span(read.name.?))) return case.fail("field {d} ({s}) has another type ({s})", .{ field, source.format.?, read.format.? });
    }
}

/// Compares an array with the rows of `reading` from `first` on.
fn compareRows(case: *Case, schema: *const arrow.Schema, array: *const arrow.Array, reading: Reading, first: usize) !void {
    const count: usize = @intCast(array.length);
    if (count > reading.rows.len - first) return case.fail("more than the {d} rows asked for", .{reading.rows.len});
    if (array.n_children != reading.fields.len) return case.fail("{d} arrays of {d}", .{ array.n_children, reading.fields.len });
    for (reading.fields, 0..) |field, k| {
        const leaf = case.source.firstLeaf(field);
        for (reading.rows[first..][0..count], 0..) |row, i| {
            const read: Cell = .{ .schema = schema, .array = array, .index = @as(usize, @intCast(array.offset)) + i };
            if (!cells.same(case.source.cell(row, field), read.child(k), reading.kept, leaf)) return case.fail("row {d} of field {d} ({s}) differs", .{ row, field, case.source.typeOf(field).format.? });
        }
    }
}

// --- Columns ---

/// Compares the columns of a file with those of the first file, for a writer that keeps
/// physical types alone.
pub fn compareColumns(case: *Case, first: *zparq.Reader, bytes: []const u8) !void {
    var copy = try open(case, bytes);
    defer copy.deinit();
    if (copy.metadata.columns.len != first.metadata.columns.len) return case.fail("{d} columns of {d}", .{ copy.metadata.columns.len, first.metadata.columns.len });
    for (0..first.metadata.columns.len) |leaf| {
        if (try columnHash(case, first, leaf) != try columnHash(case, &copy, leaf)) return case.fail("column {d} differs from the first file's", .{leaf});
    }
}

/// Imports a random field from one of the source's arrays, if its type allows it, and exports
/// it again.
pub fn compareImport(case: *Case) !void {
    const field = case.random.uintLessThan(usize, case.source.fields.len);
    const number = case.random.uintLessThan(usize, case.source.arrays.len);
    if (!cells.isPrimitive(case.source.typeOf(field))) return;
    try case.at("field {d} of array {d} imported and exported", .{ field, number });
    var first: usize = 0;
    for (case.source.arrays[0..number]) |before| first += @intCast(before.length);
    const array = case.source.arrays[number];
    var batch = try write.import(case, array, field);
    defer batch.deinit(case.gpa);
    try compareExport(case, &batch, field, case.source.rows[first..][0..@intCast(array.length)]);
}

/// Moves a flat column into an Arrow array, and compares it with rows of the source.
fn compareExport(case: *Case, batch: *zparq.ColumnChunk, field: usize, rows: []const usize) !void {
    var exported = try arrow.exportBatch(case.gpa, batch, "column");
    defer exported.deinit();
    if (exported.array.length != rows.len) return case.fail("{d} rows of {d}", .{ exported.array.length, rows.len });
    for (rows, 0..) |row, i| {
        const read: Cell = .{ .schema = &exported.schema, .array = &exported.array, .index = i };
        if (!cells.same(case.source.cell(row, field), read, &.{}, 0)) return case.fail("row {d} differs", .{row});
    }
}

/// A hash of a flat leaf's values and nulls over the whole file, read as whole columns.
fn columnHash(case: *Case, reader: *zparq.Reader, leaf: usize) !u64 {
    var hash: Wyhash = .init(0);
    var batch: zparq.ColumnChunk = .{};
    defer batch.deinit(case.gpa);
    for (0..reader.metadata.row_groups.len) |group| {
        try reader.readColumnInto(case.gpa, group, leaf, .{}, &batch);
        hashRows(&hash, .{ .batch = &batch, .offset = 0, .len = batch.valueCount() });
    }
    return hash.final();
}

/// The same hash from the batches of a cursor, which moves from chunk to chunk.
fn cursorHash(case: *Case, reader: *const zparq.Reader, cursor: *?zparq.ColumnCursor, leaf: usize) !u64 {
    var hash: Wyhash = .init(0);
    for (0..reader.metadata.row_groups.len) |group| {
        if (cursor.*) |*one| try one.select(group, leaf) else cursor.* = try .init(reader, group, leaf, .{ .max_rows = case.usually(65_536, 1, 90) });
        while (try cursor.*.?.next()) |view| hashRows(&hash, view);
    }
    return hash.final();
}

fn hashRows(hash: *Wyhash, view: ColumnView) void {
    const width = view.batch.physical_type.fixedWidth(view.batch.type_length);
    for (0..view.len) |i| {
        if (view.isNull(i)) {
            hash.update("N");
            continue;
        }
        switch (view.batch.physical_type) {
            .boolean => hash.update(if (view.boolean(i)) "T" else "F"),
            .byte_array => {
                const value = view.byteArray(i);
                hash.update(std.mem.asBytes(&value.len));
                hash.update(value);
            },
            else => hash.update(view.batch.valueBytes()[(view.offset + i) * width.? ..][0..width.?]),
        }
    }
}
