//! Fixtures and helpers that the suites share. The fixtures are small files that PyArrow or DuckDB
//! wrote by the recipes in `tools/fixtures.py`.
//!
//! A `Table` is columns made from slices, where an optional type makes a column with nulls, and a
//! `Typed` is an Arrow array. A `Table` has garbage below its nulls, which has to read back as zero
//! or as nothing.
//!
//! Zig 0.16 and 0.17 name some things in two ways: the members of a type's info, the conversions of
//! enums, and the repetition of a text. The helpers for these compile with both, and the formatter
//! leaves the conversions alone, since that of 0.17 would rename them to builtins that 0.16 has
//! not.

const std = @import("std");
const zparq = @import("zparq");

const cells = @import("cells.zig");
const arrow = zparq.arrow;

pub const fixtures = struct {
    pub const brotli_v1 = @embedFile("data/brotli_v1.parquet");
    pub const byte_stream_split = @embedFile("data/byte_stream_split.parquet");
    pub const case_dictionary = @embedFile("data/case_dictionary.parquet");
    pub const case_types = @embedFile("data/case_types.parquet");
    pub const delta_byte_array = @embedFile("data/delta_byte_array.parquet");
    pub const delta_fixed = @embedFile("data/delta_fixed.parquet");
    pub const delta_length_byte_array = @embedFile("data/delta_length_byte_array.parquet");
    pub const dictionary_fallback = @embedFile("data/dictionary_fallback.parquet");
    pub const pruning = @embedFile("data/pruning.parquet");
    pub const float_order = @embedFile("data/float_order.parquet");
    pub const dictionary_v2 = @embedFile("data/dictionary_v2.parquet");
    pub const empty_row_group = @embedFile("data/empty_row_group.parquet");
    pub const duckdb_flat_plain = @embedFile("data/duckdb_flat_plain.parquet");
    pub const duckdb_nullable = @embedFile("data/duckdb_nullable.parquet");
    pub const fastparquet = @embedFile("data/fastparquet.parquet");
    pub const flat_plain = @embedFile("data/flat_plain.parquet");
    pub const gzip_v1 = @embedFile("data/gzip_v1.parquet");
    pub const gzip_v2 = @embedFile("data/gzip_v2.parquet");
    pub const int96 = @embedFile("data/int96.parquet");
    pub const logical_types = @embedFile("data/logical_types.parquet");
    pub const timestamp_units = @embedFile("data/timestamp_units.parquet");
    pub const nested = @embedFile("data/nested.parquet");
    pub const nested_strings = @embedFile("data/nested_strings.parquet");
    pub const null_parents = @embedFile("data/null_parents.parquet");
    pub const struct_list = @embedFile("data/struct_list.parquet");
    pub const plain_crc = @embedFile("data/plain_crc.parquet");
    pub const snappy_v1 = @embedFile("data/snappy_v1.parquet");
    pub const snappy_v2 = @embedFile("data/snappy_v2.parquet");
    pub const zstd_v1 = @embedFile("data/zstd_v1.parquet");
    pub const zstd_v2 = @embedFile("data/zstd_v2.parquet");
};

// zig fmt: off

pub fn enumToInt(e: anytype) @typeInfo(@TypeOf(e)).@"enum".tag_type {
    return @intFromEnum(e);
}

pub fn enumFromInt(comptime E: type, raw: anytype) E {
    return @enumFromInt(raw);
}

// zig fmt: on

pub fn fixtureNames() []const [:0]const u8 {
    const info = @typeInfo(fixtures).@"struct";
    if (comptime @hasField(@TypeOf(info), "decl_names")) return info.decl_names;
    comptime var names: [info.decls.len][:0]const u8 = undefined;
    inline for (info.decls, 0..) |d, i| names[i] = d.name;
    const out = names;
    return &out;
}

pub fn errorNames(comptime Set: type) ?[]const [:0]const u8 {
    const info = @typeInfo(Set).error_set;
    if (comptime @typeInfo(@TypeOf(info)) != .optional) return info.error_names;
    const errors = info orelse return null;
    comptime var names: [errors.len][:0]const u8 = undefined;
    inline for (errors, 0..) |e, i| names[i] = e.name;
    const out = names;
    return &out;
}

pub fn expectValues(comptime T: type, expected: []align(1) const T, actual: []align(1) const T) !void {
    if (expected.len != actual.len) {
        std.debug.print("expected {d} values, found {d}\n", .{ expected.len, actual.len });
        return error.TestExpectedEqual;
    }
    for (expected, actual, 0..) |want, got, index| {
        if (!std.meta.eql(want, got)) {
            std.debug.print("value {d}: expected {any}, found {any}\n", .{ index, want, got });
            return error.TestExpectedEqual;
        }
    }
}

pub fn repeat(comptime s: []const u8, comptime n: usize) []const u8 {
    comptime {
        @setEvalBranchQuota(n * s.len * 16 + 1000);
        var out: []const u8 = "";
        for (0..n) |_| out = out ++ s;
        return out;
    }
}

pub fn whole(column: *const zparq.ColumnChunk) zparq.ColumnView {
    return .{ .batch = column, .offset = 0, .len = column.len };
}

pub fn slotsOf(column: *const zparq.ColumnChunk) zparq.ColumnView {
    return .{ .batch = column, .offset = 0, .len = column.value_count };
}

pub fn expectSameBatch(expected: *const zparq.ColumnChunk, actual: *const zparq.ColumnChunk) !void {
    try std.testing.expectEqual(expected.len, actual.len);
    try std.testing.expectEqual(expected.row_count, actual.row_count);
    try std.testing.expectEqual(expected.nullCount(), actual.nullCount());
    try std.testing.expectEqualDeep(expected.definitionLevels(), actual.definitionLevels());
    try std.testing.expectEqualDeep(expected.repetitionLevels(), actual.repetitionLevels());
    try expectSameSlots(slotsOf(expected), slotsOf(actual));
}

pub fn expectSameSlots(expected: zparq.ColumnView, actual: zparq.ColumnView) !void {
    try std.testing.expectEqual(expected.nullCount(), actual.nullCount());
    try std.testing.expectEqual(@as(?usize, null), try firstDifference(expected, actual));
}

pub fn firstDifference(expected: zparq.ColumnView, actual: zparq.ColumnView) !?usize {
    const physical = expected.batch.physical_type;
    if (physical != actual.batch.physical_type or expected.batch.type_length != actual.batch.type_length) return 0;
    const shorter = @min(expected.len, actual.len);
    const width = physical.fixedWidth(expected.batch.type_length) orelse 0;
    const one = expected.batch.valueBytes()[expected.offset * width ..][0 .. shorter * width];
    const other = actual.batch.valueBytes()[actual.offset * width ..][0 .. shorter * width];
    const all_same = width > 0 and expected.nullCount() + actual.nullCount() == 0 and std.mem.eql(u8, one, other);
    for (0..if (all_same) 0 else shorter) |slot| {
        const missing = expected.isNull(slot);
        if (missing != actual.isNull(slot)) return slot;
        const same = switch (physical) {
            .boolean => actual.boolean(slot) == (!missing and expected.boolean(slot)),
            .byte_array => std.mem.eql(u8, if (missing) "" else expected.byteArray(slot), actual.byteArray(slot)),
            else => if (missing) std.mem.allEqual(u8, other[slot * width ..][0..width], 0) else std.mem.eql(u8, one[slot * width ..][0..width], other[slot * width ..][0..width]),
        };
        if (!same) return slot;
    }
    return if (expected.len == actual.len) null else shorter;
}

pub fn expectColumns(reader: *zparq.Reader, columns: []const zparq.ColumnChunk) !void {
    var offset: usize = 0;
    for (reader.metadata.row_groups, 0..) |group, index| {
        const rows: usize = @intCast(group.num_rows);
        for (columns, 0..) |*expected, column| {
            var actual = try reader.readColumn(std.testing.allocator, index, column, .{});
            defer actual.deinit(std.testing.allocator);
            if (rows == expected.row_count) try expectSameBatch(expected, &actual) else try expectSameSlots(.{ .batch = expected, .offset = offset, .len = rows }, whole(&actual));
        }
        offset += rows;
    }
    try std.testing.expectEqual(columns[0].row_count, offset);
    try std.testing.expectEqual(@as(i64, @intCast(offset)), reader.metadata.num_rows);
}

pub fn writeLeaves(allocator: std.mem.Allocator, sink: *std.Io.Writer, schema: []const zparq.metadata.SchemaNode, options: zparq.writer.WriterOptions, leaves: []const zparq.ColumnChunk) !void {
    var writer = try zparq.writer.Writer.initSchema(allocator, sink, schema, options);
    defer writer.deinit();
    try writer.beginRowGroup(leaves[0].row_count);
    for (leaves) |*leaf| {
        try writer.appendLeaf(leaf);
        try writer.endColumn();
    }
    try writer.finish();
}

pub const Table = struct {
    fields: []zparq.writer.Field,
    columns: []zparq.ColumnChunk,

    pub const one_group = std.math.maxInt(usize);
    const most_columns = 9;

    pub fn of(arena: std.mem.Allocator, values: anytype) !Table {
        const names = comptime std.meta.fieldNames(@TypeOf(values));
        const table: Table = .{ .fields = try arena.alloc(zparq.writer.Field, names.len), .columns = try arena.alloc(zparq.ColumnChunk, names.len) };
        inline for (names, 0..) |name, i| {
            const given = @field(values, name);
            table.columns[i] = try columnOf(arena, std.meta.Elem(@TypeOf(given)), given);
            table.fields[i] = fieldOf(name, &table.columns[i]);
        }
        return table;
    }

    pub fn read(arena: std.mem.Allocator, bytes: []const u8) !Table {
        var reader = try zparq.openBuffer(arena, bytes, .{});
        defer reader.deinit();
        const leaves = reader.metadata.columns;
        const table: Table = .{ .fields = try arena.alloc(zparq.writer.Field, leaves.len), .columns = try arena.alloc(zparq.ColumnChunk, leaves.len) };
        for (leaves, table.fields, table.columns, 0..) |leaf, *field, *column, index| {
            column.* = try reader.readColumn(arena, 0, index, .{});
            field.* = fieldOf(try arena.dupe(u8, leaf.path[0]), column);
        }
        return table;
    }

    fn fieldOf(name: []const u8, column: *const zparq.ColumnChunk) zparq.writer.Field {
        return .{ .name = name, .physical_type = column.physical_type, .type_length = column.type_length, .nullable = column.max_definition_level > 0 };
    }

    pub fn part(table: Table, start: usize, end: usize) Table {
        return .{ .fields = table.fields[start..end], .columns = table.columns[start..end] };
    }

    pub fn views(table: Table, storage: *[most_columns]zparq.ColumnView, offset: usize, len: usize) []zparq.ColumnView {
        for (storage[0..table.columns.len], table.columns) |*view, *column| view.* = .{ .batch = column, .offset = offset, .len = len };
        return storage[0..table.columns.len];
    }

    pub fn write(allocator: std.mem.Allocator, sink: *std.Io.Writer, table: Table, options: zparq.writer.WriterOptions, group_rows: usize) !void {
        var writer = try zparq.writer.Writer.init(allocator, sink, table.fields, options);
        defer writer.deinit();
        const rows = table.columns[0].len;
        var storage: [most_columns]zparq.ColumnView = undefined;
        var start: usize = 0;
        while (start < rows) : (start +|= group_rows) try writer.writeBatch(table.views(&storage, start, @min(group_rows, rows - start)));
        try writer.finish();
    }

    pub fn file(table: Table, options: zparq.writer.WriterOptions, group_rows: usize) ![]u8 {
        var output: std.Io.Writer.Allocating = .init(std.testing.allocator);
        defer output.deinit();
        try write(std.testing.allocator, &output.writer, table, options, group_rows);
        return output.toOwnedSlice();
    }
};

pub fn columnOf(arena: std.mem.Allocator, comptime T: type, values: []const T) !zparq.ColumnChunk {
    const nullable = @typeInfo(T) == .optional;
    const Value = if (nullable) std.meta.Child(T) else T;
    const bitmap = (values.len + 7) / 8;
    const physical: zparq.PhysicalType = switch (Value) {
        bool => .boolean,
        i32 => .int32,
        i64 => .int64,
        [12]u8 => .int96,
        f32 => .float,
        f64 => .double,
        []const u8 => .byte_array,
        else => .fixed_len_byte_array,
    };
    const length = if (physical == .fixed_len_byte_array) @sizeOf(Value) else 0;
    var column: zparq.ColumnChunk = .{ .physical_type = physical, .type_length = length, .max_definition_level = @intFromBool(nullable), .len = values.len, .value_count = values.len, .row_count = values.len };
    if (nullable) try column.validity_bits.appendNTimes(arena, 0, bitmap);
    if (Value == bool) try column.value_bytes.appendNTimes(arena, 0, bitmap);
    if (Value == []const u8) try column.offsets.append(arena, 0);
    const copied = !nullable and Value != bool and Value != []const u8;
    if (copied) try column.value_bytes.appendSlice(arena, std.mem.sliceAsBytes(values));
    for (values[0..if (copied) 0 else values.len], 0..) |given, i| {
        const value: ?Value = given;
        const bit = @as(u8, 1) << @intCast(i % 8);
        if (nullable) {
            if (value == null) column.null_slots += 1 else column.validity_bits.items[i / 8] |= bit;
        }
        if (Value == bool) {
            if (value orelse true) column.value_bytes.items[i / 8] |= bit;
        } else if (Value == []const u8) {
            try column.bytes.appendSlice(arena, value orelse "");
            try column.offsets.append(arena, @intCast(column.bytes.items.len));
        } else {
            const below_a_null: [@sizeOf(Value)]u8 = @splat(0xa5);
            try column.value_bytes.appendSlice(arena, if (value) |present| std.mem.asBytes(&present) else &below_a_null);
        }
    }
    column.null_entries = column.null_slots;
    return column;
}

pub fn validAt(array: *const arrow.Array, index: usize) bool {
    return cells.bitAt(@ptrCast(array.buffers.?[0] orelse return true), index);
}

pub const Typed = struct {
    schema: arrow.Schema,
    array: arrow.Array,

    pub const nullable = 2;
    pub const Rest = struct { flags: i64 = 0, metadata: ?[*]const u8 = null, nulls: i64 = 0, offset: i64 = 0, children: []const *Typed = &.{} };

    pub fn make(arena: std.mem.Allocator, format: [*:0]const u8, name: [*:0]const u8, length: usize, buffers: []const ?*const anyopaque, rest: Rest) !*Typed {
        const schemas = try arena.alloc(*arrow.Schema, rest.children.len);
        const arrays = try arena.alloc(*arrow.Array, rest.children.len);
        for (rest.children, schemas, arrays) |child, *schema, *array| {
            schema.* = &child.schema;
            array.* = &child.array;
        }
        const typed = try arena.create(Typed);
        typed.* = .{
            .schema = .{ .format = format, .name = name, .metadata = rest.metadata, .flags = rest.flags, .n_children = @intCast(schemas.len), .children = schemas.ptr },
            .array = .{ .length = @intCast(length), .null_count = rest.nulls, .offset = rest.offset, .n_buffers = @intCast(buffers.len), .buffers = (try arena.dupe(?*const anyopaque, buffers)).ptr, .n_children = @intCast(arrays.len), .children = arrays.ptr },
        };
        return typed;
    }

    pub fn table(arena: std.mem.Allocator, length: usize, columns: []const *Typed) !*Typed {
        return make(arena, "+s", "", length, &.{null}, .{ .children = columns });
    }

    pub fn texts(arena: std.mem.Allocator, format: [*:0]const u8, name: [*:0]const u8, values: []const ?[]const u8) !*Typed {
        const validity = try arena.alloc(u8, values.len / 8 + 1);
        const views = try arena.alloc(cells.View, values.len);
        const ends = try arena.alloc(i32, values.len + 1);
        const wide_ends = try arena.alloc(i64, values.len + 1);
        for ([_][]u8{ validity, std.mem.sliceAsBytes(views), std.mem.sliceAsBytes(ends), std.mem.sliceAsBytes(wide_ends) }) |bytes| @memset(bytes, 0);
        var data: std.ArrayList(u8) = .empty;
        var nulls: i64 = 0;
        for (values, views, 0..) |value, *view, i| {
            const bytes = value orelse "";
            validity[i / 8] |= @as(u8, @intFromBool(value != null)) << @intCast(i % 8);
            nulls += @intFromBool(value == null);
            view.length = @intCast(bytes.len);
            view.offset = @intCast(data.items.len);
            if (bytes.len > cells.View.inlined) view.prefix = bytes[0..4].* else {
                view.offset = 0;
                @memcpy(std.mem.asBytes(view)[4..][0..bytes.len], bytes);
            }
            try data.appendSlice(arena, bytes);
            ends[i + 1] = @intCast(data.items.len);
            wide_ends[i + 1] = ends[i + 1];
        }
        const sizes = try arena.dupe(i64, &.{ends[values.len]});
        const buffers: []const ?*const anyopaque = switch (format[0]) {
            'v' => &.{ validity.ptr, views.ptr, data.items.ptr, sizes.ptr },
            'U', 'Z' => &.{ validity.ptr, wide_ends.ptr, data.items.ptr },
            else => &.{ validity.ptr, ends.ptr, data.items.ptr },
        };
        return make(arena, format, name, values.len, buffers, .{ .flags = nullable, .nulls = nulls });
    }

    pub const in_two_buffers = [_]?[]const u8{ "abc", null, "0123456789abcdefgh", "SECOND-buffer-value" };

    pub fn viewsOfTwoBuffers(arena: std.mem.Allocator, format: [*:0]const u8, name: [*:0]const u8) !*Typed {
        const first = in_two_buffers[2].?;
        const second = "xxxxx" ++ in_two_buffers[3].?;
        const views = [_]cells.View{
            .{ .length = 3, .prefix = "abc\x00".*, .buffer = 0, .offset = 0 },
            .{ .length = 0, .prefix = @splat(0), .buffer = 0, .offset = 0 },
            .{ .length = first.len, .prefix = first[0..4].*, .buffer = 0, .offset = 0 },
            .{ .length = second.len - 5, .prefix = second[5..9].*, .buffer = 1, .offset = 5 },
        };
        return make(arena, format, name, views.len, &.{ &[_]u8{0b1101}, (try arena.dupe(cells.View, &views)).ptr, first.ptr, second, &[_]i64{ first.len, second.len } }, .{ .flags = nullable, .nulls = 1 });
    }
};
