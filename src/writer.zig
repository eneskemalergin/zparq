//! The three writers, the pages that they make, and the statistics of both.
//!
//! A writer borrows its sink until `deinit`, and its input for one call. Input that is refused
//! before any of it is taken leaves the writer usable. Every other error ends it, and the file has
//! no footer then. `finish` writes the footer and flushes, and `deinit` only frees.
//!
//! No writer holds rows but those of its open pages. A `ChunkWriter` makes the pages of one column
//! chunk. Where a page ends depends on the limits and not on how the rows arrive, so the same rows
//! make the same file. A finished page waits, compressed, until its place in the file is known:
//! after the dictionary of its chunk and after the chunks before it.

const std = @import("std");

const arrow = @import("arrow.zig");
const bits = @import("bits.zig");
const codec = @import("codec.zig");
const compat = @import("compat.zig");
const encodings = @import("encodings.zig");
const metadata = @import("metadata.zig");
const reader = @import("reader.zig");
const thrift = @import("thrift.zig");

const Compact = thrift.Writer;

pub const Field = struct {
    name: []const u8,
    physical_type: metadata.PhysicalType,
    type_length: u32 = 0,
    nullable: bool = true,
    utf8: bool = false,
};

pub const DictionaryPolicy = enum { off, byte_arrays, all, auto };

pub const PageVersion = enum { v1, v2 };

pub const IntegerEncoding = enum { plain, delta_binary_packed, byte_stream_split, auto };

pub const ByteArrayEncoding = enum { plain, delta_length_byte_array, delta_byte_array, auto };

pub const FloatEncoding = enum { plain, byte_stream_split, auto };

pub const FixedLenEncoding = enum { plain, delta_byte_array, byte_stream_split, auto };

pub const BooleanEncoding = enum { plain, rle, auto };

pub const ColumnOptions = struct {
    path: []const u8,
    encoding: ?metadata.Encoding = null,
    dictionary: ?bool = null,
    compression: ?metadata.Codec = null,
    compression_level: ?i32 = null,
};

pub const Encodings = struct {
    integer: IntegerEncoding = .plain,
    byte_array: ByteArrayEncoding = .plain,
    float: FloatEncoding = .plain,
    fixed_len_byte_array: FixedLenEncoding = .plain,
    boolean: BooleanEncoding = .plain,

    pub const auto: Encodings = .{ .integer = .auto, .byte_array = .auto, .float = .auto, .fixed_len_byte_array = .auto, .boolean = .auto };
};

pub const WriterOptions = struct {
    compression: metadata.Codec = .zstd,
    compression_level: ?i32 = null,
    page_version: PageVersion = .v1,
    encodings: Encodings = .{},
    dictionary: DictionaryPolicy = .auto,
    columns: []const ColumnOptions = &.{},
    sorting_columns: []const metadata.SortingColumn = &.{},
    max_dictionary_page_bytes: usize = 1024 * 1024,
    coalesce_pages: bool = false,
    max_page_rows: usize = 8192,
    max_page_bytes: usize = 1024 * 1024,
    max_row_groups: usize = 65_536,
    max_footer_bytes: usize = 64 * 1024 * 1024,
    checksums: bool = true,
    statistics: bool = true,
    page_index: bool = true,
    truncate_bounds: ?usize = null,
    max_bound_bytes: usize = 4096,
};

pub const WriteError = ChunkError || error{ InvalidSchema, InvalidOptions, InvalidBatch, InvalidState, RowCountMismatch, UnsupportedType, UnsupportedNesting };

pub const Writer = struct {
    arena: std.heap.ArenaAllocator,
    schema: []const metadata.SchemaNode,
    leaves: []const metadata.Column,
    columns: []Leaf,
    output: FileOutput,
    state: enum { ready, group, failed, finished } = .ready,
    group_rows: u64 = 0,
    column: usize = 0,
    chunk: ChunkWriter = .{},
    plain: std.ArrayList(u8) = .empty,
    key_values: std.ArrayList(metadata.KeyValue) = .empty,

    pub fn init(allocator: std.mem.Allocator, sink: *std.Io.Writer, fields: []const Field, options: WriterOptions) WriteError!Writer {
        var arena = std.heap.ArenaAllocator.init(allocator);
        errdefer arena.deinit();
        if (fields.len > std.math.maxInt(i32)) return error.InvalidSchema;
        const schema = try arena.allocator().alloc(metadata.SchemaNode, fields.len + 1);
        schema[0] = .{ .name = "schema", .num_children = @intCast(fields.len) };
        var names: std.StringHashMapUnmanaged(void) = .empty;
        defer names.deinit(allocator);
        for (fields, schema[1..]) |field, *node| {
            const again = (try names.getOrPut(allocator, field.name)).found_existing;
            if (again or field.name.len == 0 or (field.utf8 and field.physical_type != .byte_array)) return error.InvalidSchema;
            node.* = .{ .name = field.name, .physical_type = field.physical_type, .repetition = if (field.nullable) .optional else .required };
            if (field.utf8) node.converted_type = .utf8;
            if (field.physical_type == .fixed_len_byte_array) node.type_length = std.math.cast(i32, field.type_length) orelse return error.InvalidSchema;
        }
        return open(&arena, sink, schema, options);
    }

    pub fn initSchema(allocator: std.mem.Allocator, sink: *std.Io.Writer, schema: []const metadata.SchemaNode, options: WriterOptions) WriteError!Writer {
        if (schema.len == 0 or !schema[0].isGroup()) return error.InvalidSchema;
        for (schema) |node| if (node.logical_type) |logical| {
            const fits = switch (logical) {
                .float16 => node.physical_type == .fixed_len_byte_array and node.type_length == 2,
                .uuid => node.physical_type == .fixed_len_byte_array and node.type_length == 16,
                .@"enum", .json, .bson => node.physical_type == .byte_array,
                else => true,
            };
            _ = try logicalId(logical);
            if (!fits) return error.InvalidSchema;
        };
        var arena = std.heap.ArenaAllocator.init(allocator);
        errdefer arena.deinit();
        return open(&arena, sink, schema, options);
    }

    fn open(arena: *std.heap.ArenaAllocator, sink: *std.Io.Writer, schema: []const metadata.SchemaNode, options: WriterOptions) WriteError!Writer {
        const most = std.math.maxInt(i32);
        if (options.max_page_rows == 0 or options.max_page_rows > most or options.max_page_bytes > most) return error.InvalidOptions;
        if (options.max_dictionary_page_bytes == 0 or options.max_dictionary_page_bytes > most or options.truncate_bounds == 0) return error.InvalidOptions;
        const leaves = metadata.buildColumns(arena.allocator(), schema, .{}) catch |err| return if (err == error.OutOfMemory) error.OutOfMemory else error.InvalidSchema;
        if (leaves.len == 0) return error.InvalidSchema;
        const columns = try arena.allocator().alloc(Leaf, leaves.len);
        for (columns, leaves) |*column, leaf| {
            column.* = try .of(schema[leaf.node], leaf, options);
            if (options.max_page_bytes < 14 + @max(4, column.width() orelse 4)) return error.InvalidOptions;
        }
        for (options.columns, 0..) |column, i| {
            for (options.columns[0..i]) |earlier| if (std.mem.eql(u8, earlier.path, column.path)) return error.InvalidOptions;
            const index = metadata.findColumn(leaves, column.path) orelse return error.InvalidOptions;
            if (metadata.findColumn(leaves[index + 1 ..], column.path) != null) return error.InvalidOptions;
            try columns[index].set(column, options);
        }
        for (options.sorting_columns) |sorting| if (sorting.column >= leaves.len) return error.InvalidOptions;
        var output: FileOutput = try .init(arena.child_allocator, sink, options, columns);
        errdefer output.deinit();
        try output.write(&.{"PAR1"});
        return .{ .arena = arena.*, .schema = schema, .leaves = leaves, .columns = columns, .output = output };
    }

    pub fn deinit(writer: *Writer) void {
        const allocator = writer.output.allocator;
        for (writer.key_values.items) |pair| {
            allocator.free(pair.key);
            if (pair.value) |value| allocator.free(value);
        }
        writer.key_values.deinit(allocator);
        writer.plain.deinit(allocator);
        writer.chunk.deinit(allocator);
        writer.output.deinit();
        writer.arena.deinit();
        writer.* = undefined;
    }

    pub fn setKeyValue(writer: *Writer, key: []const u8, value: ?[]const u8) WriteError!void {
        const allocator = writer.output.allocator;
        if (writer.state != .ready and writer.state != .group) return error.InvalidState;
        const text = value orelse "";
        if (!bits.isUtf8(key) or !bits.isUtf8(text)) return error.InvalidOptions;
        if (key.len +| text.len > writer.output.options.max_footer_bytes) return error.FooterTooLarge;
        const copied = if (value != null) try allocator.dupe(u8, text) else null;
        errdefer if (copied) |bytes| allocator.free(bytes);
        for (writer.key_values.items) |*pair| if (std.mem.eql(u8, pair.key, key)) {
            if (pair.value) |old| allocator.free(old);
            pair.value = copied;
            return;
        };
        const name = try allocator.dupe(u8, key);
        errdefer allocator.free(name);
        try writer.key_values.append(allocator, .{ .key = name, .value = copied });
    }

    pub fn beginRowGroup(writer: *Writer, rows: u64) WriteError!void {
        if (writer.state != .ready) return error.InvalidState;
        if (rows == 0 or rows > std.math.maxInt(i64)) return error.RowCountMismatch;
        try writer.output.reserveGroup(writer.columns.len);
        writer.group_rows = rows;
        writer.column = 0;
        writer.chunk.begin(&writer.output, writer.columns[0], true, rows);
        writer.state = .group;
    }

    pub fn appendColumn(writer: *Writer, view: reader.ColumnView) WriteError!void {
        if (writer.state != .group) return error.InvalidState;
        try checkView(writer.columns[writer.column], view);
        if (view.len > writer.group_rows - writer.chunk.rows) return error.RowCountMismatch;
        errdefer writer.state = .failed;
        try writer.chunk.addView(&writer.output, view);
        if (!writer.output.options.coalesce_pages) try writer.chunk.endPage(&writer.output);
    }

    pub fn appendLeaf(writer: *Writer, batch: *const reader.ColumnChunk) WriteError!void {
        if (writer.state != .group) return error.InvalidState;
        const leaf = writer.leaves[writer.column];
        const repetition = batch.rep_levels.items;
        const definition = batch.def_levels.items;
        const repeats = leaf.max_repetition_level > 0;
        inline for (.{ "physical_type", "max_definition_level", "max_repetition_level", "element_definition_level" }) |name| {
            if (@field(batch, name) != @field(leaf, name)) return error.InvalidBatch;
        }
        if (batch.dictionary or batch.type_length != writer.columns[writer.column].type_length or !holdsCounts(batch)) return error.InvalidBatch;
        if (batch.rowCount() > writer.group_rows - writer.chunk.rows) return error.RowCountMismatch;
        if (batch.len == 0) return;
        if (batch.row_count != if (repeats) bits.countZeroLevels(repetition) else batch.len) return error.InvalidBatch;
        if (repeats and !reader.levelsFormLists(leaf.list_definition_levels, repetition, definition, null)) return error.InvalidBatch;
        if (bits.countAtLeast(definition, leaf.max_definition_level + 1) + bits.countAtLeast(repetition, leaf.max_repetition_level + 1) != 0) return error.InvalidBatch;
        if (writer.columns[writer.column].text and !isText(.{ .batch = batch, .offset = 0, .len = batch.value_count })) return error.InvalidBatch;
        errdefer writer.state = .failed;
        if (writer.columns[writer.column].isNested()) try writer.addNested(batch) else try writer.chunk.addRows(&writer.output, .of(batch, 0, batch.len));
        if (!writer.output.options.coalesce_pages) try writer.chunk.endPage(&writer.output);
    }

    fn addNested(writer: *Writer, batch: *const reader.ColumnChunk) WriteError!void {
        const allocator = writer.output.allocator;
        const repeats = batch.max_repetition_level > 0;
        var from: usize = 0;
        var slot: usize = 0;
        while (from < batch.len) {
            var to = @min(batch.len, from + 8192);
            if (repeats) to = std.mem.indexOfScalarPos(u16, batch.rep_levels.items, to, 0) orelse batch.len;
            const definition = batch.def_levels.items[from..to];
            const repetition: []const u16 = if (repeats) batch.rep_levels.items[from..to] else &.{};
            const slots = bits.countAtLeast(definition, batch.element_definition_level);
            const values = bits.countAtLeast(definition, batch.max_definition_level);
            writer.plain.clearRetainingCapacity();
            switch (batch.physical_type) {
                .boolean => for (slot..slot + slots) |i| {
                    if (!batch.isNull(i)) try writer.plain.append(allocator, @intFromBool(batch.boolean(i)));
                },
                .byte_array => for (slot..slot + slots) |i| if (!batch.isNull(i)) {
                    const value = batch.byteArray(i);
                    if (value.len > std.math.maxInt(i32)) return error.PageTooLarge;
                    const out = try writer.plain.addManyAsSlice(allocator, 4 + value.len);
                    std.mem.writeInt(u32, out[0..4], @intCast(value.len), .little);
                    @memcpy(out[4..], value);
                },
                else => |physical| {
                    const width = physical.fixedWidth(batch.type_length).?;
                    const out = try writer.plain.addManyAsSlice(allocator, values * width);
                    const run = batch.valueBytes()[slot * width ..][0 .. slots * width];
                    if (slots == values) @memcpy(out, run) else packPresent(out, run, width, batch.validity_bits.items, slot, slots);
                },
            }
            try writer.chunk.addRecords(&writer.output, .{ .definition = definition, .repetition = repetition, .rows = if (repeats) bits.countZeroLevels(repetition) else definition.len, .values = values, .plain = writer.plain.items });
            slot += slots;
            from = to;
        }
    }

    pub fn endColumn(writer: *Writer) WriteError!void {
        if (writer.state != .group) return error.InvalidState;
        if (writer.chunk.rows != writer.group_rows) return error.RowCountMismatch;
        errdefer writer.state = .failed;
        try writer.chunk.finish(&writer.output);
        writer.columns[writer.column].learned = writer.chunk.leaf.learned;
        writer.output.emptyStore();
        writer.column += 1;
        if (writer.column == writer.columns.len) {
            try writer.output.endGroup(writer.group_rows, writer.columns.len);
            writer.state = .ready;
        } else writer.chunk.begin(&writer.output, writer.columns[writer.column], true, writer.group_rows);
    }

    pub fn writeBatch(writer: *Writer, columns: []const reader.ColumnView) WriteError!void {
        if (writer.state != .ready) return error.InvalidState;
        if (columns.len != writer.columns.len) return error.InvalidBatch;
        for (columns) |column| if (column.len != columns[0].len) return error.RowCountMismatch;
        if (columns[0].len == 0) return;
        try writer.beginRowGroup(columns[0].len);
        errdefer writer.state = .failed;
        for (columns) |column| {
            try writer.appendColumn(column);
            try writer.endColumn();
        }
    }

    pub fn finish(writer: *Writer) WriteError!void {
        if (writer.state != .ready) return error.InvalidState;
        errdefer writer.state = .failed;
        const out = &writer.output;
        try writer.writeIndexes();
        var rows: u64 = 0;
        for (out.groups.items) |group| rows +|= group.rows;
        if (rows > std.math.maxInt(i64)) return error.FooterTooLarge;
        var buffer: [256]u8 = undefined;
        var counted: std.Io.Writer.Discarding = .init(&buffer);
        try writer.writeFooter(&counted.writer, rows);
        const size = std.math.cast(u32, counted.fullCount()) orelse return error.FooterTooLarge;
        if (size > out.options.max_footer_bytes) return error.FooterTooLarge;
        out.header.clearRetainingCapacity();
        try out.header.ensureTotalCapacityPrecise(size);
        try writer.writeFooter(&out.header.writer, rows);
        try out.write(&.{ out.header.written(), &std.mem.toBytes(std.mem.nativeToLittle(u32, size)), "PAR1" });
        try out.sink.flush();
        writer.state = .finished;
    }

    fn writeFooter(writer: *const Writer, sink: *std.Io.Writer, rows: u64) WriteError!void {
        const out = &writer.output;
        var compact: Compact = .{ .out = sink };
        const c = &compact;
        try c.put(1, @as(i32, 1));
        try c.list(2, writer.schema.len, .@"struct");
        for (writer.schema) |node| try writeSchemaNode(c, node);
        try c.put(3, rows);
        try c.list(4, out.groups.items.len, .@"struct");
        for (out.groups.items, 0..) |group, g| {
            const count = writer.columns.len;
            try c.list(1, count, .@"struct");
            for (writer.columns, writer.leaves, out.chunks.items[g * count ..][0..count]) |leaf, column, chunk| try writer.writeChunk(c, leaf, column, chunk);
            try c.put(2, group.bytes);
            try c.put(3, group.rows);
            if (out.options.sorting_columns.len > 0) try c.list(4, out.options.sorting_columns.len, .@"struct");
            for (out.options.sorting_columns) |sorting| {
                try c.put(1, @as(i32, @intCast(sorting.column)));
                try c.put(2, sorting.descending);
                try c.put(3, sorting.nulls_first);
                try c.stop();
            }
            try c.stop();
        }
        if (writer.key_values.items.len > 0) try c.list(5, writer.key_values.items.len, .@"struct");
        for (writer.key_values.items) |pair| {
            try c.put(1, pair.key);
            try c.put(2, pair.value);
            try c.stop();
        }
        try c.put(6, "zparq version " ++ @import("build_options").version);
        if ((out.options.statistics or out.options.page_index) and writer.hasOrders()) {
            try c.list(7, writer.columns.len, .@"struct");
            for (writer.columns) |leaf| {
                try c.field(if (leaf.order == .ieee) 2 else 1, .@"struct");
                try c.stop();
                try c.stop();
            }
        }
        try c.stop();
    }

    fn writeChunk(writer: *const Writer, c: *Compact, leaf: Leaf, column: metadata.Column, chunk: Chunk) WriteError!void {
        try c.put(2, chunk.offset);
        try c.field(3, .@"struct");
        try c.put(1, leaf.physical_type);
        try c.list(2, @popCount(chunk.encodings.bits), .i32);
        for (0..32) |id| if ((chunk.encodings.bits >> @intCast(id)) & 1 != 0) try c.number(@intCast(id));
        try c.list(3, column.path.len, .binary);
        for (column.path) |name| try c.string(name);
        try c.put(4, leaf.compression.codec);
        try c.put(5, chunk.values);
        try c.put(6, chunk.raw_size);
        try c.put(7, chunk.size);
        try c.put(9, chunk.data_offset);
        try c.put(11, chunk.dictionary_offset);
        if (chunk.stats) |stats| {
            try c.field(12, .@"struct");
            try c.put(3, stats.nulls);
            if (stats.max) |max| try c.put(5, writer.output.boundBytes(max));
            if (stats.min) |min| try c.put(6, writer.output.boundBytes(min));
            if (stats.max) |max| try c.put(7, max.exact);
            if (stats.min) |min| try c.put(8, min.exact);
            if (leaf.order == .ieee) try c.put(9, stats.nans);
            try c.stop();
        }
        try c.stop();
        for ([_]?Location{ chunk.offset_index, chunk.column_index }, [_]i16{ 4, 6 }) |index, id| if (index) |location| {
            try c.put(id, location.offset);
            try c.put(id + 1, location.length);
        };
        try c.stop();
    }

    fn hasOrders(writer: *const Writer) bool {
        for (writer.columns) |leaf| if (leaf.order == .none) return false;
        return true;
    }

    fn writeIndexes(writer: *Writer) WriteError!void {
        const out = &writer.output;
        for (out.chunks.items, 0..) |*chunk, i| {
            const pages = out.pages.items[chunk.first_page..][0..chunk.page_count];
            if (pages.len == 0) continue;
            chunk.offset_index = try out.place(try out.describe(writeOffsetIndex, .{pages}));
            const complete = for (pages) |page| {
                if (!page.valid) break false;
            } else true;
            if (complete) chunk.column_index = try out.place(try out.describe(writeColumnIndex, .{ out, pages, writer.columns[i % writer.columns.len].order }));
        }
    }
};

fn writeOffsetIndex(c: *Compact, pages: []const PageEntry) std.Io.Writer.Error!void {
    try c.list(1, pages.len, .@"struct");
    for (pages) |page| {
        try c.put(1, page.offset);
        try c.put(2, page.size);
        try c.put(3, page.first_row);
        try c.stop();
    }
    try c.stop();
}

fn writeColumnIndex(c: *Compact, out: *const FileOutput, pages: []const PageEntry, order: Order) std.Io.Writer.Error!void {
    try c.list(1, pages.len, .bool_true);
    for (pages) |page| try c.out.writeByte(if (page.null_page) 1 else 2);
    try c.list(2, pages.len, .binary);
    for (pages) |page| try c.string(out.boundBytes(page.lo));
    try c.list(3, pages.len, .binary);
    for (pages) |page| try c.string(out.boundBytes(page.hi));
    try c.put(4, boundaryOrder(out, pages, order));
    try c.list(5, pages.len, .i64);
    for (pages) |page| try c.number(@intCast(page.nulls));
    try c.stop();
}

fn checkView(leaf: Leaf, view: reader.ColumnView) error{ UnsupportedNesting, InvalidBatch }!void {
    const batch = view.batch;
    if (leaf.isNested() or batch.max_repetition_level != 0 or batch.max_definition_level > 1) return error.UnsupportedNesting;
    if (batch.physical_type != leaf.physical_type or view.offset > batch.value_count or view.len > batch.value_count - view.offset) return error.InvalidBatch;
    if (leaf.physical_type == .fixed_len_byte_array and leaf.type_length != batch.type_length) return error.InvalidBatch;
    if (!holdsCounts(batch) or (leaf.max_definition_level == 0 and view.nullCount() != 0)) return error.InvalidBatch;
    if (leaf.text and !isText(view)) return error.InvalidBatch;
}

fn isText(view: reader.ColumnView) bool {
    const batch = view.batch;
    if (!batch.dictionary and view.len > 0) {
        const ends = batch.offsets.items[view.offset..][0 .. view.len + 1];
        if (bits.isAscii(batch.byteArrayData()[ends[0]..ends[view.len]])) return true;
    }
    for (0..view.len) |i| if (!view.isNull(i) and !bits.isUtf8(view.byteArray(i))) return false;
    return true;
}

fn holdsCounts(batch: *const reader.ColumnChunk) bool {
    const slots = batch.value_count;
    if (batch.layout != .spaced or batch.null_slots > slots) return false;
    if (batch.null_slots > 0 and batch.validity_bits.items.len < (slots +| 7) / 8) return false;
    if (batch.definitionLevels()) |levels| {
        if (levels.len != batch.len or bits.countAtLeast(levels, batch.element_definition_level) != slots) return false;
    } else if (batch.len != slots) return false;
    if (batch.repetitionLevels()) |levels| if (levels.len != batch.len) return false;
    if (batch.dictionary) {
        const ends = batch.dict_offsets.items;
        if (batch.physical_type != .byte_array or batch.value_bytes.items.len / 4 < slots or ends.len == 0) return false;
        return batch.dictionaryLen(slots) < ends.len and ends[ends.len - 1] <= batch.bytes.items.len;
    }
    return slots == 0 or switch (batch.physical_type) {
        .boolean => batch.value_bytes.items.len >= (slots +| 7) / 8,
        .byte_array => batch.offsets.items.len > slots and batch.offsets.items[slots] <= batch.bytes.items.len and bits.ascends(u32, batch.offsets.items[0 .. slots + 1]),
        else => |physical| batch.valueBytes().len / @max(1, physical.fixedWidth(batch.type_length) orelse return false) >= slots,
    };
}

fn boundaryOrder(out: *const FileOutput, pages: []const PageEntry, order: Order) i32 {
    var ascends = true;
    var descends = true;
    var previous: ?PageEntry = null;
    for (pages) |page| if (!page.null_page) {
        if (previous) |last| {
            const low = out.compareBounds(order, last.lo, page.lo);
            const high = out.compareBounds(order, last.hi, page.hi);
            ascends = ascends and low != .gt and high != .gt;
            descends = descends and low != .lt and high != .lt;
        }
        previous = page;
    };
    return if (previous == null) 0 else if (ascends) 1 else if (descends) 2 else 0;
}

fn writeSchemaNode(c: *Compact, node: metadata.SchemaNode) WriteError!void {
    const decimal: ?metadata.Decimal = if (node.logical_type) |logical| (if (logical == .decimal) logical.decimal else null) else null;
    try c.put(1, node.physical_type);
    try c.put(2, node.type_length);
    try c.put(3, node.repetition);
    try c.put(4, node.name);
    if (node.isGroup()) try c.put(5, @as(i32, @intCast(node.num_children)));
    try c.put(6, node.converted_type orelse if (node.logical_type) |logical| metadata.convertedOf(logical) else null);
    try c.put(7, node.scale orelse if (decimal) |known| known.scale else null);
    try c.put(8, node.precision orelse if (decimal) |known| known.precision else null);
    try c.put(9, node.field_id);
    if (node.logical_type) |logical| {
        try c.field(10, .@"struct");
        try c.field(try logicalId(logical), .@"struct");
        switch (logical) {
            .decimal => |known| {
                try c.put(1, known.scale);
                try c.put(2, known.precision);
            },
            .integer => |known| {
                try c.put(1, @as(i8, @bitCast(known.bit_width)));
                try c.put(2, known.signed);
            },
            .time, .timestamp => |known| {
                try c.put(1, known.adjusted_to_utc);
                try c.field(2, .@"struct");
                try c.field(switch (known.unit) {
                    .millis => 1,
                    .micros => 2,
                    .nanos => 3,
                }, .@"struct");
                try c.stop();
                try c.stop();
            },
            else => {},
        }
        try c.stop();
        try c.stop();
    }
    try c.stop();
}

fn logicalId(logical: metadata.LogicalType) error{UnsupportedType}!i16 {
    return switch (logical) {
        .string => 1,
        .map => 2,
        .list => 3,
        .@"enum" => 4,
        .decimal => 5,
        .date => 6,
        .time => 7,
        .timestamp => 8,
        .integer => 10,
        .unknown => 11,
        .json => 12,
        .bson => 13,
        .uuid => 14,
        .float16 => 15,
        else => error.UnsupportedType,
    };
}

// --- Row groups ---

pub const BufferedWriterOptions = struct {
    max_group_rows: usize = 65_536,
    max_group_bytes: usize = 64 * 1024 * 1024,
    writer: WriterOptions = .{},
};

pub const BufferedWriteError = WriteError || error{GroupTooLarge};

pub const RecordWriterOptions = struct {
    writer: WriterOptions = .{},
    max_group_rows: usize = 1 << 20,
    max_group_bytes: usize = 64 * 1024 * 1024,
};

pub const RecordWriteError = WriteError || arrow.Error || error{ GroupTooLarge, StreamFailed };

const Groups = struct {
    writer: Writer,
    chunks: []ChunkWriter,
    max_rows: usize,
    max_bytes: usize,
    base_bytes: usize,
    rows: usize = 0,
    bytes: usize,
    state: enum { open, failed, finished } = .open,

    fn init(given: Writer, options: anytype, base_bytes: usize) error{OutOfMemory}!Groups {
        var writer = given;
        errdefer writer.deinit();
        const chunks = try writer.output.allocator.alloc(ChunkWriter, writer.columns.len);
        for (chunks, writer.columns, 0..) |*chunk, leaf, i| {
            chunk.* = .{};
            chunk.begin(&writer.output, leaf, i == 0, 0);
        }
        return .{ .writer = writer, .chunks = chunks, .max_rows = options.max_group_rows, .max_bytes = options.max_group_bytes, .base_bytes = base_bytes, .bytes = base_bytes };
    }

    fn deinit(groups: *Groups) void {
        const allocator = groups.writer.output.allocator;
        for (groups.chunks) |*chunk| chunk.deinit(allocator);
        allocator.free(groups.chunks);
        groups.writer.deinit();
    }

    fn check(options: anytype) error{InvalidOptions}!void {
        if (options.max_group_rows == 0 or options.max_group_rows > std.math.maxInt(i64) or options.max_group_bytes == 0) return error.InvalidOptions;
    }

    pub fn fill(groups: *Groups, rows: usize, source: anytype) !void {
        errdefer groups.state = .failed;
        var row: usize = 0;
        var step = rows;
        while (row < rows) {
            const most = @min(step, rows - row, groups.max_rows - groups.rows);
            const block: [2]usize = if (most == 0) .{ 0, 0 } else try source.take(row, most);
            const taken, const cost = block;
            if (taken > 0 and cost <= groups.max_bytes - groups.bytes) {
                for (groups.chunks, 0..) |*chunk, leaf| try source.give(chunk, &groups.writer.output, leaf, row, taken);
                groups.rows += taken;
                groups.bytes += cost;
                row += taken;
                continue;
            }
            step = taken / 2;
            if (step > 0) continue;
            if (groups.rows == 0) return error.GroupTooLarge;
            step = 2 * groups.rows;
            try groups.flush();
        }
    }

    fn setKeyValue(groups: *Groups, key: []const u8, value: ?[]const u8) WriteError!void {
        if (groups.state != .open) return error.InvalidState;
        try groups.writer.setKeyValue(key, value);
    }

    fn flush(groups: *Groups) WriteError!void {
        if (groups.state != .open) return error.InvalidState;
        if (groups.rows == 0) return;
        errdefer groups.state = .failed;
        const out = &groups.writer.output;
        try out.reserveGroup(groups.chunks.len);
        for (groups.chunks) |*chunk| {
            try chunk.finish(out);
            chunk.release(out.allocator);
        }
        try out.endGroup(groups.rows, groups.chunks.len);
        for (groups.chunks, 0..) |*chunk, i| chunk.begin(out, chunk.leaf, i == 0, groups.rows);
        groups.rows = 0;
        groups.bytes = groups.base_bytes;
    }

    fn finish(groups: *Groups) WriteError!void {
        try groups.flush();
        errdefer groups.state = .failed;
        try groups.writer.finish();
        groups.state = .finished;
    }
};

pub const BufferedWriter = struct {
    groups: Groups,

    pub fn init(allocator: std.mem.Allocator, sink: *std.Io.Writer, fields: []const Field, options: BufferedWriterOptions) BufferedWriteError!BufferedWriter {
        try Groups.check(options);
        var base: usize = 0;
        var row: usize = 0;
        for (fields) |field| {
            const variable = field.physical_type == .byte_array;
            if (variable) base +|= 4;
            row +|= 1 + (field.physical_type.fixedWidth(field.type_length) orelse if (variable) @as(usize, 4) else 1);
        }
        if (row +| base > options.max_group_bytes) return error.InvalidOptions;
        return .{ .groups = try .init(try .init(allocator, sink, fields, options.writer), options, base) };
    }

    pub fn deinit(buffered: *BufferedWriter) void {
        buffered.groups.deinit();
        buffered.* = undefined;
    }

    pub fn writeBatch(buffered: *BufferedWriter, views: []const reader.ColumnView) BufferedWriteError!void {
        const groups = &buffered.groups;
        if (groups.state != .open) return error.InvalidState;
        if (views.len != groups.chunks.len) return error.InvalidBatch;
        for (views, groups.writer.columns) |view, leaf| {
            if (view.len != views[0].len) return error.RowCountMismatch;
            try checkView(leaf, view);
        }
        try groups.fill(views[0].len, Views{ .views = views });
    }

    pub fn setKeyValue(buffered: *BufferedWriter, key: []const u8, value: ?[]const u8) BufferedWriteError!void {
        try buffered.groups.setKeyValue(key, value);
    }

    pub fn flush(buffered: *BufferedWriter) BufferedWriteError!void {
        try buffered.groups.flush();
    }

    pub fn finish(buffered: *BufferedWriter) BufferedWriteError!void {
        try buffered.groups.finish();
    }
};

const Views = struct {
    views: []const reader.ColumnView,

    fn take(source: Views, row: usize, most: usize) error{}![2]usize {
        var cost = most *| source.views.len;
        for (source.views) |view| if (view.batch.dictionary) {
            for (row..row + most) |i| cost +|= 4 + if (view.isNull(i)) 0 else view.byteArray(i).len;
        } else {
            cost +|= FlatRows.of(view.batch, view.offset + row, most).logicalBytes(false);
        };
        return .{ most, cost };
    }

    fn give(source: Views, chunk: *ChunkWriter, out: *FileOutput, leaf: usize, row: usize, count: usize) ChunkError!void {
        const view = source.views[leaf];
        try chunk.addView(out, .{ .batch = view.batch, .offset = view.offset + row, .len = count });
    }
};

pub const RecordWriter = struct {
    groups: Groups,
    shredder: arrow.Shredder,

    pub fn init(allocator: std.mem.Allocator, sink: *std.Io.Writer, schema: *const arrow.Schema, options: RecordWriterOptions) RecordWriteError!RecordWriter {
        try Groups.check(options);
        var shredder: arrow.Shredder = try .init(allocator, schema);
        errdefer shredder.deinit();
        return .{ .groups = try .init(try .initSchema(allocator, sink, shredder.records.schema, options.writer), options, 0), .shredder = shredder };
    }

    pub fn deinit(self: *RecordWriter) void {
        self.groups.deinit();
        self.shredder.deinit();
        self.* = undefined;
    }

    pub fn writeArray(self: *RecordWriter, array: *const arrow.Array) RecordWriteError!void {
        if (self.groups.state != .open) return error.InvalidState;
        errdefer self.groups.state = .failed;
        try self.groups.fill(try self.shredder.check(array), Rows{ .shredder = &self.shredder, .array = array });
    }

    pub fn writeStream(self: *RecordWriter, stream: *arrow.Stream) RecordWriteError!void {
        if (self.groups.state != .open) return error.InvalidState;
        errdefer self.groups.state = .failed;
        var schema = try arrow.schemaOf(stream);
        defer arrow.release(&schema);
        var records: arrow.Records = try .init(self.shredder.allocator, &schema);
        defer records.deinit();
        if (!records.sameShape(&self.shredder.records)) return error.InvalidSchema;
        while (try arrow.nextOf(stream)) |next| {
            var array = next;
            defer arrow.release(&array);
            try self.writeArray(&array);
        }
    }

    pub fn setKeyValue(self: *RecordWriter, key: []const u8, value: ?[]const u8) RecordWriteError!void {
        try self.groups.setKeyValue(key, value);
    }

    pub fn flush(self: *RecordWriter) RecordWriteError!void {
        try self.groups.flush();
    }

    pub fn finish(self: *RecordWriter) RecordWriteError!void {
        try self.groups.finish();
    }
};

const Rows = struct {
    shredder: *arrow.Shredder,
    array: *const arrow.Array,

    fn take(source: Rows, row: usize, most: usize) arrow.Error![2]usize {
        return source.shredder.take(source.array, row, most);
    }

    fn give(source: Rows, chunk: *ChunkWriter, out: *FileOutput, leaf: usize, row: usize, count: usize) (ChunkError || arrow.Error)!void {
        if (chunk.leaf.isNested()) return chunk.addRecords(out, source.shredder.entries[leaf].rows());
        var done: usize = 0;
        while (done < count) {
            const rows = try source.shredder.flatRows(leaf, source.array, row + done, count - done);
            try chunk.addRows(out, rows);
            done += rows.len;
        }
    }
};

// --- Column chunks and pages ---

const Builder = encodings.DictionaryBuilder;
const FlatRows = reader.FlatRows;
const NestedRows = reader.NestedRows;

pub const ChunkError = std.Io.Writer.Error || error{ OutOfMemory, PageTooLarge, FooterTooLarge, CompressionFailed, UnsupportedCompression, InvalidBatch };

const Learned = struct {
    chunks: u8 = 0,
    plain: bool = false,
    encoding: ?metadata.Encoding = null,

    const most_chunks = 7;
};

const Leaf = struct {
    physical_type: metadata.PhysicalType = .boolean,
    type_length: u32 = 0,
    max_definition_level: u16 = 0,
    max_repetition_level: u16 = 0,
    order: Order = .none,
    text: bool = false,
    encoding: ?metadata.Encoding = .plain,
    dictionary: bool = false,
    weighs: bool = false,
    compression: codec.Compression = .{},
    learned: Learned = .{},

    fn of(node: metadata.SchemaNode, column: metadata.Column, options: WriterOptions) error{ InvalidSchema, UnsupportedType, UnsupportedCompression, InvalidOptions }!Leaf {
        const physical = column.physical_type;
        const leaf: Leaf = .{
            .physical_type = physical,
            .type_length = if (physical == .fixed_len_byte_array) @intCast(@max(0, column.type_length)) else 0,
            .max_definition_level = column.max_definition_level,
            .max_repetition_level = column.max_repetition_level,
            .order = orderOf(node, physical),
            .text = holdsUtf8(node),
            .encoding = try valueEncoding(options.encodings, physical),
            .dictionary = takesDictionary(options.dictionary, physical),
            .weighs = options.dictionary == .auto,
            .compression = .{ .codec = options.compression, .level = options.compression_level },
        };
        if (physical == .fixed_len_byte_array and leaf.type_length == 0) return error.InvalidSchema;
        try leaf.compression.check();
        return leaf;
    }

    fn set(leaf: *Leaf, column: ColumnOptions, options: WriterOptions) error{ UnsupportedCompression, InvalidOptions }!void {
        if (column.encoding) |encoding| {
            if (!hasEncoding(leaf.physical_type, encoding)) return error.InvalidOptions;
            leaf.encoding = encoding;
            leaf.dictionary = false;
        }
        if (column.dictionary) |wanted| {
            if (wanted and !takesDictionary(.all, leaf.physical_type)) return error.InvalidOptions;
            leaf.dictionary = wanted;
            leaf.weighs = false;
        }
        if (column.compression == null and column.compression_level == null) return;
        leaf.compression = .{ .codec = column.compression orelse options.compression, .level = column.compression_level };
        try leaf.compression.check();
    }

    fn knownEncoding(leaf: Leaf) ?metadata.Encoding {
        return leaf.encoding orelse if (leaf.learned.chunks > 0) leaf.learned.encoding else null;
    }

    pub fn isNested(leaf: Leaf) bool {
        return leaf.max_definition_level > 1 or leaf.max_repetition_level > 0;
    }

    fn width(leaf: Leaf) ?usize {
        return if (leaf.physical_type == .boolean) 1 else leaf.physical_type.fixedWidth(leaf.type_length);
    }
};

fn hasEncoding(physical: metadata.PhysicalType, encoding: metadata.Encoding) bool {
    return switch (encoding) {
        .plain => true,
        .delta_binary_packed => physical == .int32 or physical == .int64,
        .delta_length_byte_array => physical == .byte_array,
        .delta_byte_array => physical == .byte_array or physical == .fixed_len_byte_array,
        .byte_stream_split => switch (physical) {
            .int32, .int64, .float, .double, .fixed_len_byte_array => true,
            else => false,
        },
        .rle => physical == .boolean,
        else => false,
    };
}

fn takesDictionary(policy: DictionaryPolicy, physical: metadata.PhysicalType) bool {
    return switch (policy) {
        .off => false,
        .byte_arrays => physical == .byte_array,
        .all, .auto => physical != .boolean and physical != .int96,
    };
}

fn valueEncoding(given: Encodings, physical: metadata.PhysicalType) error{UnsupportedType}!?metadata.Encoding {
    return switch (physical) {
        .int32, .int64 => named(given.integer),
        .byte_array => named(given.byte_array),
        .float, .double => named(given.float),
        .fixed_len_byte_array => named(given.fixed_len_byte_array),
        .boolean => named(given.boolean),
        .int96 => .plain,
        else => error.UnsupportedType,
    };
}

fn named(encoding: anytype) ?metadata.Encoding {
    return switch (encoding) {
        .auto => null,
        inline else => |known| @field(metadata.Encoding, @tagName(known)),
    };
}

fn holdsUtf8(node: metadata.SchemaNode) bool {
    if (node.logical_type) |logical| return logical == .string or logical == .@"enum" or logical == .json;
    const converted = node.converted_type orelse return false;
    return converted == .utf8 or converted == .@"enum" or converted == .json;
}

const PageEntry = struct {
    offset: u64,
    size: i32,
    first_row: u64,
    nulls: u64,
    null_page: bool,
    valid: bool,
    lo: Bound = .{},
    hi: Bound = .{},
};

const Location = struct { offset: u64, length: i32 };

const Chunk = struct {
    offset: u64,
    data_offset: u64,
    dictionary_offset: ?u64 = null,
    encodings: metadata.EncodingSet,
    size: u64,
    raw_size: u64,
    values: u64,
    stats: ?ChunkStats,
    first_page: usize,
    page_count: usize,
    column_index: ?Location = null,
    offset_index: ?Location = null,
};

const Group = struct { rows: u64, bytes: u64 };

const Sections = struct { repetition: usize = 0, definition: usize = 0 };

const Body = struct { encoding: metadata.Encoding, sections: Sections = .{}, prefix: usize = 0, size: usize = 0 };

const Kept = struct {
    with: Form = .{},
    without: Form = .{},
    dictionary: Form = .{},

    const Form = struct {
        body: ?Body = null,
        stored: std.ArrayList(u8) = .empty,

        const most = 256 * 1024;

        fn keep(form: *Form, allocator: std.mem.Allocator, body: Body, stored: []const u8) error{OutOfMemory}!void {
            form.body = null;
            form.stored.clearRetainingCapacity();
            if (stored.len > most) return;
            try form.stored.ensureTotalCapacityPrecise(allocator, stored.len);
            form.stored.appendSliceAssumeCapacity(stored);
            form.body = body;
        }
    };

    fn deinit(kept: *Kept, allocator: std.mem.Allocator) void {
        kept.with.stored.deinit(allocator);
        kept.without.stored.deinit(allocator);
        kept.dictionary.stored.deinit(allocator);
    }

    fn forget(kept: *Kept) void {
        kept.with.body = null;
        kept.without.body = null;
        kept.dictionary.body = null;
    }
};

const PageStore = struct {
    blocks: std.ArrayList(*[block_bytes]u8) = .empty,
    len: usize = 0,
    owed: usize = 0,

    const block_bytes = 256 * 1024;

    const Span = struct { at: usize, len: usize };

    fn deinit(store: *PageStore, allocator: std.mem.Allocator) void {
        for (store.blocks.items) |block| allocator.destroy(block);
        store.blocks.deinit(allocator);
    }

    fn giveUp(store: *PageStore, allocator: std.mem.Allocator, bytes: usize) void {
        const used = std.math.divCeil(usize, store.len, block_bytes) catch unreachable;
        store.owed += bytes;
        while (store.owed >= block_bytes and store.blocks.items.len > used) {
            allocator.destroy(store.blocks.pop().?);
            store.owed -= block_bytes;
        }
        store.owed %= block_bytes;
    }

    fn append(store: *PageStore, allocator: std.mem.Allocator, bytes: []const u8) error{OutOfMemory}!void {
        var rest = bytes;
        while (rest.len > 0) {
            const at = store.len % block_bytes;
            const index = store.len / block_bytes;
            if (index == store.blocks.items.len) {
                try store.blocks.ensureUnusedCapacity(allocator, 1);
                store.blocks.appendAssumeCapacity(try allocator.create([block_bytes]u8));
            }
            const count = @min(rest.len, block_bytes - at);
            @memcpy(store.blocks.items[index][at..][0..count], rest[0..count]);
            store.len += count;
            rest = rest[count..];
        }
    }

    fn write(store: *const PageStore, sink: *std.Io.Writer, span: Span) std.Io.Writer.Error!void {
        var at = span.at;
        while (at < span.at + span.len) {
            const count = @min(span.at + span.len - at, block_bytes - at % block_bytes);
            try sink.writeAll(store.blocks.items[at / block_bytes][at % block_bytes ..][0..count]);
            at += count;
        }
    }
};

pub const FileOutput = struct {
    allocator: std.mem.Allocator,
    sink: *std.Io.Writer,
    options: WriterOptions,
    position: u64 = 0,
    groups: std.ArrayList(Group) = .empty,
    chunks: std.ArrayList(Chunk) = .empty,
    pages: std.ArrayList(PageEntry) = .empty,
    indexed_pages: usize = 0,
    bound_bytes: std.ArrayList(u8) = .empty,
    store: PageStore = .{},
    payload: std.Io.Writer.Allocating,
    header: std.Io.Writer.Allocating,
    compressed: std.Io.Writer.Allocating,
    kept: Kept = .{},
    encoder: codec.Encoder,
    indices: std.ArrayList(u32) = .empty,

    pub fn init(allocator: std.mem.Allocator, sink: *std.Io.Writer, options: WriterOptions, leaves: []const Leaf) error{OutOfMemory}!FileOutput {
        const with_snappy = for (leaves) |leaf| {
            if (leaf.compression.codec == .snappy) break true;
        } else false;
        return .{
            .allocator = allocator,
            .sink = sink,
            .options = options,
            .payload = .init(allocator),
            .header = .init(allocator),
            .compressed = .init(allocator),
            .encoder = try .init(allocator, with_snappy),
        };
    }

    pub fn deinit(out: *FileOutput) void {
        const allocator = out.allocator;
        out.groups.deinit(allocator);
        out.chunks.deinit(allocator);
        out.pages.deinit(allocator);
        out.bound_bytes.deinit(allocator);
        out.store.deinit(allocator);
        out.payload.deinit();
        out.header.deinit();
        out.compressed.deinit();
        out.kept.deinit(allocator);
        out.encoder.deinit(allocator);
        out.indices.deinit(allocator);
        out.* = undefined;
    }

    pub fn write(out: *FileOutput, parts: []const []const u8) ChunkError!void {
        for (parts) |part| {
            try addSize(&out.position, part.len);
            try out.sink.writeAll(part);
        }
    }

    fn storeParts(out: *FileOutput, parts: []const []const u8) error{OutOfMemory}!PageStore.Span {
        const at = out.store.len;
        for (parts) |part| try out.store.append(out.allocator, part);
        return .{ .at = at, .len = out.store.len - at };
    }

    fn takeStored(out: *FileOutput, span: PageStore.Span) ChunkError!void {
        try addSize(&out.position, span.len);
        try out.store.write(out.sink, span);
    }

    pub fn reserveGroup(out: *FileOutput, leaves: usize) ChunkError!void {
        const needed = out.chunks.items.len + leaves;
        if (out.groups.items.len >= out.options.max_row_groups or needed *| @sizeOf(Chunk) > out.options.max_footer_bytes) return error.FooterTooLarge;
        try out.chunks.ensureTotalCapacity(out.allocator, needed);
        try out.groups.ensureUnusedCapacity(out.allocator, 1);
    }

    pub fn endGroup(out: *FileOutput, rows: u64, leaves: usize) ChunkError!void {
        var bytes: u64 = 0;
        for (out.chunks.items[out.chunks.items.len - leaves ..]) |chunk| try addSize(&bytes, chunk.raw_size);
        out.groups.appendAssumeCapacity(.{ .rows = rows, .bytes = bytes });
        out.emptyStore();
    }

    pub fn emptyStore(out: *FileOutput) void {
        out.store.len = 0;
    }

    fn tracksBounds(out: *const FileOutput) bool {
        return out.options.statistics or out.options.page_index;
    }

    fn wholeRecords(out: *const FileOutput) bool {
        return out.options.page_index or out.options.page_version == .v2;
    }

    fn compress(out: *FileOutput, compression: codec.Compression, payload: []const u8, values: OpenPage.Plain, prefix: usize) ChunkError![]const u8 {
        const body = if (values.len() == 0) payload[prefix..] else (try values.after(out, payload[prefix..]));
        const bound = codec.Encoder.maxCompressedSize(compression.codec, body.len);
        try out.compressed.ensureTotalCapacityPrecise(prefix + bound);
        out.compressed.clearRetainingCapacity();
        if (prefix > 0) try out.compressed.writer.writeAll(out.payload.written()[0..prefix]);
        const room = try out.compressed.writer.writableSliceGreedy(bound);
        const size = out.encoder.compress(compression, body, room[0..bound]) catch |err| return switch (err) {
            error.OutputTooSmall => error.PageTooLarge,
            else => |other| other,
        };
        out.compressed.writer.end = prefix + size;
        return out.compressed.written();
    }

    fn describe(out: *FileOutput, comptime write_fields: anytype, args: anytype) error{OutOfMemory}![]const u8 {
        out.header.clearRetainingCapacity();
        var c: Compact = .{ .out = &out.header.writer };
        @call(.auto, write_fields, .{&c} ++ args) catch |err| switch (err) {
            error.WriteFailed => return error.OutOfMemory,
        };
        return out.header.written();
    }

    fn place(out: *FileOutput, index: []const u8) ChunkError!Location {
        const location: Location = .{ .offset = out.position, .length = std.math.cast(i32, index.len) orelse return error.FooterTooLarge };
        try out.write(&.{index});
        return location;
    }

    fn boundBytes(out: *const FileOutput, bound: Bound) []const u8 {
        return out.bound_bytes.items[bound.start..][0..bound.len];
    }

    fn compareBounds(out: *const FileOutput, order: Order, a: Bound, b: Bound) std.math.Order {
        return switch (order) {
            .bytes, .decimal_bytes => compareBytes(order, out.boundBytes(a), out.boundBytes(b)),
            else => std.math.order(a.key, b.key),
        };
    }

    fn checksum(out: *const FileOutput, stored: [2][]const u8) ?i32 {
        return if (out.options.checksums) @bitCast(codec.updateCrc32(codec.crc32(stored[0]), stored[1])) else null;
    }

    fn storeBoundOf(out: *FileOutput, leaf: Leaf, bounds: *const Bounds, is_max: bool) ChunkError!?Bound {
        switch (leaf.order) {
            .none => return null,
            .bytes, .decimal_bytes => {
                const value = if (is_max) bounds.hi_bytes.items else bounds.lo_bytes.items;
                if (leaf.order == .bytes and leaf.physical_type == .byte_array) if (out.options.truncate_bounds) |limit| if (value.len > limit) {
                    var raised: [4]u8 = undefined;
                    if (shorten(value, limit, leaf.text, is_max, &raised)) |parts| return out.storeBound(parts, false);
                };
                return out.storeBound(.{ value, &.{} }, true);
            },
            .signed, .unsigned, .ieee => {
                var buffer: [8]u8 = undefined;
                const key = boundKey(bounds, is_max);
                var bound = try out.storeBound(.{ encodeKey(leaf.physical_type, leaf.order, key, &buffer), &.{} }, true) orelse return null;
                bound.key = key;
                return bound;
            },
        }
    }

    fn storeBound(out: *FileOutput, parts: [2][]const u8, exact: bool) ChunkError!?Bound {
        const start = out.bound_bytes.items.len;
        const len = parts[0].len + parts[1].len;
        if (len > out.options.max_bound_bytes) return null;
        for (parts) |part| try out.bound_bytes.appendSlice(out.allocator, part);
        return .{ .start = start, .len = len, .exact = exact };
    }
};

const OpenPage = struct {
    entries: usize = 0,
    rows: usize = 0,
    values: usize = 0,
    cost: usize = 0,
    bounds: Bounds = .{},
    validity: std.ArrayList(u8) = .empty,
    definition: std.ArrayList(u8) = .empty,
    repetition: std.ArrayList(u8) = .empty,
    indices: std.ArrayList(u32) = .empty,
    plain: Plain = .{},

    const Plain = struct {
        list: std.ArrayList(u8) = .empty,

        const front = 64;

        fn len(plain: Plain) usize {
            return plain.list.items.len -| front;
        }

        fn bytes(plain: Plain) []const u8 {
            return if (plain.list.items.len == 0) &.{} else plain.list.items[front..];
        }

        fn add(plain: *Plain, allocator: std.mem.Allocator, count: usize, most: usize) error{OutOfMemory}![]u8 {
            if (plain.list.items.len == 0) {
                try grow(u8, &plain.list, allocator, front + count, front + most);
                plain.list.items.len = front;
            } else try grow(u8, &plain.list, allocator, plain.list.items.len + count, front + most);
            return plain.list.addManyAsSliceAssumeCapacity(count);
        }

        fn after(plain: Plain, out: *FileOutput, head: []const u8) ChunkError![]const u8 {
            if (head.len <= front) {
                @memcpy(plain.list.items[front - head.len ..][0..head.len], head);
                return plain.list.items[front - head.len ..];
            }
            const start = out.payload.written().len - head.len;
            try out.payload.ensureUnusedCapacity(plain.len());
            try out.payload.writer.writeAll(plain.bytes());
            return out.payload.written()[start..];
        }
    };

    fn deinit(page: *OpenPage, allocator: std.mem.Allocator) void {
        page.bounds.deinit(allocator);
        page.validity.deinit(allocator);
        page.definition.deinit(allocator);
        page.repetition.deinit(allocator);
        page.indices.deinit(allocator);
        page.plain.list.deinit(allocator);
    }

    fn clear(page: *OpenPage, leaf: Leaf) void {
        page.entries = 0;
        page.rows = 0;
        page.values = 0;
        page.cost = if (leaf.isNested()) 8 else if (leaf.max_definition_level > 0) 9 else 0;
        page.bounds.reset();
        page.validity.clearRetainingCapacity();
        page.definition.clearRetainingCapacity();
        page.repetition.clearRetainingCapacity();
        page.indices.clearRetainingCapacity();
        page.plain.list.clearRetainingCapacity();
    }
};

fn grow(comptime T: type, list: *std.ArrayList(T), allocator: std.mem.Allocator, needed: usize, most: usize) error{OutOfMemory}!void {
    if (needed <= list.capacity) return;
    return list.ensureTotalCapacityPrecise(allocator, if (list.items.len == 0) needed else @max(needed, @min(2 * needed, most)));
}

const Fit = struct {
    entries: usize = 0,
    rows: usize = 0,
    values: usize = 0,
    plain: usize = 0,
    cost: usize = 0,
    last: bool = false,
};

pub const ChunkWriter = struct {
    leaf: Leaf = .{},
    rows: u64 = 0,
    values: u64 = 0,
    paged_rows: u64 = 0,
    raw: u64 = 0,
    encodings: metadata.EncodingSet = .{},
    encoding: ?metadata.Encoding = .plain,
    bounds: Bounds = .{},
    pages: std.ArrayList(PageEntry) = .empty,
    page: OpenPage = .{},
    dictionary: Builder = .{},
    dictionary_bytes: usize = 0,
    indexed: bool = false,
    clear: bool = false,
    weigh_at: u64 = 0,
    tried: bool = false,
    dropped: bool = false,
    likely_rows: u64 = 0,
    waits: bool = false,
    offset: ?u64 = null,
    data_offset: u64 = 0,
    has_dictionary: bool = false,
    waiting: std.ArrayList(PageStore.Span) = .empty,
    waiting_bytes: u64 = 0,
    waiting_dictionary: ?PageStore.Span = null,

    pub fn deinit(chunk: *ChunkWriter, allocator: std.mem.Allocator) void {
        chunk.bounds.deinit(allocator);
        chunk.pages.deinit(allocator);
        chunk.page.deinit(allocator);
        chunk.dictionary.deinit(allocator);
        chunk.waiting.deinit(allocator);
        chunk.* = undefined;
    }

    fn release(chunk: *ChunkWriter, allocator: std.mem.Allocator) void {
        const page = &chunk.page;
        if (page.plain.list.capacity + 4 * page.indices.capacity + chunk.dictionary.heldBytes() <= 16 * 1024) return;
        chunk.page.deinit(allocator);
        chunk.page = .{};
        chunk.freeDictionary(allocator);
    }

    fn freeDictionary(chunk: *ChunkWriter, allocator: std.mem.Allocator) void {
        chunk.dictionary.deinit(allocator);
        chunk.dictionary = .{};
        chunk.dictionary_bytes = 0;
    }

    fn settle(chunk: *ChunkWriter, out: *FileOutput) void {
        const held = chunk.dictionary.heldBytes();
        if (held > chunk.dictionary_bytes) out.store.giveUp(out.allocator, held - chunk.dictionary_bytes);
        chunk.dictionary_bytes = held;
    }

    pub fn begin(chunk: *ChunkWriter, out: *const FileOutput, leaf: Leaf, next: bool, rows: u64) void {
        std.debug.assert(leaf.max_definition_level <= std.math.maxInt(u8) and leaf.max_repetition_level <= std.math.maxInt(u8));
        const known = leaf.learned.chunks > 0;
        const indexed = leaf.dictionary and !(leaf.weighs and known and leaf.learned.plain);
        chunk.* = .{
            .leaf = leaf,
            .encoding = leaf.knownEncoding(),
            .indexed = indexed,
            .clear = known,
            .likely_rows = rows,
            .waits = indexed or !next,
            .offset = if (next) out.position else null,
            .data_offset = out.position,
            .bounds = chunk.bounds,
            .pages = chunk.pages,
            .page = chunk.page,
            .dictionary = chunk.dictionary,
            .dictionary_bytes = chunk.dictionary_bytes,
            .waiting = chunk.waiting,
        };
        chunk.encodings.add(.plain);
        chunk.encodings.add(.rle);
        chunk.bounds.reset();
        chunk.pages.clearRetainingCapacity();
        chunk.page.clear(leaf);
        chunk.dictionary.reset(leaf.physical_type == .byte_array, leaf.width() orelse 0);
        chunk.waiting.clearRetainingCapacity();
    }

    pub fn addRows(chunk: *ChunkWriter, out: *FileOutput, rows: FlatRows) ChunkError!void {
        std.debug.assert(!chunk.leaf.isNested());
        var at: usize = 0;
        while (at < rows.len) {
            const fit = chunk.fitRows(out, rows, at);
            if (fit.rows > 0) {
                try chunk.putRows(out, rows.part(chunk.leaf.width() orelse 0, at, fit.rows));
                chunk.count(fit);
                at += fit.rows;
            } else if (chunk.page.entries == 0) return error.PageTooLarge;
            if (fit.last or chunk.passesBound(out)) try chunk.endPage(out);
        }
    }

    pub fn addView(chunk: *ChunkWriter, out: *FileOutput, view: reader.ColumnView) ChunkError!void {
        if (!view.batch.dictionary) return chunk.addRows(out, .of(view.batch, view.offset, view.len));
        var at: usize = 0;
        while (at < view.len) {
            const some: reader.ColumnView = .{ .batch = view.batch, .offset = view.offset + at, .len = @min(4096, view.len - at) };
            var values = some.copy(out.allocator) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                error.UnsupportedPhysicalType => unreachable,
            };
            defer values.deinit(out.allocator);
            try chunk.addRows(out, .of(&values, 0, some.len));
            at += some.len;
        }
    }

    pub fn addRecords(chunk: *ChunkWriter, out: *FileOutput, records: NestedRows) ChunkError!void {
        std.debug.assert(chunk.leaf.isNested());
        var from: Fit = .{};
        while (from.entries < records.definition.len) {
            const fit = try chunk.fitRecords(out, records, from);
            if (fit.entries > 0) {
                try chunk.putRecords(out, records, from, fit);
                chunk.count(fit);
                from.entries += fit.entries;
                from.rows += fit.rows;
                from.values += fit.values;
                from.plain += fit.plain;
            } else if (chunk.page.entries == 0) return error.PageTooLarge;
            if (fit.last or chunk.passesBound(out)) try chunk.endPage(out);
        }
    }

    fn count(chunk: *ChunkWriter, fit: Fit) void {
        const page = &chunk.page;
        page.entries += fit.entries;
        page.rows += fit.rows;
        page.values += fit.values;
        page.cost += fit.cost;
        chunk.rows += fit.rows;
        chunk.values += fit.entries;
    }

    fn passesBound(chunk: *const ChunkWriter, out: *const FileOutput) bool {
        return chunk.indexed and chunk.dictionary.plain.items.len > out.options.max_dictionary_page_bytes;
    }

    fn dictionaryRoom(chunk: *const ChunkWriter, out: *const FileOutput) usize {
        if (!chunk.indexed or chunk.leaf.width() != null) return std.math.maxInt(usize);
        return out.options.max_dictionary_page_bytes -| chunk.dictionary.plain.items.len;
    }

    fn leastWidth(chunk: *const ChunkWriter) usize {
        return if (chunk.indexed) 4 else 0;
    }

    fn fitRows(chunk: *const ChunkWriter, out: *const FileOutput, rows: FlatRows, from: usize) Fit {
        const free = out.options.max_page_rows - chunk.page.entries;
        var fit = chunk.costOf(rows, from, @min(rows.len - from, free));
        const added = chunk.dictionaryRoom(out);
        if (fit.plain > added) fit = chunk.halve(rows, from, fit.rows, .plain, added);
        if (fit.rows == 0) fit = chunk.costOf(rows, from, 1);
        const room = out.options.max_page_bytes -| chunk.page.cost;
        fit.last = fit.rows == free;
        if (fit.cost > room) {
            fit = chunk.halve(rows, from, fit.rows, .cost, room);
            fit.last = true;
        }
        return fit;
    }

    fn halve(chunk: *const ChunkWriter, rows: FlatRows, from: usize, over: usize, comptime by: enum { cost, plain }, limit: usize) Fit {
        var fit: Fit = .{};
        var most = over;
        while (most - fit.rows > 1) {
            const middle = chunk.costOf(rows, from, fit.rows + (most - fit.rows) / 2);
            if (@field(middle, @tagName(by)) <= limit) fit = middle else most = middle.rows;
        }
        return fit;
    }

    fn costOf(chunk: *const ChunkWriter, rows: FlatRows, from: usize, len: usize) Fit {
        const nulls = if (rows.nulls == 0) 0 else len - bits.count(rows.validity, rows.validity_start + from, len);
        const present = len - nulls;
        const level: usize = @intFromBool(chunk.leaf.max_definition_level > 0);
        const least = chunk.leastWidth();
        const plain, const values = switch (rows.values) {
            .fixed, .boolean => .{ present *| chunk.leaf.width().?, present *| @max(chunk.leaf.width().?, least) },
            inline .bytes, .slices => |run| @as([2]usize, @splat(4 * present + (run.offsets[from + len] - run.offsets[from] - rows.nullBytes(from, len, nulls)))),
        };
        return .{ .entries = len, .rows = len, .values = present, .plain = plain, .cost = values +| present * level + nulls * (least + level) };
    }

    fn putRows(chunk: *ChunkWriter, out: *FileOutput, rows: FlatRows) ChunkError!void {
        const page = &chunk.page;
        const allocator = out.allocator;
        const present = rows.len - rows.nulls;
        if (chunk.leaf.max_definition_level > 0) {
            const bytes = (page.entries + rows.len + 7) / 8;
            const known = page.validity.items.len;
            try grow(u8, &page.validity, allocator, bytes, (out.options.max_page_rows +| 7) / 8);
            page.validity.items.len = bytes;
            @memset(page.validity.items[known..], 0);
            if (rows.nulls == 0) bits.fill(page.validity.items, page.entries, rows.len, true) else bits.copy(page.validity.items, page.entries, rows.validity, rows.validity_start, rows.len);
            page.bounds.nulls += rows.nulls;
        }
        if (present == 0) return;
        switch (rows.values) {
            .boolean => |run| try chunk.putBooleans(out, rows, run.bitmap, run.start),
            .fixed => |slots| {
                const width = chunk.leaf.width().?;
                const values = try page.plain.add(allocator, present * width, chunk.mostPlain(out));
                if (rows.nulls == 0) @memcpy(values, slots) else packPresent(values, slots, width, rows.validity, rows.validity_start, rows.len);
            },
            inline .bytes, .slices => |run, form| {
                const unchecked = form == .slices and run.unchecked_text;
                var held: Held = .{ .indices = &page.indices, .unchecked_text = unchecked, .shares = form == .slices };
                const total = run.offsets[rows.len] - run.offsets[0] - rows.nullBytes(0, rows.len, rows.nulls);
                const values: []u8 = if (chunk.indexed) &.{} else try page.plain.add(allocator, 4 * present + total, chunk.mostPlain(out));
                var at: usize = 0;
                for (0..rows.len) |i| {
                    if (rows.isNull(i)) continue;
                    const value = if (form == .slices) run.values[i] else run.data[run.offsets[i]..run.offsets[i + 1]];
                    if (chunk.indexed) {
                        try held.add(chunk, out, value);
                        continue;
                    }
                    if (value.len > std.math.maxInt(i32)) return error.PageTooLarge;
                    if (unchecked and !bits.isAscii(value) and !bits.isUtf8(value)) return error.InvalidBatch;
                    std.mem.writeInt(u32, values[at..][0..4], @intCast(value.len), .little);
                    encodings.copyBytes(values[at + 4 ..][0..value.len], value);
                    at += 4 + value.len;
                    try chunk.observe(out, value);
                }
                try held.flush(chunk, out);
                chunk.settle(out);
            },
        }
    }

    fn putBooleans(chunk: *ChunkWriter, out: *FileOutput, rows: FlatRows, bitmap: []const u8, start: usize) ChunkError!void {
        const page = &chunk.page;
        const before = page.values;
        const present = rows.len - rows.nulls;
        const packed_bits = try chunk.moreBits(out, present);
        if (rows.nulls == 0) {
            bits.copy(packed_bits, before, bitmap, start, present);
        } else {
            var to = before;
            var at: usize = 0;
            while (at < rows.len) : (at += 64) {
                var marked = bits.load64(rows.validity, rows.validity_start + at);
                if (rows.len - at < 64) marked &= (@as(u64, 1) << @intCast(rows.len - at)) - 1;
                const word = bits.load64(bitmap, start + at);
                var kept: u64 = 0;
                var taken: u7 = 0;
                while (marked != 0) : (marked &= marked - 1) {
                    kept |= (word >> @intCast(@ctz(marked)) & 1) << @intCast(taken);
                    taken += 1;
                }
                bits.store(packed_bits, to, kept, taken);
                to += taken;
            }
        }
        const ones = bits.count(packed_bits, before, present);
        page.bounds.values.add(@intFromBool(ones == present), @intFromBool(ones > 0), present);
    }

    fn moreBits(chunk: *ChunkWriter, out: *FileOutput, more: usize) ChunkError![]u8 {
        const plain = &chunk.page.plain;
        const bytes = (chunk.page.values + more + 7) / 8;
        @memset(try plain.add(out.allocator, bytes - plain.len(), (out.options.max_page_rows +| 7) / 8), 0);
        return plain.list.items[OpenPage.Plain.front..];
    }

    fn fitRecords(chunk: *const ChunkWriter, out: *const FileOutput, records: NestedRows, from: Fit) ChunkError!Fit {
        const free = out.options.max_page_rows - chunk.page.entries;
        const rest = records.definition.len - from.entries;
        const added = chunk.dictionaryRoom(out);
        const most = @min(rest, free, if (records.plain.len - from.plain <= added) rest else chunk.recordsWithin(records, from, added));
        const room = out.options.max_page_bytes -| chunk.page.cost;
        var fit = chunk.reach(records, from, most);
        if (fit.cost > room) fit = chunk.reach(records, from, chunk.entriesWithin(records, from, most, room));
        if (fit.entries < rest and chunk.leaf.max_repetition_level > 0 and out.wholeRecords()) {
            const levels = records.repetition[from.entries..];
            if (fit.entries > 0 and levels[fit.entries] != 0) {
                const start = std.mem.lastIndexOfScalar(u16, levels[0..fit.entries], 0) orelse 0;
                if (start > 0 or chunk.page.entries > 0) {
                    fit = chunk.reach(records, from, start);
                } else {
                    fit = chunk.reach(records, from, std.mem.indexOfScalarPos(u16, levels, fit.entries, 0) orelse levels.len);
                    if (chunk.widestValue(records, from, fit) +| 6 > out.options.max_page_bytes -| chunk.page.cost) return error.PageTooLarge;
                }
                fit.last = true;
                return fit;
            }
        }
        fit.last = fit.entries < most or most == free;
        return fit;
    }

    fn recordsWithin(chunk: *const ChunkWriter, records: NestedRows, from: Fit, added: usize) usize {
        const repeats = chunk.leaf.max_repetition_level > 0;
        var plain: usize = 0;
        var whole: usize = 0;
        for (records.definition[from.entries..], 0..) |level, i| {
            if (!repeats or records.repetition[from.entries + i] == 0) whole = i;
            if (level != chunk.leaf.max_definition_level) continue;
            plain += 4 + @as(usize, std.mem.readInt(u32, records.plain[from.plain + plain ..][0..4], .little));
            if (plain <= added) continue;
            if (whole > 0) return whole;
            return if (repeats) (std.mem.indexOfScalarPos(u16, records.repetition, from.entries + i + 1, 0) orelse records.repetition.len) - from.entries else i + 1;
        }
        return records.definition.len - from.entries;
    }

    fn reach(chunk: *const ChunkWriter, records: NestedRows, from: Fit, len: usize) Fit {
        const leaf = chunk.leaf;
        const all = len == records.definition.len - from.entries;
        const values = if (all) records.values - from.values else bits.countAtLeast(records.definition[from.entries..][0..len], leaf.max_definition_level);
        var plain: usize = if (all) records.plain.len - from.plain else 0;
        var cost = 6 * len;
        if (leaf.width()) |width| {
            plain = values * width;
            cost += values * @max(width, chunk.leastWidth());
        } else {
            if (!all) for (0..values) |_| {
                plain += 4 + @as(usize, std.mem.readInt(u32, records.plain[from.plain + plain ..][0..4], .little));
            };
            cost += plain;
        }
        const rows = if (all) records.rows - from.rows else if (leaf.max_repetition_level > 0) bits.countZeroLevels(records.repetition[from.entries..][0..len]) else len;
        return .{ .entries = len, .rows = rows, .values = values, .plain = plain, .cost = cost };
    }

    fn entriesWithin(chunk: *const ChunkWriter, records: NestedRows, from: Fit, most: usize, room: usize) usize {
        const width = chunk.leaf.width();
        const least = chunk.leastWidth();
        var plain = from.plain;
        var cost: usize = 0;
        for (records.definition[from.entries..][0..most], 0..) |level, i| {
            cost += 6;
            if (level == chunk.leaf.max_definition_level) {
                const bytes = width orelse 4 + @as(usize, std.mem.readInt(u32, records.plain[plain..][0..4], .little));
                plain += bytes;
                cost += @max(bytes, least);
            }
            if (cost > room) return i;
        }
        return most;
    }

    fn widestValue(chunk: *const ChunkWriter, records: NestedRows, from: Fit, fit: Fit) usize {
        if (chunk.leaf.width()) |width| return @max(width, chunk.leastWidth());
        var widest: usize = 0;
        var at = from.plain;
        for (0..fit.values) |_| {
            const bytes = 4 + @as(usize, std.mem.readInt(u32, records.plain[at..][0..4], .little));
            widest = @max(widest, bytes);
            at += bytes;
        }
        return widest;
    }

    fn putRecords(chunk: *ChunkWriter, out: *FileOutput, records: NestedRows, from: Fit, fit: Fit) ChunkError!void {
        const page = &chunk.page;
        const allocator = out.allocator;
        const most = out.options.max_page_rows;
        for ([_]*std.ArrayList(u8){ &page.definition, &page.repetition }, [_][]const u16{ records.definition, records.repetition }) |list, levels| {
            if (levels.len == 0) continue;
            try grow(u8, list, allocator, list.items.len + fit.entries, most);
            bits.narrowLevels(list.addManyAsSliceAssumeCapacity(fit.entries), levels[from.entries..][0..fit.entries]);
        }
        page.bounds.nulls += fit.entries - fit.values;
        if (fit.values == 0) return;
        const run = records.plain[from.plain..][0..fit.plain];
        if (chunk.leaf.physical_type == .boolean) {
            const packed_bits = try chunk.moreBits(out, run.len);
            var ones: usize = 0;
            for (run, page.values..) |value, i| {
                ones += value;
                packed_bits[i / 8] |= value << @intCast(i % 8);
            }
            return page.bounds.values.add(@intFromBool(ones == run.len), @intFromBool(ones > 0), run.len);
        }
        const fixed = chunk.leaf.width() != null;
        if (fixed or !chunk.indexed) @memcpy(try page.plain.add(allocator, run.len, chunk.mostPlain(out)), run);
        if (fixed or (!chunk.indexed and chunk.leaf.order == .none)) return;
        var held: Held = .{ .indices = &page.indices };
        var at: usize = 0;
        while (at < run.len) {
            const value = run[at + 4 ..][0..std.mem.readInt(u32, run[at..][0..4], .little)];
            if (chunk.indexed) try held.add(chunk, out, value) else try chunk.observe(out, value);
            at += 4 + value.len;
        }
        try held.flush(chunk, out);
        chunk.settle(out);
    }

    fn mostPlain(chunk: *const ChunkWriter, out: *const FileOutput) usize {
        const width = chunk.leaf.width() orelse return out.options.max_page_bytes;
        return @min(out.options.max_page_bytes, out.options.max_page_rows *| width);
    }

    fn takeIndices(chunk: *ChunkWriter, out: *FileOutput) ChunkError![]const u32 {
        const page = &chunk.page;
        const width = chunk.leaf.width() orelse return page.indices.items;
        if (page.values == 0 or chunk.leaf.physical_type == .boolean) return &.{};
        const run = page.plain.bytes();
        out.indices.clearRetainingCapacity();
        if (chunk.indexed and !chunk.dictionary.isShort()) {
            var held: Held = .{ .indices = &out.indices };
            var at: usize = 0;
            while (at < run.len) : (at += width) try held.add(chunk, out, run[at..][0..width]);
            try held.flush(chunk, out);
        } else {
            try chunk.observeRun(out, run);
            if (!chunk.indexed) return &.{};
            try grow(u32, &out.indices, out.allocator, page.values, page.values);
            try chunk.dictionary.addShort(out.allocator, run, out.indices.addManyAsSliceAssumeCapacity(page.values));
        }
        chunk.settle(out);
        return out.indices.items;
    }

    const Held = struct {
        indices: *std.ArrayList(u32),
        values: [Builder.block][]const u8 = undefined,
        len: usize = 0,
        unchecked_text: bool = false,
        shares: bool = false,

        inline fn add(held: *Held, chunk: *ChunkWriter, out: *FileOutput, value: []const u8) ChunkError!void {
            held.values[held.len] = value;
            held.len += 1;
            if (held.len == held.values.len) try held.flush(chunk, out);
        }

        fn flush(held: *Held, chunk: *ChunkWriter, out: *FileOutput) ChunkError!void {
            if (held.len == 0) return;
            const len = held.len;
            held.len = 0;
            const page = &chunk.page;
            const order = chunk.leaf.order;
            var places: [Builder.block]u16 = undefined;
            const distinct = if (held.shares) held.dropRepeats(places[0..len]) else len;
            const values = held.values[0..distinct];
            held.shares = distinct < len;
            var found: [Builder.block]Builder.Found = undefined;
            try chunk.dictionary.find(out.allocator, values, found[0..distinct]);
            try grow(u32, held.indices, out.allocator, held.indices.items.len + len, out.options.max_page_rows);
            const indices = held.indices.addManyAsSliceAssumeCapacity(len);
            const counts = out.tracksBounds() and (order == .bytes or order == .decimal_bytes);
            for (values, found[0..distinct], indices[0..distinct]) |value, one, *index| {
                index.* = one.index;
                if (held.unchecked_text and !one.on_page and !bits.isUtf8(value)) return error.InvalidBatch;
                if (one.on_page and counts) page.bounds.values.count += 1 else try chunk.observe(out, value);
            }
            if (distinct == len) return;
            if (counts) page.bounds.values.count += len - distinct;
            for (indices, places[0..len]) |*index, at| index.* = found[at].index;
        }

        fn dropRepeats(held: *Held, places: []u16) usize {
            var last: [64]u16 = @splat(0);
            var kept: usize = 0;
            for (held.values[0..places.len], places) |value, *at| {
                const slot = &last[(@intFromPtr(value.ptr) >> 3 ^ value.len) % last.len];
                const seen = held.values[slot.*];
                if (slot.* >= kept or seen.ptr != value.ptr or seen.len != value.len) {
                    held.values[kept] = value;
                    slot.* = @intCast(kept);
                    kept += 1;
                }
                at.* = slot.*;
            }
            return kept;
        }
    };

    inline fn observe(chunk: *ChunkWriter, out: *const FileOutput, value: []const u8) ChunkError!void {
        if (!out.tracksBounds()) return;
        const bounds = &chunk.page.bounds;
        switch (chunk.leaf.order) {
            .none => {},
            .bytes, .decimal_bytes => |order| try bounds.addBytes(out.allocator, order, value),
            .ieee => {
                const width = floatWidth(chunk.leaf.physical_type).?;
                const raw = floatBits(chunk.leaf.physical_type, value);
                const key = totalKey(raw, width);
                (if (isNanBits(raw, width)) &bounds.nans else &bounds.values).add(key, key, 1);
            },
            .signed, .unsigned => unreachable,
        }
    }

    fn observeRun(chunk: *ChunkWriter, out: *const FileOutput, run: []const u8) ChunkError!void {
        const leaf = chunk.leaf;
        if (!out.tracksBounds() or leaf.order == .none) return;
        const width = leaf.width().?;
        switch (leaf.physical_type) {
            .int32, .int64, .float, .double => chunk.page.bounds.addRun(leaf.physical_type, leaf.order, run),
            else => if (width <= 8 and leaf.order != .ieee) try chunk.page.bounds.addBytesRun(out.allocator, leaf.order, width, run) else {
                var at: usize = 0;
                while (at < run.len) : (at += width) try chunk.observe(out, run[at..][0..width]);
            },
        }
    }

    pub fn endPage(chunk: *ChunkWriter, out: *FileOutput) ChunkError!void {
        if (chunk.page.entries == 0) return;
        const indices = try chunk.takeIndices(out);
        const full = chunk.passesBound(out);
        const ahead = chunk.valuesAhead();
        switch (try chunk.weigh(out, indices, if (full) 0 else ahead)) {
            .keep => {
                try chunk.writePage(out, indices, ahead == 0);
                if (full) try chunk.endDictionary(out);
            },
            .end => {
                try chunk.writePage(out, indices, ahead == 0);
                try chunk.endDictionary(out);
            },
            .drop => {
                try chunk.dropDictionary(out);
                try chunk.writePage(out, &.{}, ahead == 0);
            },
        }
    }

    const least_weighed = 256;
    const most_ahead = 128 * 1024;

    fn valuesAhead(chunk: *const ChunkWriter) usize {
        if (chunk.rows == 0 or chunk.rows > chunk.likely_rows) return most_ahead;
        return @intCast(@min(most_ahead, @as(u128, chunk.values) * (chunk.likely_rows - chunk.rows) / chunk.rows));
    }

    fn weigh(chunk: *ChunkWriter, out: *FileOutput, indices: []const u32, ahead: usize) ChunkError!enum { keep, end, drop } {
        if (!chunk.leaf.weighs or indices.len == 0) return .keep;
        const first = chunk.dictionary.earlier.count == 0;
        const new = chunk.dictionary.count - chunk.dictionary.earlier.count;
        const asked = if (chunk.clear) new > indices.len / 2 else chunk.values >= chunk.weigh_at;
        if (!asked) return .keep;
        if (if (ahead == 0) !first else indices.len < least_weighed) return .keep;
        if (chunk.leaf.width() == null) try chunk.spellOut(out, indices);
        if (first and new == indices.len) {
            chunk.tried = true;
            chunk.dropped = true;
            return .drop;
        }
        const share = (try chunk.trial(out, indices)).share(ahead, first);
        chunk.clear = share < 0.9;
        chunk.weigh_at = 4 * chunk.values;
        chunk.tried = true;
        chunk.dropped = share > 1 and first;
        return if (share <= 1) .keep else if (first) .drop else .end;
    }

    fn trial(chunk: *ChunkWriter, out: *FileOutput, indices: []const u32) ChunkError!encodings.DictionaryTrial {
        const dictionary = &chunk.dictionary;
        const earlier = dictionary.earlier;
        const half = @max(earlier.count, bits.largest(u32, indices[0 .. (indices.len + 1) / 2]) + 1);
        const with = try chunk.sizeAs(out, indices, .rle_dictionary, std.math.maxInt(usize));
        return .{
            .values = indices.len,
            .new = .{ half - earlier.count, dictionary.count - half },
            .plain = try chunk.sizeWithout(out),
            .indices = with,
            .added = try chunk.sizeOfAdded(out),
        };
    }

    fn sizeOfAdded(chunk: *ChunkWriter, out: *FileOutput) ChunkError!usize {
        const from = chunk.dictionary.earlier.bytes;
        const added = chunk.dictionary.plain.items[from..];
        if (chunk.leaf.compression.codec == .uncompressed or added.len == 0) return added.len;
        const stored = try out.compress(chunk.leaf.compression, added, .{}, 0);
        if (from == 0) try out.kept.dictionary.keep(out.allocator, .{ .encoding = .plain, .size = added.len }, stored);
        return stored.len;
    }

    fn sizeWithout(chunk: *ChunkWriter, out: *FileOutput) ChunkError!usize {
        const any = std.math.maxInt(usize);
        if (chunk.leaf.encoding) |given| return chunk.sizeAs(out, &.{}, given, any);
        chunk.tried = true;
        chunk.encoding = .plain;
        var least = try chunk.sizeAs(out, &.{}, .plain, any);
        var below = least - least / 20;
        const others: []const metadata.Encoding = switch (chunk.leaf.physical_type) {
            .int32, .int64 => &.{.delta_binary_packed},
            .float, .double => &.{.byte_stream_split},
            .byte_array => &.{ .delta_length_byte_array, .delta_byte_array },
            .fixed_len_byte_array => &.{.delta_byte_array},
            .boolean => &.{.rle},
            else => unreachable,
        };
        for (others) |encoding| {
            const size = try chunk.sizeAs(out, &.{}, encoding, below);
            if (size >= below) continue;
            chunk.encoding = encoding;
            least = size;
            below = size;
        }
        return least;
    }

    fn sizeAs(chunk: *ChunkWriter, out: *FileOutput, indices: []const u32, encoding: metadata.Encoding, below: usize) ChunkError!usize {
        const body = try chunk.build(out, indices, encoding);
        if (chunk.leaf.compression.codec == .uncompressed) return body.size;
        const stored = try chunk.compressed(out, body);
        const size = if (out.options.page_version == .v2) @min(stored.len, body.size) else stored.len;
        const form = if (indices.len > 0) &out.kept.with else &out.kept.without;
        if (size < below) try form.keep(out.allocator, body, stored);
        return size;
    }

    fn build(chunk: *ChunkWriter, out: *FileOutput, indices: []const u32, encoding: metadata.Encoding) ChunkError!Body {
        const page = &chunk.page;
        const leaf = chunk.leaf;
        out.payload.clearRetainingCapacity();
        try out.payload.ensureTotalCapacityPrecise(6 * page.entries + 4 * indices.len + 64);
        const prefixed = out.options.page_version == .v1;
        var body: Body = .{ .encoding = encoding };
        if (leaf.max_repetition_level > 0) body.sections.repetition = try writeLevels(&out.payload, .{ .each = page.repetition.items }, leaf.max_repetition_level, prefixed);
        if (leaf.isNested()) {
            body.sections.definition = try writeLevels(&out.payload, .{ .each = page.definition.items }, leaf.max_definition_level, prefixed);
        } else if (leaf.max_definition_level > 0 and page.values == page.entries) {
            body.sections.definition = try writeLevels(&out.payload, .{ .present = page.entries }, 1, prefixed);
        } else if (leaf.max_definition_level > 0) {
            try page.definition.resize(out.allocator, page.entries);
            bits.spread(page.definition.items, page.validity.items, 0);
            body.sections.definition = try writeLevels(&out.payload, .{ .each = page.definition.items }, 1, prefixed);
        }
        if (!prefixed) body.prefix = body.sections.repetition + body.sections.definition;
        if (indices.len > 0) {
            try encodings.encodeIndices(&out.payload.writer, indices, chunk.dictionary.count);
        } else if (encoding != .plain) try chunk.encodeValues(out, encoding);
        body.size = out.payload.written().len + if (encoding == .plain) page.plain.len() else 0;
        return body;
    }

    fn compressed(chunk: *ChunkWriter, out: *FileOutput, body: Body) ChunkError![]const u8 {
        return out.compress(chunk.leaf.compression, out.payload.written(), if (body.encoding == .plain) chunk.page.plain else .{}, body.prefix);
    }

    fn spellOut(chunk: *ChunkWriter, out: *FileOutput, indices: []const u32) ChunkError!void {
        var total: usize = 0;
        for (indices) |index| total += chunk.dictionary.plainOf(index).len;
        const values = try chunk.page.plain.add(out.allocator, total, chunk.mostPlain(out));
        var at: usize = 0;
        for (indices) |index| {
            const value = chunk.dictionary.plainOf(index);
            encodings.copyBytes(values[at..][0..value.len], value);
            at += value.len;
        }
    }

    fn dropDictionary(chunk: *ChunkWriter, out: *FileOutput) ChunkError!void {
        chunk.indexed = false;
        chunk.freeDictionary(out.allocator);
        if (chunk.offset != null) try chunk.place(out);
    }

    fn writePage(chunk: *ChunkWriter, out: *FileOutput, indices: []const u32, ends: bool) ChunkError!void {
        const page = &chunk.page;
        const leaf = chunk.leaf;
        if (chunk.encoding == null and !chunk.indexed and page.values >= @as(usize, if (ends) 1 else least_weighed)) _ = try chunk.sizeWithout(out);
        const encoding: metadata.Encoding = if (indices.len > 0) .rle_dictionary else if (chunk.indexed) .plain else chunk.encoding orelse .plain;
        const form = if (indices.len > 0) &out.kept.with else &out.kept.without;
        const kept = if (form.body) |body| body.encoding == encoding else false;
        var body = if (kept) form.body.? else try chunk.build(out, indices, encoding);
        if (indices.len > 0 and leaf.width() == null) page.plain.list.clearAndFree(out.allocator);
        const packed_body: ?[]const u8 = if (kept) form.stored.items else if (leaf.compression.codec != .uncompressed) try chunk.compressed(out, body) else null;
        const compresses = if (packed_body) |bytes| out.options.page_version == .v1 or bytes.len < body.size else false;
        if (kept and !compresses) body = try chunk.build(out, indices, encoding);
        const stored: [2][]const u8 = if (compresses) .{ packed_body.?, &.{} } else .{ out.payload.written(), if (encoding == .plain) page.plain.bytes() else &.{} };
        const header = try out.describe(PageHeader.write, .{PageHeader{
            .kind = if (out.options.page_version == .v2) .data_page_v2 else .data_page,
            .uncompressed = try pageSize(body.size),
            .stored = try pageSize(stored[0].len + stored[1].len),
            .checksum = out.checksum(stored),
            .entries = try pageSize(page.entries),
            .rows = try pageSize(page.rows),
            .nulls = try pageSize(page.bounds.nulls),
            .encoding = encoding,
            .definition = try pageSize(body.sections.definition),
            .repetition = try pageSize(body.sections.repetition),
            .compressed = compresses,
        }});
        try addSize(&chunk.raw, header.len + body.size);
        chunk.encodings.add(encoding);
        const size = header.len + stored[0].len + stored[1].len;
        try chunk.recordPage(out, if (chunk.waits) chunk.waiting_bytes else out.position, size);
        const parts = [_][]const u8{ header, stored[0], stored[1] };
        if (chunk.waits) {
            const span = try out.storeParts(&parts);
            const last = chunk.waiting.items.len -% 1;
            if (chunk.waiting.items.len > 0 and chunk.waiting.items[last].at + chunk.waiting.items[last].len == span.at) {
                chunk.waiting.items[last].len += span.len;
            } else try chunk.waiting.append(out.allocator, span);
            chunk.waiting_bytes += size;
        } else try out.write(&parts);
        out.kept.forget();
        page.clear(leaf);
        chunk.dictionary.newPage();
    }

    fn endDictionary(chunk: *ChunkWriter, out: *FileOutput) ChunkError!void {
        chunk.indexed = false;
        chunk.encoding = chunk.leaf.knownEncoding();
        if (chunk.offset != null) try chunk.place(out) else chunk.waiting_dictionary = try out.storeParts(&try chunk.dictionaryPage(out));
        chunk.freeDictionary(out.allocator);
    }

    fn place(chunk: *ChunkWriter, out: *FileOutput) ChunkError!void {
        std.debug.assert(chunk.waits);
        chunk.offset = out.position;
        if (chunk.waiting_dictionary) |span| {
            try out.takeStored(span);
            chunk.has_dictionary = true;
        } else if (chunk.dictionary.count > 0) {
            try out.write(&try chunk.dictionaryPage(out));
            chunk.has_dictionary = true;
        }
        chunk.data_offset = out.position;
        for (chunk.pages.items) |*entry| entry.offset += out.position;
        for (chunk.waiting.items) |span| try out.takeStored(span);
        chunk.waiting.clearRetainingCapacity();
        chunk.waits = false;
    }

    fn dictionaryPage(chunk: *ChunkWriter, out: *FileOutput) ChunkError![2][]const u8 {
        const values = chunk.dictionary.plain.items;
        const compression = chunk.leaf.compression;
        const kept = &out.kept.dictionary;
        const is_kept = if (kept.body) |body| body.size == values.len else false;
        const stored = if (is_kept) kept.stored.items else if (compression.codec == .uncompressed) values else try out.compress(compression, values, .{}, 0);
        const header = try out.describe(PageHeader.write, .{PageHeader{ .kind = .dictionary_page, .uncompressed = try pageSize(values.len), .stored = try pageSize(stored.len), .checksum = out.checksum(.{ stored, &.{} }), .entries = try pageSize(chunk.dictionary.count) }});
        try addSize(&chunk.raw, header.len + values.len);
        return .{ header, stored };
    }

    pub fn finish(chunk: *ChunkWriter, out: *FileOutput) ChunkError!void {
        var indices = try chunk.takeIndices(out);
        if (try chunk.weigh(out, indices, 0) == .drop) {
            try chunk.dropDictionary(out);
            indices = &.{};
        }
        if (chunk.waits) try chunk.place(out);
        if (chunk.page.entries > 0) try chunk.writePage(out, indices, true);
        const learned = &chunk.leaf.learned;
        if (chunk.tried) learned.* = .{ .chunks = Learned.most_chunks, .plain = chunk.dropped, .encoding = chunk.encoding } else learned.chunks -|= 1;
        const bounds = &chunk.bounds;
        const stats: ?ChunkStats = if (!out.options.statistics) null else if (bounds.isEmpty()) .{ .nulls = bounds.nulls, .nans = 0, .min = null, .max = null } else .{
            .nulls = bounds.nulls,
            .nans = bounds.nans.count,
            .min = try out.storeBoundOf(chunk.leaf, bounds, false),
            .max = try out.storeBoundOf(chunk.leaf, bounds, true),
        };
        const first_page = out.pages.items.len;
        try out.pages.appendSlice(out.allocator, chunk.pages.items);
        out.chunks.appendAssumeCapacity(.{
            .offset = chunk.offset.?,
            .data_offset = chunk.data_offset,
            .dictionary_offset = if (chunk.has_dictionary) chunk.offset else null,
            .encodings = chunk.encodings,
            .size = out.position - chunk.offset.?,
            .raw_size = chunk.raw,
            .values = chunk.values,
            .stats = stats,
            .first_page = first_page,
            .page_count = chunk.pages.items.len,
        });
    }

    fn recordPage(chunk: *ChunkWriter, out: *FileOutput, offset: u64, size: u64) ChunkError!void {
        const page = &chunk.page;
        const leaf = chunk.leaf;
        if (out.options.page_index and leaf.order != .none) {
            const bounds = &page.bounds;
            var entry: PageEntry = .{ .offset = offset, .size = try pageSize(size), .first_row = chunk.paged_rows, .nulls = bounds.nulls, .null_page = bounds.isEmpty(), .valid = true };
            if (!entry.null_page) {
                const lo = try out.storeBoundOf(leaf, bounds, false);
                const hi = if (lo != null) try out.storeBoundOf(leaf, bounds, true) else null;
                entry.valid = hi != null;
                entry.lo = lo orelse .{};
                entry.hi = hi orelse .{};
            }
            if (out.indexed_pages * @sizeOf(PageEntry) + out.bound_bytes.items.len >= out.options.max_footer_bytes) return error.FooterTooLarge;
            try chunk.pages.append(out.allocator, entry);
            out.indexed_pages += 1;
        }
        chunk.paged_rows += page.rows;
        try chunk.bounds.merge(out.allocator, leaf.order, &page.bounds);
    }

    fn encodeValues(chunk: *ChunkWriter, out: *FileOutput, encoding: metadata.Encoding) ChunkError!void {
        const allocator = out.allocator;
        const plain = chunk.page.plain.bytes();
        const count_of = chunk.page.values;
        try out.payload.ensureUnusedCapacity(2 * plain.len + 256);
        const writer = &out.payload.writer;
        switch (encoding) {
            .delta_binary_packed => switch (chunk.leaf.physical_type) {
                inline .int32, .int64 => |physical| {
                    const Value = if (physical == .int32) i32 else i64;
                    const values = try allocator.alloc(Value, count_of);
                    defer allocator.free(values);
                    for (values, 0..) |*value, i| value.* = std.mem.readInt(Value, plain[i * @sizeOf(Value) ..][0..@sizeOf(Value)], .little);
                    try encodings.encodeBinaryPacked(Value, writer, values);
                },
                else => unreachable,
            },
            .delta_length_byte_array => try encodings.encodeLengthByteArray(allocator, writer, plain, count_of),
            .delta_byte_array => try encodings.encodeByteArray(allocator, writer, plain, count_of, chunk.leaf.width()),
            .byte_stream_split => try encodings.encodeByteStreamSplit(allocator, writer, plain, chunk.leaf.width().?),
            .rle => try encodings.encodeBooleans(allocator, &out.payload, plain, count_of),
            else => unreachable,
        }
    }
};

const PageHeader = struct {
    kind: metadata.PageType,
    uncompressed: i32,
    stored: i32,
    checksum: ?i32,
    entries: i32,
    rows: i32 = 0,
    nulls: i32 = 0,
    encoding: metadata.Encoding = .plain,
    definition: i32 = 0,
    repetition: i32 = 0,
    compressed: bool = false,

    fn write(c: *Compact, header: PageHeader) std.Io.Writer.Error!void {
        try c.put(1, header.kind);
        try c.put(2, header.uncompressed);
        try c.put(3, header.stored);
        try c.put(4, header.checksum);
        switch (header.kind) {
            .data_page => {
                try c.field(5, .@"struct");
                try c.put(1, header.entries);
                try c.put(2, header.encoding);
                try c.put(3, metadata.Encoding.rle);
                try c.put(4, metadata.Encoding.rle);
            },
            .dictionary_page => {
                try c.field(7, .@"struct");
                try c.put(1, header.entries);
                try c.put(2, header.encoding);
            },
            else => {
                try c.field(8, .@"struct");
                try c.put(1, header.entries);
                try c.put(2, header.nulls);
                try c.put(3, header.rows);
                try c.put(4, header.encoding);
                try c.put(5, header.definition);
                try c.put(6, header.repetition);
                try c.put(7, header.compressed);
            },
        }
        try c.stop();
        try c.stop();
    }
};

fn addSize(total: *u64, more: u64) error{FooterTooLarge}!void {
    if (more > std.math.maxInt(i64) - total.*) return error.FooterTooLarge;
    total.* += more;
}

fn pageSize(value: anytype) error{PageTooLarge}!i32 {
    return std.math.cast(i32, value) orelse error.PageTooLarge;
}

fn writeLevels(payload: *std.Io.Writer.Allocating, levels: union(enum) { each: []const u8, present: usize }, maximum: u16, prefixed: bool) ChunkError!usize {
    const start = payload.written().len;
    if (prefixed) try payload.writer.writeInt(u32, 0, .little);
    const body = payload.written().len;
    const width = encodings.bitWidth(maximum);
    switch (levels) {
        .each => |list| try encodings.encodeHybrid(u8, &payload.writer, list, width),
        .present => |count| try encodings.encodeHybridRun(&payload.writer, maximum, count, width),
    }
    const end = payload.written().len;
    if (prefixed) std.mem.writeInt(u32, payload.written()[start..][0..4], std.math.cast(u32, end - body) orelse return error.PageTooLarge, .little);
    return end - start;
}

fn packPresent(dst: []u8, slots: []const u8, width: usize, validity: []const u8, start: usize, len: usize) void {
    switch (width) {
        inline 4, 8 => |known| packWidth(dst, slots, known, validity, start, len),
        else => packWidth(dst, slots, width, validity, start, len),
    }
}

inline fn packWidth(dst: []u8, slots: []const u8, width: usize, validity: []const u8, start: usize, len: usize) void {
    var to: usize = 0;
    var from: usize = 0;
    while (from < len) : (from += 64) {
        const count = @min(64, len - from);
        var marked = bits.load64(validity, start + from);
        if (count < 64) marked &= (@as(u64, 1) << @intCast(count)) - 1;
        if (marked == std.math.maxInt(u64)) {
            @memcpy(dst[to..][0 .. 64 * width], slots[from * width ..][0 .. 64 * width]);
            to += 64 * width;
            continue;
        }
        while (marked != 0) : (marked &= marked - 1) {
            @memcpy(dst[to..][0..width], slots[(from + @ctz(marked)) * width ..][0..width]);
            to += width;
        }
    }
    std.debug.assert(to == dst.len);
}

// --- Statistics ---

const Order = enum { signed, unsigned, ieee, bytes, decimal_bytes, none };

const sign_bit: u64 = 1 << 63;

const Bound = struct { start: usize = 0, len: usize = 0, exact: bool = true, key: u64 = 0 };

const Range = struct {
    count: u64 = 0,
    lo: u64 = 0,
    hi: u64 = 0,

    inline fn add(range: *Range, lo: u64, hi: u64, count: u64) void {
        if (count == 0) return;
        range.lo = if (range.count == 0) lo else @min(range.lo, lo);
        range.hi = if (range.count == 0) hi else @max(range.hi, hi);
        range.count += count;
    }
};

const Bounds = struct {
    nulls: u64 = 0,
    values: Range = .{},
    nans: Range = .{},
    lo_bytes: std.ArrayList(u8) = .empty,
    hi_bytes: std.ArrayList(u8) = .empty,
    lo_key: u128 = 0,
    hi_key: u128 = 0,

    pub fn reset(bounds: *Bounds) void {
        bounds.* = .{ .lo_bytes = bounds.lo_bytes, .hi_bytes = bounds.hi_bytes };
        bounds.lo_bytes.clearRetainingCapacity();
        bounds.hi_bytes.clearRetainingCapacity();
    }

    pub fn deinit(bounds: *Bounds, allocator: std.mem.Allocator) void {
        bounds.lo_bytes.deinit(allocator);
        bounds.hi_bytes.deinit(allocator);
    }

    fn isEmpty(bounds: *const Bounds) bool {
        return bounds.values.count == 0 and bounds.nans.count == 0;
    }

    pub fn addRun(bounds: *Bounds, physical: metadata.PhysicalType, order: Order, bytes: []const u8) void {
        switch (physical) {
            .int32 => bounds.addIntegers(u32, order, bytes),
            .int64 => bounds.addIntegers(u64, order, bytes),
            .float => bounds.addFloats(u32, bytes),
            .double => bounds.addFloats(u64, bytes),
            else => unreachable,
        }
    }

    fn addIntegers(bounds: *Bounds, comptime Bits: type, order: Order, bytes: []const u8) void {
        const range = integerRange(Bits, bytes, signOf(Bits, order));
        bounds.values.add(range.lo, range.hi, bytes.len / @sizeOf(Bits));
    }

    fn addFloats(bounds: *Bounds, comptime Bits: type, bytes: []const u8) void {
        const range = floatRange(Bits, bytes);
        bounds.values.add(range.lo, range.hi, bytes.len / @sizeOf(Bits) - range.nans);
        bounds.nans.add(range.nan_lo, range.nan_hi, range.nans);
    }

    pub fn addBytes(bounds: *Bounds, allocator: std.mem.Allocator, order: Order, value: []const u8) error{OutOfMemory}!void {
        defer bounds.values.count += 1;
        const first = bounds.values.count == 0;
        const key = leadingKey(order, value);
        const keyed = !first and (order == .bytes or (value.len == bounds.lo_bytes.items.len and value.len == bounds.hi_bytes.items.len));
        if (keyed and key > bounds.lo_key and key < bounds.hi_key) return;
        if (first or (if (keyed and key != bounds.lo_key) key < bounds.lo_key else compareBytes(order, value, bounds.lo_bytes.items) == .lt)) {
            try replace(allocator, &bounds.lo_bytes, value);
            bounds.lo_key = key;
        }
        if (first or (if (keyed and key != bounds.hi_key) key > bounds.hi_key else compareBytes(order, value, bounds.hi_bytes.items) == .gt)) {
            try replace(allocator, &bounds.hi_bytes, value);
            bounds.hi_key = key;
        }
    }

    pub fn addBytesRun(bounds: *Bounds, allocator: std.mem.Allocator, order: Order, width: usize, values: []const u8) error{OutOfMemory}!void {
        if (values.len == 0) return;
        const flip: u64 = if (order == .decimal_bytes) sign_bit else 0;
        var lo: u64 = std.math.maxInt(u64);
        var hi: u64 = 0;
        var at: usize = 0;
        while (at < values.len) : (at += width) {
            const key = @byteSwap(bits.loadBytes(values, at, width)) ^ flip;
            lo = @min(lo, key);
            hi = @max(hi, key);
        }
        const count = bounds.values.count + values.len / width;
        for ([_]u64{ lo, hi }) |key| {
            const value = std.mem.toBytes(std.mem.nativeToBig(u64, key ^ flip));
            try bounds.addBytes(allocator, order, value[0..width]);
        }
        bounds.values.count = count;
    }

    pub fn merge(bounds: *Bounds, allocator: std.mem.Allocator, order: Order, page: *const Bounds) error{OutOfMemory}!void {
        bounds.nulls += page.nulls;
        bounds.nans.add(page.nans.lo, page.nans.hi, page.nans.count);
        if (page.values.count == 0) return;
        if (order != .bytes and order != .decimal_bytes) return bounds.values.add(page.values.lo, page.values.hi, page.values.count);
        const count = bounds.values.count + page.values.count;
        try bounds.addBytes(allocator, order, page.lo_bytes.items);
        try bounds.addBytes(allocator, order, page.hi_bytes.items);
        bounds.values.count = count;
    }
};

fn replace(allocator: std.mem.Allocator, list: *std.ArrayList(u8), value: []const u8) error{OutOfMemory}!void {
    list.clearRetainingCapacity();
    try list.appendSlice(allocator, value);
}

fn signOf(comptime Bits: type, order: Order) Bits {
    return if (order == .signed) 1 << (@bitSizeOf(Bits) - 1) else 0;
}

fn leadingKey(order: Order, value: []const u8) u128 {
    const key = bits.shortKey(value);
    return if (order == .decimal_bytes) key ^ (1 << 127) else key;
}

const run_step = 64;

fn integerRange(comptime Bits: type, bytes: []const u8, flip: Bits) struct { lo: Bits, hi: Bits } {
    const width = @sizeOf(Bits);
    const lanes = run_step / width;
    const Keys = @Vector(lanes, Bits);
    var lows: Keys = @splat(std.math.maxInt(Bits));
    var highs: Keys = @splat(0);
    var at: usize = 0;
    while (at + run_step <= bytes.len) : (at += run_step) {
        const keys = bits.loadAs(Keys, bytes[at..][0..run_step]) ^ @as(Keys, @splat(flip));
        lows = @min(lows, keys);
        highs = @max(highs, keys);
    }
    var lo = @reduce(.Min, lows);
    var hi = @reduce(.Max, highs);
    while (at < bytes.len) : (at += width) {
        const key = std.mem.readInt(Bits, bytes[at..][0..width], .little) ^ flip;
        lo = @min(lo, key);
        hi = @max(hi, key);
    }
    return .{ .lo = lo, .hi = hi };
}

fn floatRange(comptime Bits: type, bytes: []const u8) struct { lo: Bits, hi: Bits, nan_lo: Bits, nan_hi: Bits, nans: u64 } {
    const width = @sizeOf(Bits);
    const lanes = run_step / width;
    const Keys = @Vector(lanes, Bits);
    const max: Bits = std.math.maxInt(Bits);
    const sign: Bits = 1 << (@bitSizeOf(Bits) - 1);
    const infinity: Bits = if (Bits == u32) 0x7f800000 else 0x7ff0000000000000;
    var lows: Keys = @splat(max);
    var highs: Keys = @splat(0);
    var nan_lows: Keys = @splat(max);
    var nan_highs: Keys = @splat(0);
    var nan_counts: Keys = @splat(0);
    var padded: [run_step]u8 = undefined;
    var at: usize = 0;
    while (at < bytes.len) : (at += run_step) {
        const rest = bytes[at..];
        const step: *const [run_step]u8 = if (rest.len >= run_step) rest[0..run_step] else blk: {
            @memcpy(padded[0..rest.len], rest);
            var filled = rest.len;
            while (filled < run_step) : (filled += width) @memcpy(padded[filled..][0..width], rest[rest.len - width ..]);
            break :blk &padded;
        };
        const raw = bits.loadAs(Keys, step);
        const negative = raw >= @as(Keys, @splat(sign));
        const keys = @select(Bits, negative, ~raw, raw | @as(Keys, @splat(sign)));
        const nan = (raw & @as(Keys, @splat(sign - 1))) > @as(Keys, @splat(infinity));
        lows = @min(lows, @select(Bits, nan, @as(Keys, @splat(max)), keys));
        highs = @max(highs, @select(Bits, nan, @as(Keys, @splat(0)), keys));
        nan_lows = @min(nan_lows, @select(Bits, nan, keys, @as(Keys, @splat(max))));
        nan_highs = @max(nan_highs, @select(Bits, nan, keys, @as(Keys, @splat(0))));
        const counted: Keys = if (rest.len >= run_step) @splat(1) else counted: {
            var ones: [lanes]Bits = @splat(0);
            @memset(ones[0 .. rest.len / width], 1);
            break :counted ones;
        };
        nan_counts += @select(Bits, nan, counted, @as(Keys, @splat(0)));
    }
    return .{ .lo = @reduce(.Min, lows), .hi = @reduce(.Max, highs), .nan_lo = @reduce(.Min, nan_lows), .nan_hi = @reduce(.Max, nan_highs), .nans = @reduce(.Add, nan_counts) };
}

fn boundKey(bounds: *const Bounds, is_max: bool) u64 {
    const range = if (bounds.values.count > 0) bounds.values else bounds.nans;
    return if (is_max) range.hi else range.lo;
}

fn shorten(value: []const u8, limit: usize, text: bool, is_max: bool, raised: *[4]u8) ?[2][]const u8 {
    var end = characterStart(value, limit, text);
    while (end > 0) {
        if (!is_max) return .{ value[0..end], &.{} };
        const last = characterStart(value, end - 1, text);
        if (raise(value[last..end], text, raised)) |next| return .{ value[0..last], next };
        end = last;
    }
    return null;
}

fn characterStart(value: []const u8, index: usize, text: bool) usize {
    var start = index;
    while (text and start > 0 and index - start < 3 and value[start] & 0xc0 == 0x80) start -= 1;
    return start;
}

fn raise(last: []const u8, text: bool, buffer: *[4]u8) ?[]const u8 {
    const next = buffer[0..last.len];
    @memcpy(next, last);
    var i = last.len - 1;
    while (i > 0 and next[i] == 0xbf) : (i -= 1) next[i] = 0x80;
    next[i] +%= 1;
    return if (if (text) bits.isUtf8(next) else next[0] != 0) next else null;
}

const ChunkStats = struct {
    nulls: u64,
    nans: u64,
    min: ?Bound,
    max: ?Bound,
};

fn orderOf(node: metadata.SchemaNode, physical: metadata.PhysicalType) Order {
    const integer = physical == .int32 or physical == .int64;
    const bytes = physical == .byte_array or physical == .fixed_len_byte_array;
    const decimal: Order = if (integer) .signed else if (bytes) .decimal_bytes else .none;
    if (node.logical_type) |logical| switch (logical) {
        .integer => |known| if (integer and !known.signed) return .unsigned,
        .decimal => return decimal,
        .float16 => if (physical == .fixed_len_byte_array) return .ieee,
        .unknown => return .none,
        else => {},
    } else if (node.converted_type) |converted| switch (converted) {
        .uint_8, .uint_16, .uint_32, .uint_64 => if (integer) return .unsigned,
        .decimal => return decimal,
        .interval => return .none,
        else => {},
    };
    return switch (physical) {
        .boolean => .unsigned,
        .int32, .int64 => .signed,
        .float, .double => .ieee,
        .byte_array, .fixed_len_byte_array => .bytes,
        else => .none,
    };
}

fn floatWidth(physical: metadata.PhysicalType) ?u7 {
    return switch (physical) {
        .float => 32,
        .double => 64,
        .fixed_len_byte_array => 16,
        else => null,
    };
}

fn floatBits(physical: metadata.PhysicalType, bytes: []const u8) u64 {
    return switch (physical) {
        .float => std.mem.readInt(u32, bytes[0..4], .little),
        .double => std.mem.readInt(u64, bytes[0..8], .little),
        .fixed_len_byte_array => std.mem.readInt(u16, bytes[0..2], .little),
        else => unreachable,
    };
}

fn isNanBits(raw: u64, width: u7) bool {
    return switch (width) {
        16 => std.math.isNan(@as(f16, @bitCast(@as(u16, @truncate(raw))))),
        32 => std.math.isNan(@as(f32, @bitCast(@as(u32, @truncate(raw))))),
        else => std.math.isNan(@as(f64, @bitCast(raw))),
    };
}

fn totalKey(raw: u64, width: u7) u64 {
    const sign = signBitOf(width);
    return if (raw & sign != 0) ~raw & (sign | (sign - 1)) else raw | sign;
}

fn totalBits(key: u64, width: u7) u64 {
    const sign = signBitOf(width);
    return if (key & sign != 0) key & ~sign else ~key & (sign | (sign - 1));
}

fn signBitOf(width: u7) u64 {
    return @as(u64, 1) << @intCast(width - 1);
}

fn encodeKey(physical: metadata.PhysicalType, order: Order, key: u64, out: *[8]u8) []const u8 {
    switch (physical) {
        .boolean => {
            out[0] = @truncate(key);
            return out[0..1];
        },
        .int32 => {
            std.mem.writeInt(u32, out[0..4], @as(u32, @truncate(key)) ^ signOf(u32, order), .little);
            return out[0..4];
        },
        .int64 => {
            std.mem.writeInt(u64, out, key ^ signOf(u64, order), .little);
            return out[0..8];
        },
        .float => {
            std.mem.writeInt(u32, out[0..4], @truncate(totalBits(key, 32)), .little);
            return out[0..4];
        },
        .double => {
            std.mem.writeInt(u64, out, totalBits(key, 64), .little);
            return out[0..8];
        },
        .fixed_len_byte_array => {
            std.mem.writeInt(u16, out[0..2], @truncate(totalBits(key, 16)), .little);
            return out[0..2];
        },
        else => unreachable,
    }
}

fn compareBytes(order: Order, a: []const u8, b: []const u8) std.math.Order {
    return switch (order) {
        .decimal_bytes => compareSignedBigEndian(a, b),
        else => std.mem.order(u8, a, b),
    };
}

fn compareSignedBigEndian(a: []const u8, b: []const u8) std.math.Order {
    const n = @max(a.len, b.len);
    const pad_a = n - a.len;
    const pad_b = n - b.len;
    const fill_a: u8 = if (a.len > 0 and a[0] & 0x80 != 0) 0xff else 0;
    const fill_b: u8 = if (b.len > 0 and b[0] & 0x80 != 0) 0xff else 0;
    for (0..n) |i| {
        const x = if (i < pad_a) fill_a else a[i - pad_a];
        const y = if (i < pad_b) fill_b else b[i - pad_b];
        if (x != y) {
            if (i == 0) return std.math.order(@as(i8, @bitCast(x)), @as(i8, @bitCast(y)));
            return std.math.order(x, y);
        }
    }
    return .eq;
}

// --- Tests ---

fn testIntPage(low: i64, high: i64) PageEntry {
    return .{ .offset = 0, .size = 0, .first_row = 0, .nulls = 0, .null_page = false, .valid = true, .lo = .{ .key = @as(u64, @bitCast(low)) ^ sign_bit }, .hi = .{ .key = @as(u64, @bitCast(high)) ^ sign_bit } };
}

test "[unit] - [page index]: boundary order is ascending, descending, or unordered" {
    var out: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer out.deinit();
    var writer = try Writer.init(std.testing.allocator, &out.writer, &.{.{ .name = "x", .physical_type = .int32 }}, .{});
    defer writer.deinit();
    const null_page: PageEntry = .{ .offset = 0, .size = 0, .first_row = 0, .nulls = 2, .null_page = true, .valid = true };

    try std.testing.expectEqual(@as(i32, 1), boundaryOrder(&writer.output, &.{ testIntPage(1, 2), testIntPage(2, 5), testIntPage(5, 9) }, .signed));
    try std.testing.expectEqual(@as(i32, 2), boundaryOrder(&writer.output, &.{ testIntPage(5, 9), testIntPage(2, 5), testIntPage(1, 2) }, .signed));
    try std.testing.expectEqual(@as(i32, 0), boundaryOrder(&writer.output, &.{ testIntPage(1, 9), testIntPage(2, 3) }, .signed));
    try std.testing.expectEqual(@as(i32, 1), boundaryOrder(&writer.output, &.{ testIntPage(1, 2), null_page, testIntPage(2, 5) }, .signed));
    try std.testing.expectEqual(@as(i32, 0), boundaryOrder(&writer.output, &.{null_page}, .signed));
}

test "[failure] - [page header]: a size past the i32 header field is refused" {
    try std.testing.expectEqual(@as(i32, std.math.maxInt(i32)), try pageSize(std.math.maxInt(i32)));
    try std.testing.expectError(error.PageTooLarge, pageSize(@as(u64, 1) << 31));
}

test "[unit] - [page store]: blocks that no page is in make room for a dictionary" {
    const gpa = std.testing.allocator;
    const block = PageStore.block_bytes;
    var store: PageStore = .{};
    defer store.deinit(gpa);
    const bytes = try gpa.alloc(u8, 3 * block + 1);
    defer gpa.free(bytes);
    @memset(bytes, 7);
    try store.append(gpa, bytes);
    store.giveUp(gpa, 2 * block);
    try std.testing.expectEqual(@as(usize, 4), store.blocks.items.len);
    store.len = 0;
    store.giveUp(gpa, block / 2);
    try std.testing.expectEqual(@as(usize, 4), store.blocks.items.len);
    store.giveUp(gpa, block / 2);
    try std.testing.expectEqual(@as(usize, 3), store.blocks.items.len);
    try store.append(gpa, "page");
    store.giveUp(gpa, 10 * block);
    try std.testing.expectEqual(@as(usize, 1), store.blocks.items.len);
    var written: std.Io.Writer.Allocating = .init(gpa);
    defer written.deinit();
    try store.write(&written.writer, .{ .at = 0, .len = 4 });
    try std.testing.expectEqualStrings("page", written.written());
}

fn expectHybrid(levels: []const u16, bit_width: u8, expected: []const u8) !void {
    var buf: [256]u8 = undefined;
    var out = std.Io.Writer.fixed(&buf);
    try encodings.encodeHybrid(u16, &out, levels, bit_width);
    try std.testing.expectEqualSlices(u8, expected, out.buffered());
    var decoder = try encodings.RleDecoder.init(out.buffered(), bit_width);
    var decoded: [256]u16 = undefined;
    try decoder.decode(u16, decoded[0..levels.len]);
    try std.testing.expectEqualSlices(u16, levels, decoded[0..levels.len]);
}

test "[unit] - [level encoder]: thirty equal levels form one RLE run" {
    try expectHybrid(&@as([30]u16, @splat(1)), 1, &.{ 0x3c, 0x01 });
}

test "[edge] - [level encoder]: eight equal levels at bit width 1 stay bit-packed" {
    try expectHybrid(&@as([8]u16, @splat(1)), 1, &.{ 0x03, 0xff });
}

test "[unit] - [level encoder]: alternating levels form one bit-packed group" {
    try expectHybrid(&.{ 0, 1, 0, 1, 0, 1, 0, 1 }, 1, &.{ 0x03, 0xaa });
}

test "[edge] - [level encoder]: all-null levels form one RLE run of zeros" {
    try expectHybrid(&@as([24]u16, @splat(0)), 1, &.{ 0x30, 0x00 });
}

test "[edge] - [level encoder]: a section ending mid-group zero-fills its last group" {
    try expectHybrid(&.{ 0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0 }, 1, &.{ 0x05, 0xaa, 0x0a });
}

test "[edge] - [level encoder]: a literal run takes values from the RLE run after it" {
    var levels: [43]u16 = @splat(0);
    levels[1] = 1;
    try expectHybrid(&levels, 1, &.{ 0x03, 0x02, 0x46, 0x00 });
}

test "[unit] - [level encoder]: runs around a group of 8 mix RLE and bit-packed runs" {
    var levels: [23]u16 = undefined;
    for (levels[0..8], 0..) |*level, i| level.* = if (i % 2 == 0) 1 else 2;
    @memset(levels[8..20], 3);
    levels[20..23].* = .{ 0, 1, 2 };
    try expectHybrid(&levels, 2, &.{ 0x03, 0x99, 0x99, 0x18, 0x03, 0x03, 0x24, 0x00 });
}

test "[unit] - [level encoder]: bit width 9 stores RLE values in two bytes" {
    try expectHybrid(&@as([8]u16, @splat(300)), 9, &.{ 0x10, 0x2c, 0x01 });
}

test "[unit] - [level encoder]: bit width 9 packs a group into nine bytes" {
    try expectHybrid(&.{ 256, 0, 0, 0, 0, 0, 0, 0 }, 9, &.{ 0x03, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00 });
}

test "[unit] - [level encoder]: a level section starts with its byte length" {
    var payload: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer payload.deinit();
    _ = try writeLevels(&payload, .{ .each = &@as([30]u8, @splat(1)) }, 1, true);
    try std.testing.expectEqualSlices(u8, &.{ 0x02, 0x00, 0x00, 0x00, 0x3c, 0x01 }, payload.written());
}

test "[property] - [level encoder]: levels decode to the input through the reader's decoder" {
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    const maxima = [_]u16{ 1, 2, 3, 7, 255, 256, 65535 };
    var levels: [200]u16 = undefined;
    var encoded: [2048]u8 = undefined;
    for (0..200) |_| {
        const maximum = maxima[random.uintLessThan(usize, maxima.len)];
        const count = random.uintLessThan(usize, levels.len + 1);
        var i: usize = 0;
        while (i < count) {
            const value = random.uintAtMost(u16, maximum);
            const run = @min(count - i, 1 + random.uintLessThan(usize, 20));
            @memset(levels[i..][0..run], value);
            i += run;
        }
        var out = std.Io.Writer.fixed(&encoded);
        try encodings.encodeHybrid(u16, &out, levels[0..count], encodings.bitWidth(maximum));
        var decoder = try encodings.RleDecoder.init(out.buffered(), encodings.bitWidth(maximum));
        var decoded: [200]u16 = undefined;
        try decoder.decode(u16, decoded[0..count]);
        try std.testing.expectEqualSlices(u16, levels[0..count], decoded[0..count]);
    }
}

test "[edge] - [cut bounds]: a bound of text is cut between characters, and its last one is raised" {
    const cases = [_]struct { value: []const u8, limit: usize, min: ?[]const u8, max: ?[]const u8, text: bool = true }{
        .{ .value = "a\u{e9}x", .limit = 2, .min = "a", .max = "b" },
        .{ .value = "a\u{e9}x", .limit = 3, .min = "a\u{e9}", .max = "a\u{ea}" },
        .{ .value = "\u{6f3f}x", .limit = 3, .min = "\u{6f3f}", .max = "\u{6f40}" },
        .{ .value = "a\u{7ff}x", .limit = 3, .min = "a\u{7ff}", .max = "b" },
        .{ .value = "a\u{d7ff}x", .limit = 4, .min = "a\u{d7ff}", .max = "b" },
        .{ .value = "\u{10ffff}x", .limit = 4, .min = "\u{10ffff}", .max = null },
        .{ .value = "\x7fx", .limit = 1, .min = "\x7f", .max = null },
        .{ .value = "\u{6f22}\u{5b57}", .limit = 2, .min = null, .max = null },
        .{ .value = "a\u{e9}x", .limit = 2, .min = "a\xc3", .max = "a\xc4", .text = false },
        .{ .value = "a\xff\xffx", .limit = 3, .min = "a\xff\xff", .max = "b", .text = false },
        .{ .value = "\xff\xffx", .limit = 2, .min = "\xff\xff", .max = null, .text = false },
    };
    for (cases) |case| for ([_]?[]const u8{ case.min, case.max }, [_]bool{ false, true }) |expected, is_max| {
        errdefer std.debug.print("{x} cut to {d}, max {}\n", .{ case.value, case.limit, is_max });
        var raised: [4]u8 = undefined;
        const parts = shorten(case.value, case.limit, case.text, is_max, &raised) orelse {
            try std.testing.expect(expected == null);
            continue;
        };
        const bound = try std.mem.concat(std.testing.allocator, u8, &parts);
        defer std.testing.allocator.free(bound);
        try std.testing.expectEqualStrings(expected orelse return error.TestUnexpectedResult, bound);
    };
}

test "[unit] - [decimal order]: compares two's complement values of different lengths" {
    try std.testing.expectEqual(std.math.Order.lt, compareSignedBigEndian(&.{0xff}, &.{0x00}));
    try std.testing.expectEqual(std.math.Order.lt, compareSignedBigEndian(&.{0xff}, &.{ 0x00, 0x00 }));
    try std.testing.expectEqual(std.math.Order.eq, compareSignedBigEndian(&.{0xff}, &.{ 0xff, 0xff }));
    try std.testing.expectEqual(std.math.Order.lt, compareSignedBigEndian(&.{0x7f}, &.{ 0x00, 0x80 }));
    try std.testing.expectEqual(std.math.Order.gt, compareSignedBigEndian(&.{ 0x00, 0x05 }, &.{ 0xff, 0xfb }));
    try std.testing.expectEqual(std.math.Order.eq, compareSignedBigEndian(&.{}, &.{0x00}));
}

test "[property] - [decimal order]: values compare as their numbers, however many bytes each has" {
    const numbers = [_]i32{ -40000, -32768, -300, -129, -128, -5, -1, 0, 1, 5, 127, 128, 255, 300, 32767, 40000 };
    for (numbers) |a| for (numbers) |b| {
        var wide_a: [4]u8 = undefined;
        var wide_b: [4]u8 = undefined;
        std.mem.writeInt(i32, &wide_a, a, .big);
        std.mem.writeInt(i32, &wide_b, b, .big);
        for ([_]u5{ 0, 1, 2, 3 }) |skip_a| for ([_]u5{ 0, 1, 2, 3 }) |skip_b| {
            if (a << 8 * skip_a >> 8 * skip_a != a or b << 8 * skip_b >> 8 * skip_b != b) continue;
            try std.testing.expectEqual(std.math.order(a, b), compareSignedBigEndian(wide_a[skip_a..], wide_b[skip_b..]));
        };
    };
}

test "[unit] - [float order]: total keys follow IEEE 754 totalOrder, with -0.0 below +0.0" {
    const values = [_]f64{ -std.math.nan(f64), -std.math.inf(f64), -2.0, -0.5, -0.0, 0.0, 0.5, 2.0, std.math.inf(f64), std.math.nan(f64) };
    for (values[0 .. values.len - 1], values[1..]) |low, high| {
        try std.testing.expect(totalKey(@bitCast(low), 64) < totalKey(@bitCast(high), 64));
    }
    for (values) |value| try std.testing.expectEqual(@as(u64, @bitCast(value)), totalBits(totalKey(@bitCast(value), 64), 64));
    try std.testing.expect(totalKey(@as(u32, @bitCast(@as(f32, -0.0))), 32) < totalKey(@as(u32, @bitCast(@as(f32, 0.0))), 32));
    try std.testing.expect(totalKey(@as(u16, @bitCast(@as(f16, -0.0))), 16) < totalKey(@as(u16, @bitCast(@as(f16, 0.0))), 16));
}

test "[unit] - [float order]: keys round-trip through encodeKey at each float width" {
    var out: [8]u8 = undefined;
    const halves = [_]f16{ -std.math.inf(f16), -1.0, -0.0, 0.0, 0x1p-24, std.math.inf(f16) };
    for (halves) |value| {
        const bytes = encodeKey(.fixed_len_byte_array, .ieee, totalKey(@as(u16, @bitCast(value)), 16), &out);
        try std.testing.expectEqual(@as(u16, @bitCast(value)), std.mem.readInt(u16, bytes[0..2], .little));
    }
    const singles = [_]f32{ -std.math.inf(f32), -0.0, 0.0, 1.5 };
    for (singles) |value| {
        const bytes = encodeKey(.float, .ieee, totalKey(@as(u32, @bitCast(value)), 32), &out);
        try std.testing.expectEqual(@as(u32, @bitCast(value)), std.mem.readInt(u32, bytes[0..4], .little));
    }
    try std.testing.expect(isNanBits(@as(u16, @bitCast(std.math.nan(f16))), 16));
    try std.testing.expect(!isNanBits(@as(u64, @bitCast(-std.math.inf(f64))), 64));
}

fn addEach(bounds: *Bounds, physical: metadata.PhysicalType, order: Order, bytes: []const u8) void {
    const width = physical.fixedWidth(0).?;
    var at: usize = 0;
    while (at < bytes.len) : (at += width) {
        const raw: u64 = if (width == 4) std.mem.readInt(u32, bytes[at..][0..4], .little) else std.mem.readInt(u64, bytes[at..][0..8], .little);
        const key = if (floatWidth(physical)) |float_width| totalKey(raw, float_width) else raw ^ if (width == 4) signOf(u32, order) else signOf(u64, order);
        const is_nan = if (floatWidth(physical)) |float_width| isNanBits(raw, float_width) else false;
        (if (is_nan) &bounds.nans else &bounds.values).add(key, key, 1);
    }
}

test "[property] - [bounds]: a run of numbers has the bounds of its values added one by one" {
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    const Case = struct { physical: metadata.PhysicalType, order: Order };
    const cases = [_]Case{
        .{ .physical = .int32, .order = .signed }, .{ .physical = .int32, .order = .unsigned },
        .{ .physical = .int64, .order = .signed }, .{ .physical = .int64, .order = .unsigned },
        .{ .physical = .float, .order = .ieee },   .{ .physical = .double, .order = .ieee },
    };
    var bytes: [8 * 40]u8 = undefined;
    for (cases) |case| {
        const width = case.physical.fixedWidth(0).?;
        for (0..400) |round| {
            var run: Bounds = .{};
            var each: Bounds = .{};
            for (0..2) |_| {
                const count = random.uintLessThan(usize, 40);
                const values = bytes[0 .. count * width];
                random.bytes(values);
                if (case.order == .ieee) for (0..count) |i| {
                    const top = values[(i + 1) * width - 2 ..][0..2];
                    switch (random.uintLessThan(u8, if (round % 4 == 0) 1 else 5)) {
                        0 => top.* = if (width == 4) .{ 0xc0, 0x7f } else .{ 0xf8, 0x7f },
                        1 => @memset(values[i * width ..][0..width], 0),
                        2 => {
                            @memset(values[i * width ..][0..width], 0);
                            top.* = if (width == 4) .{ 0x80, 0x7f } else .{ 0xf0, 0x7f };
                        },
                        else => {},
                    }
                    if (random.boolean()) top[1] ^= 0x80;
                };
                run.addRun(case.physical, case.order, values);
                addEach(&each, case.physical, case.order, values);
            }
            try std.testing.expectEqual(each.values, run.values);
            try std.testing.expectEqual(each.nans, run.nans);
        }
    }
}

test "[property] - [bounds]: a run of short byte values has the bounds of its values added one by one" {
    const gpa = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    const alphabet = [_]u8{ 0x00, 0x7f, 0x80, 0xff };
    for ([_]Order{ .bytes, .decimal_bytes }) |order| for (1..9) |width| for (0..60) |_| {
        var run: Bounds = .{};
        defer run.deinit(gpa);
        var each: Bounds = .{};
        defer each.deinit(gpa);
        for (0..2) |_| {
            var bytes: [8 * 12]u8 = undefined;
            const values = bytes[0 .. width * random.uintAtMost(usize, 12)];
            for (values) |*byte| byte.* = alphabet[random.uintLessThan(usize, alphabet.len)];
            try run.addBytesRun(gpa, order, width, values);
            var at: usize = 0;
            while (at < values.len) : (at += width) try each.addBytes(gpa, order, values[at..][0..width]);
        }
        try std.testing.expectEqual(each.values.count, run.values.count);
        try std.testing.expectEqualSlices(u8, each.lo_bytes.items, run.lo_bytes.items);
        try std.testing.expectEqualSlices(u8, each.hi_bytes.items, run.hi_bytes.items);
    };
}

test "[property] - [bounds]: byte bounds are the least and greatest values, whatever their leading bytes" {
    const gpa = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    for ([_]Order{ .bytes, .decimal_bytes }) |order| for (0..250) |round| {
        var bounds: Bounds = .{};
        defer bounds.deinit(gpa);
        var values: [24][20]u8 = undefined;
        var lens: [24]usize = undefined;
        const alphabet = [_]u8{ 0x00, 0x01, 0x7f, 0x80, 0xff };
        const shared = random.uintLessThan(usize, 19);
        const one_length = random.boolean();
        const length = random.uintLessThan(usize, 21);
        var lo: usize = 0;
        var hi: usize = 0;
        for (&values, &lens, 0..) |*value, *len, i| {
            for (value, 0..) |*byte, k| byte.* = if (k < shared and i > 0) values[0][k] else alphabet[random.uintLessThan(usize, if (round % 3 == 0) 2 else 5)];
            len.* = if (one_length) length else random.uintLessThan(usize, 21);
            try bounds.addBytes(gpa, order, value[0..len.*]);
            if (compareBytes(order, value[0..len.*], values[lo][0..lens[lo]]) == .lt) lo = i;
            if (compareBytes(order, value[0..len.*], values[hi][0..lens[hi]]) == .gt) hi = i;
        }
        try std.testing.expectEqualSlices(u8, values[lo][0..lens[lo]], bounds.lo_bytes.items);
        try std.testing.expectEqualSlices(u8, values[hi][0..lens[hi]], bounds.hi_bytes.items);
        try std.testing.expectEqual(@as(u64, values.len), bounds.values.count);
    };
}
