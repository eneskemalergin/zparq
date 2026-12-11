//! Writes Parquet files to a caller-owned synchronous sink. Values are PLAIN, in the
//! encoding set for their physical type (`WriterOptions.encodings`), or dictionary encoded
//! within a bound (`WriterOptions.dictionary`). Each page, in version 1 or 2, is compressed
//! with the codec of the file.
//!
//! Columns arrive in schema order. Each append borrows its input only for the call and ends
//! its pages with it, unless small appends are combined. Footer metadata grows with row
//! groups. finish writes the page indexes, then the footer, and flushes; deinit only frees
//! memory. The pages are made in `chunk_writer.zig`; this file has the schema, the options,
//! the page indexes, and the footer.
//!
//! Statistics are computed while values are added to a page. Bounds follow the
//! column order of the logical type: signed or unsigned integers, floats in the
//! IEEE 754 total order (NaN counted apart, and bounded by NaN only when every
//! value is NaN), byte-wise for strings and binary, and signed big-endian for
//! decimals. Columns without a defined order (INT96) carry null counts only.

const std = @import("std");

const batch_mod = @import("batch.zig");
const bits = @import("bits.zig");
const chunk_writer = @import("chunk_writer.zig");
const codec = @import("codec.zig");
const compat = @import("compat.zig");
const level_bits = @import("levels.zig");
const metadata = @import("metadata.zig");
const stats_mod = @import("writer_stats.zig");
const stream = @import("stream.zig");
const thrift = @import("thrift.zig");
const utf8 = @import("utf8.zig");

const Bound = stats_mod.Bound;
const ChunkWriter = chunk_writer.ChunkWriter;
const Compact = thrift.Writer;
const FileOutput = chunk_writer.FileOutput;
const Leaf = chunk_writer.Leaf;
const Location = chunk_writer.Location;
const Order = stats_mod.Order;
const PageEntry = chunk_writer.PageEntry;
const pageSize = chunk_writer.pageSize;

pub const BufferedWriter = @import("buffered_writer.zig").BufferedWriter;
pub const BufferedWriterOptions = @import("buffered_writer.zig").BufferedWriterOptions;
pub const BufferedWriteError = @import("buffered_writer.zig").WriteError;
pub const RecordWriter = @import("record_writer.zig").RecordWriter;
pub const RecordWriterOptions = @import("record_writer.zig").RecordWriterOptions;
pub const RecordWriteError = @import("record_writer.zig").WriteError;

pub const Field = struct {
    name: []const u8,
    physical_type: metadata.PhysicalType,
    type_length: u32 = 0,
    nullable: bool = true,
    /// Annotates BYTE_ARRAY as UTF-8. Input bytes must be valid UTF-8.
    utf8: bool = false,
};

/// Which columns are dictionary encoded. `all` covers every type with a
/// dictionary form (not BOOLEAN or INT96). `auto` covers the same types, but gives
/// a column chunk a dictionary only as long as it makes the chunk smaller. To find
/// out, the writer compresses the first page of a chunk both ways, and a later one
/// when the answer was close or many of its values are new. The chunks of the next
/// seven row groups go by the answer.
pub const DictionaryPolicy = enum { off, byte_arrays, all, auto };

/// Data page layout. v2 stores the level sections uncompressed, outside the
/// compressed values, and records the null and row counts in its header.
pub const PageVersion = enum { v1, v2 };

/// INT32 and INT64 values. DELTA_BINARY_PACKED stores differences between
/// neighbours in blocks of 128 values. BYTE_STREAM_SPLIT puts each byte position
/// of the values in its own stream. `auto` tries PLAIN and DELTA_BINARY_PACKED.
pub const IntegerEncoding = enum { plain, delta_binary_packed, byte_stream_split, auto };

/// BYTE_ARRAY values. The delta encodings store the lengths as
/// DELTA_BINARY_PACKED; DELTA_BYTE_ARRAY also stores each value's prefix shared
/// with the previous value. `auto` tries all three.
pub const ByteArrayEncoding = enum { plain, delta_length_byte_array, delta_byte_array, auto };

/// FLOAT and DOUBLE values. BYTE_STREAM_SPLIT puts each byte position of the
/// values in its own stream. `auto` tries both.
pub const FloatEncoding = enum { plain, byte_stream_split, auto };

/// FIXED_LEN_BYTE_ARRAY values. DELTA_BYTE_ARRAY shares each value's prefix with
/// the previous value; BYTE_STREAM_SPLIT works as for the fixed-width types.
/// `auto` tries PLAIN and DELTA_BYTE_ARRAY.
pub const FixedLenEncoding = enum { plain, delta_byte_array, byte_stream_split, auto };

/// BOOLEAN values. RLE stores runs of equal values in the RLE/bit-packed hybrid.
/// `auto` tries both.
pub const BooleanEncoding = enum { plain, rle, auto };

/// Settings of one leaf column, in place of the file's.
pub const ColumnOptions = struct {
    /// The leaf's path in the schema, its names joined by dots, such as `point.mz`. From
    /// Arrow, a list's elements are `name.list.X`, where X is the name of the Arrow child
    /// (usually `element` or `item`), and a map's are `name.key_value.key` and `.value`.
    path: []const u8,
    /// The encoding of its values, which must be one that its physical type has in
    /// `Encodings`. It is used from the first page on: naming one turns the column's
    /// dictionary off unless `dictionary` is true. Null keeps the file's.
    encoding: ?metadata.Encoding = null,
    /// Whether its pages are dictionary encoded while the dictionary is within its bound,
    /// whether that makes them smaller or not. BOOLEAN and INT96 have no dictionary. Null
    /// keeps the file's policy.
    dictionary: ?bool = null,
    /// The codec of its pages. Null keeps the file's.
    compression: ?metadata.Codec = null,
    /// The level of its codec. Null selects the default of the codec named here, or keeps
    /// the file's level if none is.
    compression_level: ?i32 = null,
};

/// Value encodings of the pages that are not dictionary encoded. Each option
/// applies to the physical types named in its comment; other types stay PLAIN.
///
/// With `auto` for a type, each column chunk has the encoding that makes it smallest.
/// The writer tries the encodings on the first page of the chunk that has no dictionary
/// indices, and compares them with the dictionary under the dictionary policy `auto`.
/// The chunks of the next seven row groups go by the answer.
/// BYTE_STREAM_SPLIT is tried for FLOAT and DOUBLE alone: the format has it for the other
/// types since later, and fewer readers know it there.
pub const Encodings = struct {
    integer: IntegerEncoding = .plain,
    byte_array: ByteArrayEncoding = .plain,
    float: FloatEncoding = .plain,
    fixed_len_byte_array: FixedLenEncoding = .plain,
    boolean: BooleanEncoding = .plain,

    /// `auto` for every type.
    pub const auto: Encodings = .{ .integer = .auto, .byte_array = .auto, .float = .auto, .fixed_len_byte_array = .auto, .boolean = .auto };
};

pub const WriterOptions = struct {
    /// Codec of every page: uncompressed, Snappy, Gzip, Zstd, LZ4_RAW, Brotli, or
    /// LZ4 in its deprecated Hadoop framing, one frame per page (codec 5). No other codec
    /// makes files as small as Zstd in as little time. Files that stay in memory or on a
    /// fast disk are written and read sooner with LZ4_RAW, Snappy, or none.
    compression: metadata.Codec = .zstd,
    /// Zstd level (1 to 22) or Brotli quality (0 to 11). Null selects the codec's
    /// default. A codec without a level refuses a value.
    compression_level: ?i32 = null,
    page_version: PageVersion = .v1,
    /// Value encodings of pages that are not dictionary encoded.
    encodings: Encodings = .{},
    /// Dictionary encoding of value pages. A column's first pages use it until
    /// its dictionary passes `max_dictionary_page_bytes` or, with the default,
    /// no longer makes the column smaller; the rest of the column chunk uses
    /// `encodings`. PyArrow and parquet-rs keep a dictionary for every type
    /// until its bound, which `all` does.
    dictionary: DictionaryPolicy = .auto,
    /// Columns that are encoded or compressed in another way than the file's. Read by `init`.
    columns: []const ColumnOptions = &.{},
    /// The order that the caller's rows have in each row group, which readers may rely on.
    /// The writer declares it and does not check it. Borrowed until `finish`.
    sorting_columns: []const metadata.SortingColumn = &.{},
    /// Bound on the dictionary page, in PLAIN bytes. A page that leaves the
    /// dictionary past the bound is still dictionary encoded; later pages use
    /// `encodings`. The default, 1 MiB, is PyArrow's and parquet-rs's default.
    max_dictionary_page_bytes: usize = 1024 * 1024,
    /// Combines small appends into bounded pages, trading one extra value copy
    /// and retained page storage for fewer page headers and compressor resets.
    coalesce_pages: bool = false,
    max_page_rows: usize = 8192,
    /// At least the size of one value of each column, or of the length of a byte array, and
    /// 14 bytes for its levels.
    max_page_bytes: usize = 1024 * 1024,
    max_row_groups: usize = 65_536,
    max_footer_bytes: usize = 64 * 1024 * 1024,
    checksums: bool = true,
    /// Writes column chunk statistics: null counts, NaN counts for floats, and
    /// min and max when the column has a defined order.
    statistics: bool = true,
    /// Writes a ColumnIndex and an OffsetIndex for each column chunk. The pages of a
    /// repeated leaf then hold whole records.
    page_index: bool = true,
    /// BYTE_ARRAY bounds longer than this are truncated and marked inexact:
    /// min keeps a prefix, max keeps a prefix with its last byte raised, or in a
    /// text its last character. Null keeps every bound whole. So are those that no
    /// shorter value bounds, and those of decimals: a prefix of a signed
    /// big-endian number is not a bound on it.
    truncate_bounds: ?usize = null,
    /// Bounds longer than this many bytes after truncation are not written, and a chunk with
    /// a page that has none has no ColumnIndex.
    max_bound_bytes: usize = 4096,
};

pub const WriteError = chunk_writer.Error || error{ InvalidSchema, InvalidBatch, InvalidState, RowCountMismatch, UnsupportedType, UnsupportedNesting };

pub const Writer = struct {
    allocator: std.mem.Allocator,
    fields: []const Field,
    schema: ?[]const metadata.SchemaNode = null,
    leaves: ?[]const metadata.Column = null,
    schema_arena: ?std.heap.ArenaAllocator = null,
    output: FileOutput,
    /// How the chunks of each leaf are written, owned by the writer.
    columns: []Leaf,
    state: enum { ready, group, failed, finished } = .ready,
    group_rows: u64 = 0,
    column: usize = 0,
    /// The chunk of the current column.
    chunk: ChunkWriter = .{},
    /// PLAIN values of a nested batch, taken from between its nulls.
    plain: std.ArrayList(u8) = .empty,
    /// Pairs of the footer's key-value metadata, in the order they were first set. The writer
    /// owns their text.
    key_values: std.ArrayList(metadata.KeyValue) = .empty,

    /// Borrows fields, their names, and sink until deinit. A successful init
    /// writes the leading magic. Failure may leave a partial destination.
    pub fn init(allocator: std.mem.Allocator, sink: *std.Io.Writer, fields: []const Field, options: WriterOptions) WriteError!Writer {
        return open(allocator, sink, fields, null, options);
    }

    /// `init` for `fields`, whose paths in a nested schema are those of `leaves`.
    fn open(allocator: std.mem.Allocator, sink: *std.Io.Writer, fields: []const Field, leaves: ?[]const metadata.Column, options: WriterOptions) WriteError!Writer {
        _ = try checked(.{ .codec = options.compression, .level = options.compression_level });
        if (fields.len == 0 or fields.len > std.math.maxInt(i32) or options.max_page_rows == 0 or options.max_page_rows > std.math.maxInt(i32) or options.max_page_bytes > std.math.maxInt(i32)) return error.InvalidSchema;
        if (options.truncate_bounds == 0) return error.InvalidSchema;
        if (options.max_dictionary_page_bytes == 0 or options.max_dictionary_page_bytes > std.math.maxInt(i32)) return error.InvalidSchema;
        for (fields, 0..) |field, i| {
            if (field.name.len == 0 or field.name.len > std.math.maxInt(i32)) return error.InvalidSchema;
            for (fields[0..i]) |other| if (std.mem.eql(u8, field.name, other.name)) return error.InvalidSchema;
            switch (field.physical_type) {
                .boolean, .int32, .int64, .float, .double, .int96, .byte_array => {},
                .fixed_len_byte_array => if (field.type_length == 0 or field.type_length > std.math.maxInt(i32)) return error.InvalidSchema,
                else => return error.UnsupportedType,
            }
            if (field.utf8 and field.physical_type != .byte_array) return error.InvalidSchema;
            if (options.max_page_bytes < 14 + @max(4, field.physical_type.fixedWidth(field.type_length) orelse 4)) return error.InvalidSchema;
        }
        for (options.sorting_columns) |sorting| if (sorting.column >= fields.len) return error.InvalidSchema;
        const columns = try describeLeaves(allocator, fields, leaves, options);
        errdefer allocator.free(columns);
        var output: FileOutput = try .init(allocator, sink, options, columns);
        errdefer output.deinit();
        try output.write(&.{"PAR1"});
        return .{ .allocator = allocator, .fields = fields, .output = output, .columns = columns };
    }

    pub fn deinit(writer: *Writer) void {
        writer.output.deinit();
        writer.chunk.deinit(writer.allocator);
        writer.plain.deinit(writer.allocator);
        writer.allocator.free(writer.columns);
        if (writer.schema_arena) |*arena| arena.deinit();
        for (writer.key_values.items) |pair| {
            writer.allocator.free(pair.key);
            if (pair.value) |value| writer.allocator.free(value);
        }
        writer.key_values.deinit(writer.allocator);
        writer.* = undefined;
    }

    /// Borrows a flattened Parquet schema and its names until deinit. Leaf
    /// batches arrive in schema order through appendLeaf; levels carry nesting.
    pub fn initSchema(allocator: std.mem.Allocator, sink: *std.Io.Writer, schema: []const metadata.SchemaNode, options: WriterOptions) WriteError!Writer {
        if (schema.len == 0 or !schema[0].isGroup()) return error.InvalidSchema;
        for (schema) |node| if (node.logical_type) |annotation| switch (annotation) {
            .string, .map, .list, .date, .unknown, .decimal, .integer, .time, .timestamp => {},
            .float16 => if (node.physical_type != .fixed_len_byte_array or node.type_length != 2) return error.InvalidSchema,
            .uuid => if (node.physical_type != .fixed_len_byte_array or node.type_length != 16) return error.InvalidSchema,
            .@"enum", .json, .bson => if (node.physical_type != .byte_array) return error.InvalidSchema,
            else => return error.UnsupportedType,
        };
        var arena = std.heap.ArenaAllocator.init(allocator);
        errdefer arena.deinit();
        const leaves = metadata.buildColumns(arena.allocator(), schema, .{}) catch |err| return if (err == error.OutOfMemory) error.OutOfMemory else error.InvalidSchema;
        const fields = try arena.allocator().alloc(Field, leaves.len);
        for (fields, leaves) |*field, leaf| field.* = .{ .name = leaf.path[leaf.path.len - 1], .physical_type = leaf.physical_type, .type_length = @intCast(@max(0, leaf.type_length)), .nullable = leaf.max_definition_level > 0, .utf8 = holdsUtf8(schema[leaf.node]) };
        // Leaf names can repeat under different parents; validate flat init
        // with unique temporary names, then retain the actual schema paths.
        const names = try arena.allocator().alloc(Field, leaves.len);
        for (names, fields, 0..) |*field, actual, i| {
            field.* = actual;
            field.name = try std.fmt.allocPrint(arena.allocator(), "{d}", .{i});
        }
        var writer = try open(allocator, sink, names, leaves, options);
        for (writer.columns, leaves) |*column, leaf| column.order = stats_mod.leafOrder(schema[leaf.node], leaf.physical_type);
        writer.fields = fields;
        writer.schema = schema;
        writer.leaves = leaves;
        writer.schema_arena = arena;
        return writer;
    }

    /// Sets a pair of the footer's key-value metadata, replacing the value of a key that is
    /// set already. A null value stores the key alone. Both texts are copied and must be
    /// UTF-8, which the format requires. Any time before `finish` will do, so a value may be
    /// one that only the written rows give.
    pub fn setKeyValue(writer: *Writer, key: []const u8, value: ?[]const u8) WriteError!void {
        if (writer.state != .ready and writer.state != .group) return error.InvalidState;
        const text: []const u8 = value orelse "";
        if (!utf8.isValid(key) or !utf8.isValid(text)) return error.InvalidSchema;
        if (key.len +| text.len > writer.output.options.max_footer_bytes) return error.MetadataTooLarge;
        const copied: ?[]const u8 = if (value != null) try writer.allocator.dupe(u8, text) else null;
        errdefer if (copied) |bytes| writer.allocator.free(bytes);
        for (writer.key_values.items) |*pair| if (std.mem.eql(u8, pair.key, key)) {
            if (pair.value) |old| writer.allocator.free(old);
            pair.value = copied;
            return;
        };
        const name = try writer.allocator.dupe(u8, key);
        errdefer writer.allocator.free(name);
        try writer.key_values.append(writer.allocator, .{ .key = name, .value = copied });
    }

    /// Starts one row group. Every column must receive exactly rows values.
    pub fn beginRowGroup(writer: *Writer, rows: u64) WriteError!void {
        if (writer.state != .ready) return error.InvalidState;
        if (rows == 0 or rows > std.math.maxInt(i64)) return error.RowCountMismatch;
        try writer.output.reserveGroup(writer.fields.len);
        writer.group_rows = rows;
        writer.column = 0;
        writer.chunk.begin(&writer.output, writer.columns[0], true, rows);
        writer.state = .group;
    }

    /// Appends rows to the current column, splitting pages by rows and bytes.
    /// Validation before emission leaves the writer usable. Any error after
    /// emission starts leaves it failed; no footer may then be written.
    pub fn appendColumn(writer: *Writer, view: stream.ColumnView) WriteError!void {
        if (writer.state != .group) return error.InvalidState;
        const batch = view.batch;
        const field = writer.fields[writer.column];
        const leaf = writer.columns[writer.column];
        if (leaf.isNested() or (writer.leaves != null and leaf.max_definition_level != batch.max_definition_level)) return error.UnsupportedNesting;
        if (batch.max_repetition_level != 0 or batch.max_definition_level > 1) return error.UnsupportedNesting;
        if (batch.layout != .spaced or batch.physical_type != field.physical_type or view.offset > batch.value_count or view.len > batch.value_count - view.offset) return error.InvalidBatch;
        if (field.physical_type == .fixed_len_byte_array and field.type_length != batch.type_length) return error.InvalidBatch;
        if (view.len > writer.group_rows - writer.chunk.rows) return error.RowCountMismatch;
        if (!holdsCounts(batch)) return error.InvalidBatch;
        if (!field.nullable and view.nullCount() != 0) return error.InvalidBatch;
        if (field.utf8 and !isText(view)) return error.InvalidBatch;
        errdefer writer.state = .failed;
        try writer.chunk.addView(&writer.output, view);
        if (!writer.output.options.coalesce_pages) try writer.chunk.endPage(&writer.output);
    }

    /// Appends complete root records of the current leaf. A batch must be spaced
    /// and carry the schema's levels. A page of a repeated leaf holds whole records when
    /// `page_index` is set or the pages are version 2, and a record that is larger than
    /// the page limits has a page of its own. Otherwise the limits may split a record.
    pub fn appendLeaf(writer: *Writer, batch: *const batch_mod.ColumnChunk) WriteError!void {
        if (writer.state != .group) return error.InvalidState;
        const leaves = writer.leaves orelse return error.InvalidSchema;
        const leaf = leaves[writer.column];
        if (batch.layout != .spaced or batch.dictionary or batch.physical_type != leaf.physical_type or batch.max_definition_level != leaf.max_definition_level or batch.max_repetition_level != leaf.max_repetition_level or batch.element_definition_level != leaf.element_definition_level) return error.InvalidBatch;
        if (batch.physical_type == .fixed_len_byte_array and batch.type_length != leaf.type_length) return error.InvalidBatch;
        if (batch.rowCount() > writer.group_rows - writer.chunk.rows) return error.RowCountMismatch;
        if (batch.len == 0) return;
        const repetition = batch.rep_levels.items;
        const definition = batch.def_levels.items;
        if (!holdsCounts(batch) or batch.row_count != (if (leaf.max_repetition_level > 0) level_bits.countZero(repetition) else batch.len)) return error.InvalidBatch;
        if (leaf.max_repetition_level > 0 and !batch_mod.levelsFormLists(leaf.list_definition_levels, repetition, definition, null)) return error.InvalidBatch;
        if (level_bits.countAtLeast(definition, leaf.max_definition_level + 1) + level_bits.countAtLeast(repetition, leaf.max_repetition_level + 1) != 0) return error.InvalidBatch;
        if (writer.fields[writer.column].utf8 and !isText(.{ .batch = batch, .offset = 0, .len = batch.value_count })) return error.InvalidBatch;
        errdefer writer.state = .failed;
        if (writer.columns[writer.column].isNested()) {
            try writer.addNested(batch);
        } else try writer.chunk.addRows(&writer.output, .of(batch, 0, batch.len));
        if (!writer.output.options.coalesce_pages) try writer.chunk.endPage(&writer.output);
    }

    /// Adds the records of a nested batch, some at a time, with their values taken from between
    /// the slots of nulls.
    fn addNested(writer: *Writer, batch: *const batch_mod.ColumnChunk) WriteError!void {
        const repeats = batch.max_repetition_level > 0;
        const width: ?usize = if (batch.physical_type == .boolean) null else batch.physical_type.fixedWidth(batch.type_length);
        var from: usize = 0;
        var slot: usize = 0;
        while (from < batch.len) {
            var to = @min(batch.len, from + 8192);
            if (repeats) to = std.mem.indexOfScalarPos(u16, batch.rep_levels.items, to, 0) orelse batch.len;
            const definition = batch.def_levels.items[from..to];
            const slots = level_bits.countAtLeast(definition, batch.element_definition_level);
            const values = level_bits.countAtLeast(definition, batch.max_definition_level);
            writer.plain.clearRetainingCapacity();
            const plain = if (width != null and slots == values) batch.valueBytes()[slot * width.? ..][0 .. values * width.?] else blk: {
                var at = slot;
                for (definition) |level| {
                    if (level == batch.max_definition_level) switch (batch.physical_type) {
                        .boolean => try writer.plain.append(writer.allocator, @intFromBool(batch.boolean(at))),
                        .byte_array => {
                            const value = batch.byteArray(at);
                            if (value.len > std.math.maxInt(i32)) return error.PageTooLarge;
                            try writer.plain.ensureUnusedCapacity(writer.allocator, 4 + value.len);
                            std.mem.writeInt(u32, writer.plain.addManyAsArrayAssumeCapacity(4), @intCast(value.len), .little);
                            writer.plain.appendSliceAssumeCapacity(value);
                        },
                        else => try writer.plain.appendSlice(writer.allocator, batch.valueBytes()[at * width.? ..][0..width.?]),
                    };
                    at += @intFromBool(level >= batch.element_definition_level);
                }
                break :blk writer.plain.items;
            };
            const repetition: []const u16 = if (repeats) batch.rep_levels.items[from..to] else &.{};
            try writer.chunk.addRecords(&writer.output, .{ .definition = definition, .repetition = repetition, .rows = if (repeats) level_bits.countZero(repetition) else definition.len, .values = values, .plain = plain });
            slot += slots;
            from = to;
        }
    }

    /// Ends the current column; ending the last column commits its row group.
    pub fn endColumn(writer: *Writer) WriteError!void {
        if (writer.state != .group) return error.InvalidState;
        if (writer.chunk.rows != writer.group_rows) return error.RowCountMismatch;
        errdefer writer.state = .failed;
        try writer.chunk.finish(&writer.output);
        writer.columns[writer.column].learned = writer.chunk.leaf.learned;
        writer.output.emptyStore();
        writer.column += 1;
        if (writer.column == writer.fields.len) {
            try writer.output.endGroup(writer.group_rows, writer.fields.len);
            writer.state = .ready;
        } else writer.chunk.begin(&writer.output, writer.columns[writer.column], true, writer.group_rows);
    }

    /// Writes one row group from aligned borrowed column views.
    pub fn writeBatch(writer: *Writer, columns: []const stream.ColumnView) WriteError!void {
        if (writer.state != .ready) return error.InvalidState;
        if (columns.len != writer.fields.len) return error.InvalidBatch;
        for (columns) |column| if (column.len != columns[0].len) return error.RowCountMismatch;
        if (columns[0].len == 0) return;
        try writer.beginRowGroup(columns[0].len);
        errdefer writer.state = .failed;
        for (columns) |column| {
            try writer.appendColumn(column);
            try writer.endColumn();
        }
    }

    /// Finalizes and flushes once. An unfinished row group cannot be finalized.
    pub fn finish(writer: *Writer) WriteError!void {
        if (writer.state != .ready) return error.InvalidState;
        errdefer writer.state = .failed;
        const out = &writer.output;
        try writer.writeIndexes();
        var schema_bytes: usize = 128;
        var group_bytes: usize = 64;
        for (writer.fields) |field| {
            schema_bytes = std.math.add(usize, schema_bytes, field.name.len + 64) catch return error.MetadataTooLarge;
            group_bytes = std.math.add(usize, group_bytes, field.name.len + 128) catch return error.MetadataTooLarge;
        }
        if (writer.schema) |schema| for (schema) |node| {
            schema_bytes = std.math.add(usize, schema_bytes, node.name.len + 128) catch return error.MetadataTooLarge;
        };
        if (writer.leaves) |leaves| for (leaves) |leaf| {
            for (leaf.path) |name| group_bytes = std.math.add(usize, group_bytes, name.len + 16) catch return error.MetadataTooLarge;
        };
        for (writer.key_values.items) |pair| {
            schema_bytes = std.math.add(usize, schema_bytes, pair.key.len + (if (pair.value) |value| value.len else 0) + 32) catch return error.MetadataTooLarge;
        }
        group_bytes = std.math.add(usize, group_bytes, std.math.mul(usize, out.options.sorting_columns.len, 16) catch return error.MetadataTooLarge) catch return error.MetadataTooLarge;
        const groups_bytes = std.math.mul(usize, group_bytes, out.groups.items.len) catch return error.MetadataTooLarge;
        const footer_capacity = std.math.add(usize, schema_bytes, groups_bytes) catch return error.MetadataTooLarge;
        if (footer_capacity > out.options.max_footer_bytes) return error.MetadataTooLarge;
        try out.header.ensureTotalCapacityPrecise(footer_capacity);
        out.header.clearRetainingCapacity();
        var compact: Compact = .{ .out = &out.header.writer };
        try compact.integer(1, 1);
        try compact.field(2, 9);
        if (writer.schema) |schema| {
            try compact.list(schema.len, 12);
            for (schema) |node| try writeSchemaNode(&compact, node);
        } else {
            try compact.list(writer.fields.len + 1, 12);
            try compact.binary(4, "schema");
            try compact.integer(5, @intCast(writer.fields.len));
            try compact.stop();
            for (writer.fields) |field| {
                try compact.integer(1, compat.enumToInt(field.physical_type));
                if (field.physical_type == .fixed_len_byte_array) try compact.integer(2, @intCast(field.type_length));
                try compact.integer(3, @intFromBool(field.nullable));
                try compact.binary(4, field.name);
                if (field.utf8) try compact.integer(6, 0);
                try compact.stop();
            }
        }
        var rows: u64 = 0;
        for (out.groups.items) |group| rows = std.math.add(u64, rows, group.rows) catch return error.MetadataTooLarge;
        if (rows > std.math.maxInt(i64)) return error.MetadataTooLarge;
        try compact.long(3, @intCast(rows));
        try compact.field(4, 9);
        try compact.list(out.groups.items.len, 12);
        for (out.groups.items, 0..) |group, g| {
            try compact.field(1, 9);
            try compact.list(writer.fields.len, 12);
            for (writer.fields, out.chunks.items[g * writer.fields.len ..][0..writer.fields.len], 0..) |field, chunk, column| {
                try compact.long(2, @intCast(chunk.offset));
                try compact.field(3, 12);
                try compact.integer(1, compat.enumToInt(field.physical_type));
                try compact.field(2, 9);
                try compact.list(@popCount(chunk.encodings.bits), 5);
                for (0..32) |id| if ((chunk.encodings.bits >> @intCast(id)) & 1 != 0) try compact.signed(@intCast(id));
                try compact.field(3, 9);
                const path = if (writer.leaves) |leaves| leaves[column].path else &.{field.name};
                try compact.list(path.len, 8);
                for (path) |name| try compact.string(name);
                try compact.integer(4, compat.enumToInt(writer.columns[column].compression.codec));
                try compact.long(5, @intCast(chunk.values));
                try compact.long(6, @intCast(chunk.raw_size));
                try compact.long(7, @intCast(chunk.size));
                try compact.long(9, @intCast(chunk.data_offset));
                if (chunk.dictionary_offset) |offset| try compact.long(11, @intCast(offset));
                if (chunk.stats) |stats| {
                    try compact.field(12, 12);
                    try writer.writeStatistics(&compact, stats, writer.columns[column].order);
                    try compact.stop();
                }
                try compact.stop();
                if (chunk.offset_index) |location| {
                    try compact.long(4, @intCast(location.offset));
                    try compact.integer(5, @intCast(location.length));
                }
                if (chunk.column_index) |location| {
                    try compact.long(6, @intCast(location.offset));
                    try compact.integer(7, @intCast(location.length));
                }
                try compact.stop();
            }
            try compact.long(2, @intCast(group.bytes));
            try compact.long(3, @intCast(group.rows));
            if (out.options.sorting_columns.len > 0) {
                try compact.field(4, 9);
                try compact.list(out.options.sorting_columns.len, 12);
                for (out.options.sorting_columns) |sorting| {
                    try compact.integer(1, @intCast(sorting.column));
                    try compact.field(2, if (sorting.descending) 1 else 2);
                    try compact.field(3, if (sorting.nulls_first) 1 else 2);
                    try compact.stop();
                }
            }
            try compact.stop();
            if (out.header.written().len > out.options.max_footer_bytes) return error.MetadataTooLarge;
        }
        if (writer.key_values.items.len > 0) {
            try compact.field(5, 9);
            try compact.list(writer.key_values.items.len, 12);
            for (writer.key_values.items) |pair| {
                try compact.binary(1, pair.key);
                if (pair.value) |value| try compact.binary(2, value);
                try compact.stop();
            }
        }
        // `created_by`: readers parse "<name> version X.Y.Z" to recognise the writer's release.
        try compact.binary(6, "zparq version " ++ @import("build_options").version);
        if (out.options.statistics and writer.ordersDefined()) {
            // A union with one member: IEEE_754_TOTAL_ORDER (2) for floats, and
            // TYPE_ORDER (1) for every other leaf. Each member is an empty struct.
            try compact.field(7, 9);
            try compact.list(writer.columns.len, 12);
            for (writer.columns) |leaf| {
                try compact.field(if (leaf.order == .ieee) 2 else 1, 12);
                try compact.stop();
                try compact.stop();
            }
        }
        try compact.stop();
        const footer = out.header.written();
        if (footer.len > out.options.max_footer_bytes or footer.len > std.math.maxInt(u32)) return error.MetadataTooLarge;
        var length: [4]u8 = undefined;
        std.mem.writeInt(u32, &length, @intCast(footer.len), .little);
        try out.write(&.{ footer, &length, "PAR1" });
        try out.sink.flush();
        writer.state = .finished;
    }

    /// Writes the fields of a Statistics struct in id order. NaN counts are
    /// written for floating-point columns even when zero, so a reader can tell a
    /// count of zero from an absent count.
    fn writeStatistics(writer: *const Writer, compact: *Compact, stats: stats_mod.ChunkStats, order: Order) WriteError!void {
        try compact.long(3, @intCast(stats.nulls));
        if (stats.max) |max| try compact.binary(5, writer.output.bound_bytes.items[max.start..][0..max.len]);
        if (stats.min) |min| try compact.binary(6, writer.output.bound_bytes.items[min.start..][0..min.len]);
        if (stats.max) |max| try compact.field(7, if (max.exact) 1 else 2);
        if (stats.min) |min| try compact.field(8, if (min.exact) 1 else 2);
        if (order == .ieee) try compact.long(9, @intCast(stats.nans));
    }

    /// Whether every leaf has a defined order. Otherwise the footer has no
    /// column orders, and readers ignore the bounds.
    fn ordersDefined(writer: *const Writer) bool {
        for (writer.columns) |leaf| if (leaf.order == .none) return false;
        return true;
    }

    /// Writes the ColumnIndex and OffsetIndex of each indexed chunk, and
    /// their locations in the chunk. Runs after the last row group.
    fn writeIndexes(writer: *Writer) WriteError!void {
        for (writer.output.chunks.items, 0..) |*chunk, index| {
            if (chunk.page_count == 0) continue;
            const order = writer.columns[index % writer.columns.len].order;
            const pages = writer.output.pages.items[chunk.first_page..][0..chunk.page_count];
            chunk.offset_index = try writer.writeOffsetIndex(pages);
            if (columnIndexValid(pages)) chunk.column_index = try writer.writeColumnIndex(pages, order);
        }
    }

    fn writeOffsetIndex(writer: *Writer, pages: []const PageEntry) WriteError!Location {
        // An entry has two numbers of at most ten bytes, one of five, and four bytes around them.
        var compact = try writer.beginIndex(pages.len *| 29);
        try compact.field(1, 9);
        try compact.list(pages.len, 12);
        for (pages) |page| {
            try compact.long(1, @intCast(page.offset));
            try compact.integer(2, try pageSize(page.size));
            try compact.long(3, @intCast(page.first_row));
            try compact.stop();
        }
        try compact.stop();
        return writer.emitIndex();
    }

    fn writeColumnIndex(writer: *Writer, pages: []const PageEntry, order: Order) WriteError!Location {
        // An entry has a flag, a count of at most ten bytes, and two bounds behind their lengths.
        var room = pages.len *| 21;
        for (pages) |page| room +|= page.lo.len + page.hi.len;
        var compact = try writer.beginIndex(room);
        try compact.field(1, 9);
        try compact.list(pages.len, 1);
        for (pages) |page| try compact.out.writeByte(if (page.null_page) 1 else 2);
        try compact.field(2, 9);
        try compact.list(pages.len, 8);
        for (pages) |page| try compact.string(if (page.null_page) "" else writer.output.bound_bytes.items[page.lo.start..][0..page.lo.len]);
        try compact.field(3, 9);
        try compact.list(pages.len, 8);
        for (pages) |page| try compact.string(if (page.null_page) "" else writer.output.bound_bytes.items[page.hi.start..][0..page.hi.len]);
        try compact.integer(4, boundaryOrder(writer, pages, order));
        try compact.field(5, 9);
        try compact.list(pages.len, 6);
        for (pages) |page| try compact.signed(@intCast(page.nulls));
        try compact.stop();
        return writer.emitIndex();
    }

    /// Empties `header` for an index whose entries take at most `room` bytes. Without the room
    /// a failed allocation would reach the caller as `WriteFailed`.
    fn beginIndex(writer: *Writer, room: usize) WriteError!Compact {
        writer.output.header.clearRetainingCapacity();
        try writer.output.header.ensureTotalCapacityPrecise(room +| 64);
        return .{ .out = &writer.output.header.writer };
    }

    /// Writes the serialized index held in `header` before the footer and
    /// returns where it went.
    fn emitIndex(writer: *Writer) WriteError!Location {
        const bytes = writer.output.header.written();
        if (bytes.len > std.math.maxInt(i32)) return error.MetadataTooLarge;
        const location: Location = .{ .offset = writer.output.position, .length = bytes.len };
        try writer.output.write(&.{bytes});
        return location;
    }
};

/// Whether every value of a byte array view is UTF-8.
pub fn isText(view: stream.ColumnView) bool {
    const batch = view.batch;
    if (!batch.dictionary and view.len > 0) {
        // ASCII is UTF-8, so a scan over all the values usually settles it.
        const ends = batch.offsets.items[view.offset..][0 .. view.len + 1];
        if (bits.isAscii(batch.byteArrayData()[ends[0]..ends[view.len]])) return true;
    }
    for (0..view.len) |i| if (!view.isNull(i) and !utf8.isValid(view.byteArray(i))) return false;
    return true;
}

/// Whether the buffers of a batch hold what it counts, so that each of its entries and slots
/// can be read.
pub fn holdsCounts(batch: *const batch_mod.ColumnChunk) bool {
    const slots = batch.value_count;
    if (batch.layout != .spaced or batch.null_slots > slots) return false;
    if (batch.null_slots > 0 and batch.validity_bits.items.len < (slots +| 7) / 8) return false;
    if (batch.definitionLevels()) |levels| {
        if (levels.len != batch.len or level_bits.countAtLeast(levels, batch.element_definition_level) != slots) return false;
    } else if (batch.len != slots) return false;
    if (batch.repetitionLevels()) |levels| if (levels.len != batch.len) return false;
    if (batch.dictionary) {
        const ends = batch.dict_offsets.items;
        if (batch.physical_type != .byte_array or batch.value_bytes.items.len / 4 < slots or ends.len == 0) return false;
        return batch.dictionaryLen(slots) < ends.len and ends[ends.len - 1] <= batch.bytes.items.len;
    }
    return slots == 0 or switch (batch.physical_type) {
        .boolean => batch.value_bytes.items.len >= (slots +| 7) / 8,
        .byte_array => batch.offsets.items.len > slots and batch.offsets.items[slots] <= batch.bytes.items.len and batch_mod.ascends(batch.offsets.items[0 .. slots + 1]),
        else => |physical| batch.valueBytes().len / @max(1, physical.fixedWidth(batch.type_length) orelse return false) >= slots,
    };
}

/// How each leaf is written. Its encoding is that of the file's options, or of
/// `options.columns` for the leaves it names. Fails when a path names no leaf, more than one,
/// or one that was named before, and when an encoding or a dictionary does not exist for the
/// leaf's type. The caller frees the result.
fn describeLeaves(allocator: std.mem.Allocator, fields: []const Field, leaves: ?[]const metadata.Column, options: WriterOptions) WriteError![]Leaf {
    const result = try allocator.alloc(Leaf, fields.len);
    errdefer allocator.free(result);
    for (result, fields, 0..) |*leaf, field, i| leaf.* = .{
        .physical_type = field.physical_type,
        .type_length = field.type_length,
        .max_definition_level = if (leaves) |known| known[i].max_definition_level else @intFromBool(field.nullable),
        .max_repetition_level = if (leaves) |known| known[i].max_repetition_level else 0,
        .order = stats_mod.fieldOrder(field.physical_type),
        .text = field.utf8,
        .encoding = valueEncoding(options, field),
        .dictionary = dictionaryEnabled(options.dictionary, field),
        .weighs = options.dictionary == .auto,
        .compression = .{ .codec = options.compression, .level = options.compression_level },
    };
    for (options.columns, 0..) |column, k| {
        for (options.columns[0..k]) |earlier| if (std.mem.eql(u8, earlier.path, column.path)) return error.InvalidSchema;
        var found: ?usize = null;
        for (fields, 0..) |field, i| {
            const path: []const []const u8 = if (leaves) |known| known[i].path else &.{field.name};
            if (!metadata.pathEquals(path, column.path)) continue;
            if (found != null) return error.InvalidSchema;
            found = i;
        }
        const index = found orelse return error.InvalidSchema;
        const leaf = &result[index];
        if (column.encoding) |encoding| {
            if (!hasEncoding(fields[index].physical_type, encoding)) return error.InvalidSchema;
            leaf.encoding = encoding;
            leaf.dictionary = false;
        }
        if (column.dictionary) |wanted| {
            if (wanted and !dictionaryEnabled(.all, fields[index])) return error.InvalidSchema;
            leaf.dictionary = wanted;
            leaf.weighs = false;
        }
        if (column.compression) |wanted| {
            leaf.compression = try checked(.{ .codec = wanted, .level = column.compression_level });
        } else if (column.compression_level) |level| {
            leaf.compression = try checked(.{ .codec = options.compression, .level = level });
        }
    }
    return result;
}

/// `compression`, if pages can be written with it.
fn checked(compression: codec.Compression) error{ UnsupportedCompression, InvalidSchema }!codec.Compression {
    compression.check() catch |err| return switch (err) {
        error.UnsupportedCompression => error.UnsupportedCompression,
        error.LevelOutOfRange => error.InvalidSchema,
    };
    return compression;
}

/// Whether the writer encodes values of a physical type this way.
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

/// Whether a dictionary policy covers the field's type. BOOLEAN has no
/// dictionary form, and INT96 is left PLAIN.
fn dictionaryEnabled(policy: DictionaryPolicy, field: Field) bool {
    return switch (policy) {
        .off => false,
        .byte_arrays => field.physical_type == .byte_array,
        .all, .auto => switch (field.physical_type) {
            .int32, .int64, .float, .double, .fixed_len_byte_array, .byte_array => true,
            else => false,
        },
    };
}

/// The encoding of a page's values when they are not dictionary encoded, or null for `auto`.
fn valueEncoding(options: WriterOptions, field: Field) ?metadata.Encoding {
    return switch (field.physical_type) {
        .int32, .int64 => switch (options.encodings.integer) {
            .plain => .plain,
            .delta_binary_packed => .delta_binary_packed,
            .byte_stream_split => .byte_stream_split,
            .auto => null,
        },
        .byte_array => switch (options.encodings.byte_array) {
            .plain => .plain,
            .delta_length_byte_array => .delta_length_byte_array,
            .delta_byte_array => .delta_byte_array,
            .auto => null,
        },
        .float, .double => switch (options.encodings.float) {
            .plain => .plain,
            .byte_stream_split => .byte_stream_split,
            .auto => null,
        },
        .fixed_len_byte_array => switch (options.encodings.fixed_len_byte_array) {
            .plain => .plain,
            .delta_byte_array => .delta_byte_array,
            .byte_stream_split => .byte_stream_split,
            .auto => null,
        },
        .boolean => switch (options.encodings.boolean) {
            .plain => .plain,
            .rle => .rle,
            .auto => null,
        },
        else => .plain,
    };
}

/// Whether a BYTE_ARRAY node holds UTF-8 text, which the writer checks: a STRING,
/// ENUM, or JSON annotation, or the UTF8, ENUM, or JSON converted type when no
/// logical type is given.
fn holdsUtf8(node: metadata.SchemaNode) bool {
    if (node.logical_type) |annotation| return switch (annotation) {
        .string, .@"enum", .json => true,
        else => false,
    };
    return switch (node.converted_type orelse return false) {
        .utf8, .@"enum", .json => true,
        else => false,
    };
}

/// Compares two stored bounds of one column.
fn compareBounds(writer: *const Writer, order: Order, a_key: u64, a: Bound, b_key: u64, b: Bound) std.math.Order {
    return switch (order) {
        .bytes, .decimal_bytes => stats_mod.compareBytes(order, writer.output.bound_bytes.items[a.start..][0..a.len], writer.output.bound_bytes.items[b.start..][0..b.len]),
        else => std.math.order(a_key, b_key),
    };
}

/// BoundaryOrder over the non-null pages: ascending or descending when both
/// bounds are ordered across the pages, otherwise unordered (0). A single
/// non-null page is ascending.
fn boundaryOrder(writer: *const Writer, pages: []const PageEntry, order: Order) i32 {
    var ascending = true;
    var descending = true;
    var previous: ?*const PageEntry = null;
    var non_null: usize = 0;
    for (pages) |*page| {
        if (page.null_page) continue;
        non_null += 1;
        if (previous) |prev| {
            const low = compareBounds(writer, order, prev.lo_key, prev.lo, page.lo_key, page.lo);
            const high = compareBounds(writer, order, prev.hi_key, prev.hi, page.hi_key, page.hi);
            if (low == .gt or high == .gt) ascending = false;
            if (low == .lt or high == .lt) descending = false;
        }
        previous = page;
    }
    if (non_null == 0) return 0;
    if (ascending) return 1;
    if (descending) return 2;
    return 0;
}

/// Whether every page with values has a bound, so a ColumnIndex can list them.
fn columnIndexValid(pages: []const PageEntry) bool {
    for (pages) |page| if (!page.valid) return false;
    return true;
}

/// Writes one `SchemaElement` of the footer.
fn writeSchemaNode(c: *Compact, node: metadata.SchemaNode) WriteError!void {
    if (node.physical_type) |physical| try c.integer(1, compat.enumToInt(physical));
    if (node.type_length) |length| try c.integer(2, length);
    if (node.repetition) |repetition| try c.integer(3, compat.enumToInt(repetition));
    try c.binary(4, node.name);
    if (node.isGroup()) try c.integer(5, @intCast(node.num_children));
    const converted = node.converted_type orelse if (node.logical_type) |logical| metadata.convertedOf(logical) else null;
    if (converted) |value| try c.integer(6, compat.enumToInt(value));
    // A DECIMAL annotation carries its scale and precision as fields too.
    const logical_decimal: ?metadata.Decimal = if (node.logical_type) |logical| switch (logical) {
        .decimal => |value| value,
        else => null,
    } else null;
    if (node.scale orelse if (logical_decimal) |value| value.scale else null) |scale| try c.integer(7, scale);
    if (node.precision orelse if (logical_decimal) |value| value.precision else null) |precision| try c.integer(8, precision);
    if (node.field_id) |id| try c.integer(9, id);
    if (node.logical_type) |logical_type| {
        try c.field(10, 12);
        switch (logical_type) {
            .string, .map, .list, .@"enum", .date, .unknown, .json, .bson, .float16, .uuid => {
                const id: i16 = switch (logical_type) {
                    .string => 1,
                    .map => 2,
                    .list => 3,
                    .@"enum" => 4,
                    .date => 6,
                    .unknown => 11,
                    .json => 12,
                    .bson => 13,
                    .uuid => 14,
                    .float16 => 15,
                    else => unreachable,
                };
                try c.field(id, 12);
                try c.stop();
            },
            .decimal => |decimal| {
                try c.field(5, 12);
                try c.integer(1, decimal.scale);
                try c.integer(2, decimal.precision);
                try c.stop();
            },
            .integer => |integer_value| {
                try c.field(10, 12);
                try c.field(1, 3);
                try c.out.writeByte(integer_value.bit_width);
                try c.field(2, if (integer_value.signed) 1 else 2);
                try c.stop();
            },
            .time, .timestamp => |time| {
                try c.field(if (logical_type == .time) 7 else 8, 12);
                try c.field(1, if (time.adjusted_to_utc) 1 else 2);
                try c.field(2, 12);
                try c.field(switch (time.unit) {
                    .millis => 1,
                    .micros => 2,
                    .nanos => 3,
                }, 12);
                try c.stop();
                try c.stop();
                try c.stop();
            },
            else => return error.UnsupportedType,
        }
        try c.stop();
    }
    try c.stop();
}

fn testIntPage(low: i64, high: i64) PageEntry {
    return .{ .offset = 0, .size = 0, .first_row = 0, .nulls = 0, .null_page = false, .valid = true, .lo_key = stats_mod.signedKey(low), .hi_key = stats_mod.signedKey(high) };
}

test "[unit] - [page index]: boundary order is ascending, descending, or unordered" {
    var out: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer out.deinit();
    var writer = try Writer.init(std.testing.allocator, &out.writer, &.{.{ .name = "x", .physical_type = .int32 }}, .{});
    defer writer.deinit();
    const null_page: PageEntry = .{ .offset = 0, .size = 0, .first_row = 0, .nulls = 2, .null_page = true, .valid = true };

    try std.testing.expectEqual(@as(i32, 1), boundaryOrder(&writer, &.{ testIntPage(1, 2), testIntPage(2, 5), testIntPage(5, 9) }, .signed));
    try std.testing.expectEqual(@as(i32, 2), boundaryOrder(&writer, &.{ testIntPage(5, 9), testIntPage(2, 5), testIntPage(1, 2) }, .signed));
    try std.testing.expectEqual(@as(i32, 0), boundaryOrder(&writer, &.{ testIntPage(1, 9), testIntPage(2, 3) }, .signed));
    // Null pages are skipped when the order is checked.
    try std.testing.expectEqual(@as(i32, 1), boundaryOrder(&writer, &.{ testIntPage(1, 2), null_page, testIntPage(2, 5) }, .signed));
    try std.testing.expectEqual(@as(i32, 0), boundaryOrder(&writer, &.{null_page}, .signed));
}
