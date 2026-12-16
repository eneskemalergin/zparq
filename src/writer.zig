//! The three writers, the pages they make, and the statistics of both.
//!
//! Writes Parquet files to a caller-owned synchronous sink. Values are PLAIN, in the
//! encoding set for their physical type (`WriterOptions.encodings`), or dictionary encoded
//! within a bound (`WriterOptions.dictionary`). Each page, in version 1 or 2, is compressed
//! with the codec of the file.
//!
//! Columns arrive in schema order. Each append borrows its input only for the call and ends
//! its pages with it, unless small appends are combined. Footer metadata grows with row
//! groups. finish writes the page indexes, then the footer, and flushes; deinit only frees
//! memory. A `Writer` has the schema, the options,
//! the page indexes, and the footer, and a `ChunkWriter` makes the pages.
//!
//! Statistics are computed while values are added to a page. Bounds follow the
//! column order of the logical type: signed or unsigned integers, floats in the
//! IEEE 754 total order (NaN counted apart, and bounded by NaN only when every
//! value is NaN), byte-wise for strings and binary, and signed big-endian for
//! decimals. Columns without a defined order (INT96) carry null counts only.
//!
//! A `BufferedWriter` combines small batches of flat columns into bounded row groups. The rows of a batch go into
//! the group's open column chunks at once, so input is borrowed only
//! during the call, and what waits for the end of a group is its encoded pages. finish
//! remains fallible. The wrapper owns its inner writer. Callers keep stored options
//! unchanged and operate through the wrapper's methods.
//!
//! A `RecordWriter` writes Arrow struct rows as Parquet row groups with bounded buffering.
//!
//! The rows are split into the leaves of the file's Parquet schema, and each leaf's go into
//! its open column chunk at once. Flat rows are taken from the Arrow
//! arrays where they lie. Nested ones are shredded a block at a time, into levels and values.
//! So nothing waits but the encoded and compressed pages of the open row group, which must
//! follow each other column by column; those of the first column wait for its dictionary only.
//! A group ends on a root record boundary, when it is full by rows or by logical bytes. Input
//! arrays are borrowed for the call only.
//!
//! Makes the column chunks of a file while their rows arrive, in pieces of any size.
//!
//! A `ChunkWriter` holds no rows but those of its open page, as levels and PLAIN bytes, or
//! as indices of its dictionary for strings. The page ends where a limit lets no further row
//! in, so the file does not depend on the pieces, and is then encoded and compressed. It is written
//! when its place in the file is known: after the chunk's dictionary page, which is complete
//! when the dictionary passes its bound or the chunk ends, and after the chunks before its
//! own. Until then it waits in a `PageStore`, which the chunks of the file share.
//!
//! So one row group takes the memory of its compressed pages, and for each column that of an
//! open page and a dictionary, whatever the length of the rows that arrive together.
//!
//! Statistics of written chunks and pages: the sort order of each leaf, the
//! order keys that numeric bounds are kept as, and the running bounds of a page
//! or chunk.

const std = @import("std");

const arrow = @import("arrow.zig");
const bits_mod = @import("bits.zig");
const codec = @import("codec.zig");
const compat = @import("compat.zig");
const encodings_mod = @import("encodings.zig");
const loadAs = @import("bits.zig").loadAs;
const loadBytes = @import("bits.zig").loadBytes;
const metadata = @import("metadata.zig");
const reader = @import("reader.zig");
const thrift = @import("thrift.zig");

const Compact = thrift.Writer;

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
    /// The uncompressed bytes at which a page ends. At least the size of one value of each
    /// column, or of the length of a byte array, and 14 bytes for its levels.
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

pub const WriteError = ChunkError || error{ InvalidSchema, InvalidOptions, InvalidBatch, InvalidState, RowCountMismatch, UnsupportedType, UnsupportedNesting };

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
        if (options.max_page_rows == 0 or options.max_page_rows > std.math.maxInt(i32) or options.max_page_bytes > std.math.maxInt(i32)) return error.InvalidOptions;
        if (options.truncate_bounds == 0) return error.InvalidOptions;
        if (options.max_dictionary_page_bytes == 0 or options.max_dictionary_page_bytes > std.math.maxInt(i32)) return error.InvalidOptions;
        if (fields.len == 0 or fields.len > std.math.maxInt(i32)) return error.InvalidSchema;
        for (fields, 0..) |field, i| {
            if (field.name.len == 0 or field.name.len > std.math.maxInt(i32)) return error.InvalidSchema;
            for (fields[0..i]) |other| if (std.mem.eql(u8, field.name, other.name)) return error.InvalidSchema;
            switch (field.physical_type) {
                .boolean, .int32, .int64, .float, .double, .int96, .byte_array => {},
                .fixed_len_byte_array => if (field.type_length == 0 or field.type_length > std.math.maxInt(i32)) return error.InvalidSchema,
                else => return error.UnsupportedType,
            }
            if (field.utf8 and field.physical_type != .byte_array) return error.InvalidSchema;
            if (options.max_page_bytes < 14 + @max(4, field.physical_type.fixedWidth(field.type_length) orelse 4)) return error.InvalidOptions;
        }
        for (options.sorting_columns) |sorting| if (sorting.column >= fields.len) return error.InvalidOptions;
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
        for (writer.columns, leaves) |*column, leaf| column.order = leafOrder(schema[leaf.node], leaf.physical_type);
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
        if (!bits_mod.isUtf8(key) or !bits_mod.isUtf8(text)) return error.InvalidOptions;
        if (key.len +| text.len > writer.output.options.max_footer_bytes) return error.FooterTooLarge;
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
    pub fn appendColumn(writer: *Writer, view: reader.ColumnView) WriteError!void {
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
    pub fn appendLeaf(writer: *Writer, batch: *const reader.ColumnChunk) WriteError!void {
        if (writer.state != .group) return error.InvalidState;
        const leaves = writer.leaves orelse return error.InvalidState;
        const leaf = leaves[writer.column];
        if (batch.layout != .spaced or batch.dictionary or batch.physical_type != leaf.physical_type or batch.max_definition_level != leaf.max_definition_level or batch.max_repetition_level != leaf.max_repetition_level or batch.element_definition_level != leaf.element_definition_level) return error.InvalidBatch;
        if (batch.physical_type == .fixed_len_byte_array and batch.type_length != leaf.type_length) return error.InvalidBatch;
        if (batch.rowCount() > writer.group_rows - writer.chunk.rows) return error.RowCountMismatch;
        if (batch.len == 0) return;
        const repetition = batch.rep_levels.items;
        const definition = batch.def_levels.items;
        if (!holdsCounts(batch) or batch.row_count != (if (leaf.max_repetition_level > 0) bits_mod.countZeroLevels(repetition) else batch.len)) return error.InvalidBatch;
        if (leaf.max_repetition_level > 0 and !reader.levelsFormLists(leaf.list_definition_levels, repetition, definition, null)) return error.InvalidBatch;
        if (bits_mod.countAtLeast(definition, leaf.max_definition_level + 1) + bits_mod.countAtLeast(repetition, leaf.max_repetition_level + 1) != 0) return error.InvalidBatch;
        if (writer.fields[writer.column].utf8 and !isText(.{ .batch = batch, .offset = 0, .len = batch.value_count })) return error.InvalidBatch;
        errdefer writer.state = .failed;
        if (writer.columns[writer.column].isNested()) {
            try writer.addNested(batch);
        } else try writer.chunk.addRows(&writer.output, .of(batch, 0, batch.len));
        if (!writer.output.options.coalesce_pages) try writer.chunk.endPage(&writer.output);
    }

    /// Adds the records of a nested batch, some at a time, with their values taken from between
    /// the slots of nulls.
    fn addNested(writer: *Writer, batch: *const reader.ColumnChunk) WriteError!void {
        const repeats = batch.max_repetition_level > 0;
        const width: ?usize = if (batch.physical_type == .boolean) null else batch.physical_type.fixedWidth(batch.type_length);
        var from: usize = 0;
        var slot: usize = 0;
        while (from < batch.len) {
            var to = @min(batch.len, from + 8192);
            if (repeats) to = std.mem.indexOfScalarPos(u16, batch.rep_levels.items, to, 0) orelse batch.len;
            const definition = batch.def_levels.items[from..to];
            const slots = bits_mod.countAtLeast(definition, batch.element_definition_level);
            const values = bits_mod.countAtLeast(definition, batch.max_definition_level);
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
            try writer.chunk.addRecords(&writer.output, .{ .definition = definition, .repetition = repetition, .rows = if (repeats) bits_mod.countZeroLevels(repetition) else definition.len, .values = values, .plain = plain });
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
    pub fn writeBatch(writer: *Writer, columns: []const reader.ColumnView) WriteError!void {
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
            schema_bytes = std.math.add(usize, schema_bytes, field.name.len + 64) catch return error.FooterTooLarge;
            group_bytes = std.math.add(usize, group_bytes, field.name.len + 128) catch return error.FooterTooLarge;
        }
        if (writer.schema) |schema| for (schema) |node| {
            schema_bytes = std.math.add(usize, schema_bytes, node.name.len + 128) catch return error.FooterTooLarge;
        };
        if (writer.leaves) |leaves| for (leaves) |leaf| {
            for (leaf.path) |name| group_bytes = std.math.add(usize, group_bytes, name.len + 16) catch return error.FooterTooLarge;
        };
        for (writer.key_values.items) |pair| {
            schema_bytes = std.math.add(usize, schema_bytes, pair.key.len + (if (pair.value) |value| value.len else 0) + 32) catch return error.FooterTooLarge;
        }
        group_bytes = std.math.add(usize, group_bytes, std.math.mul(usize, out.options.sorting_columns.len, 16) catch return error.FooterTooLarge) catch return error.FooterTooLarge;
        const groups_bytes = std.math.mul(usize, group_bytes, out.groups.items.len) catch return error.FooterTooLarge;
        const footer_capacity = std.math.add(usize, schema_bytes, groups_bytes) catch return error.FooterTooLarge;
        if (footer_capacity > out.options.max_footer_bytes) return error.FooterTooLarge;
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
        for (out.groups.items) |group| rows = std.math.add(u64, rows, group.rows) catch return error.FooterTooLarge;
        if (rows > std.math.maxInt(i64)) return error.FooterTooLarge;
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
            if (out.header.written().len > out.options.max_footer_bytes) return error.FooterTooLarge;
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
        if (footer.len > out.options.max_footer_bytes or footer.len > std.math.maxInt(u32)) return error.FooterTooLarge;
        var length: [4]u8 = undefined;
        std.mem.writeInt(u32, &length, @intCast(footer.len), .little);
        try out.write(&.{ footer, &length, "PAR1" });
        try out.sink.flush();
        writer.state = .finished;
    }

    /// Writes the fields of a Statistics struct in id order. NaN counts are
    /// written for floating-point columns even when zero, so a reader can tell a
    /// count of zero from an absent count.
    fn writeStatistics(writer: *const Writer, compact: *Compact, stats: ChunkStats, order: Order) WriteError!void {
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
        if (bytes.len > std.math.maxInt(i32)) return error.FooterTooLarge;
        const location: Location = .{ .offset = writer.output.position, .length = bytes.len };
        try writer.output.write(&.{bytes});
        return location;
    }
};

/// Whether every value of a byte array view is UTF-8.
fn isText(view: reader.ColumnView) bool {
    const batch = view.batch;
    if (!batch.dictionary and view.len > 0) {
        // ASCII is UTF-8, so a scan over all the values usually settles it.
        const ends = batch.offsets.items[view.offset..][0 .. view.len + 1];
        if (bits_mod.isAscii(batch.byteArrayData()[ends[0]..ends[view.len]])) return true;
    }
    for (0..view.len) |i| if (!view.isNull(i) and !bits_mod.isUtf8(view.byteArray(i))) return false;
    return true;
}

/// Whether the buffers of a batch hold what it counts, so that each of its entries and slots
/// can be read.
fn holdsCounts(batch: *const reader.ColumnChunk) bool {
    const slots = batch.value_count;
    if (batch.layout != .spaced or batch.null_slots > slots) return false;
    if (batch.null_slots > 0 and batch.validity_bits.items.len < (slots +| 7) / 8) return false;
    if (batch.definitionLevels()) |levels| {
        if (levels.len != batch.len or bits_mod.countAtLeast(levels, batch.element_definition_level) != slots) return false;
    } else if (batch.len != slots) return false;
    if (batch.repetitionLevels()) |levels| if (levels.len != batch.len) return false;
    if (batch.dictionary) {
        const ends = batch.dict_offsets.items;
        if (batch.physical_type != .byte_array or batch.value_bytes.items.len / 4 < slots or ends.len == 0) return false;
        return batch.dictionaryLen(slots) < ends.len and ends[ends.len - 1] <= batch.bytes.items.len;
    }
    return slots == 0 or switch (batch.physical_type) {
        .boolean => batch.value_bytes.items.len >= (slots +| 7) / 8,
        .byte_array => batch.offsets.items.len > slots and batch.offsets.items[slots] <= batch.bytes.items.len and reader.ascends(batch.offsets.items[0 .. slots + 1]),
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
        .order = fieldOrder(field.physical_type),
        .text = field.utf8,
        .encoding = valueEncoding(options, field),
        .dictionary = dictionaryEnabled(options.dictionary, field),
        .weighs = options.dictionary == .auto,
        .compression = .{ .codec = options.compression, .level = options.compression_level },
    };
    for (options.columns, 0..) |column, k| {
        for (options.columns[0..k]) |earlier| if (std.mem.eql(u8, earlier.path, column.path)) return error.InvalidOptions;
        var found: ?usize = null;
        for (fields, 0..) |field, i| {
            const path: []const []const u8 = if (leaves) |known| known[i].path else &.{field.name};
            if (!metadata.pathEquals(path, column.path)) continue;
            if (found != null) return error.InvalidOptions;
            found = i;
        }
        const index = found orelse return error.InvalidOptions;
        const leaf = &result[index];
        if (column.encoding) |encoding| {
            if (!hasEncoding(fields[index].physical_type, encoding)) return error.InvalidOptions;
            leaf.encoding = encoding;
            leaf.dictionary = false;
        }
        if (column.dictionary) |wanted| {
            if (wanted and !dictionaryEnabled(.all, fields[index])) return error.InvalidOptions;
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
fn checked(compression: codec.Compression) error{ UnsupportedCompression, InvalidOptions }!codec.Compression {
    try compression.check();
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
        .bytes, .decimal_bytes => compareBytes(order, writer.output.bound_bytes.items[a.start..][0..a.len], writer.output.bound_bytes.items[b.start..][0..b.len]),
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

// --- Buffered writer ---

pub const BufferedWriterOptions = struct {
    max_group_rows: usize = 65_536,
    /// Conservative logical bytes: fixed values, variable payloads and offsets,
    /// plus one validity byte per cell. This is not an allocation or RSS limit.
    max_group_bytes: usize = 64 * 1024 * 1024,
    writer: WriterOptions = .{},
};

pub const BufferedWriteError = WriteError || error{GroupTooLarge};

pub const BufferedWriter = struct {
    writer: Writer,
    /// The open row group.
    group: OpenGroup,
    options: BufferedWriterOptions,
    logical_bytes: usize,
    base_bytes: usize,
    state: enum { open, failed, finished } = .open,

    /// Borrows fields, names, and sink until deinit. Uses the same primitive
    /// schema as Writer.init; nested or dense input is rejected by append.
    pub fn init(allocator: std.mem.Allocator, sink: *std.Io.Writer, fields: []const Field, options: BufferedWriterOptions) BufferedWriteError!BufferedWriter {
        if (options.max_group_rows == 0 or options.max_group_rows > std.math.maxInt(i64) or options.max_group_bytes == 0) return error.InvalidOptions;
        var minimum: usize = 0;
        var base: usize = 0;
        for (fields) |field| {
            const width: usize = field.physical_type.fixedWidth(field.type_length) orelse switch (field.physical_type) {
                .boolean => 1,
                .byte_array => 4,
                else => return error.UnsupportedType,
            };
            minimum = std.math.add(usize, minimum, width + 1) catch return error.InvalidSchema;
            if (field.physical_type == .byte_array) base = std.math.add(usize, base, 4) catch return error.InvalidSchema;
        }
        if (base >= options.max_group_bytes or minimum > options.max_group_bytes - base) return error.InvalidOptions;
        var writer = try Writer.init(allocator, sink, fields, options.writer);
        errdefer writer.deinit();
        const group: OpenGroup = try .init(&writer.output, writer.columns);
        return .{ .writer = writer, .group = group, .options = options, .base_bytes = base, .logical_bytes = base };
    }

    pub fn deinit(buffered: *BufferedWriter) void {
        buffered.group.deinit(buffered.writer.allocator);
        buffered.writer.deinit();
        buffered.* = undefined;
    }

    /// Writes aligned column views, splitting groups by rows and logical bytes.
    /// Shape, required-null, and UTF-8 rejection leave existing buffered rows
    /// intact. Allocation, oversized-row, and emission errors poison the writer.
    pub fn writeBatch(buffered: *BufferedWriter, views: []const reader.ColumnView) BufferedWriteError!void {
        if (buffered.state != .open) return error.InvalidState;
        if (views.len != buffered.group.chunks.len) return error.InvalidBatch;
        const rows = views[0].len;
        for (views, buffered.writer.fields) |view, field| {
            const batch = view.batch;
            if (view.len != rows) return error.RowCountMismatch;
            if (batch.max_repetition_level != 0 or batch.max_definition_level > 1) return error.UnsupportedNesting;
            if (batch.layout != .spaced or batch.physical_type != field.physical_type or view.offset > batch.value_count or view.len > batch.value_count - view.offset) return error.InvalidBatch;
            if (field.physical_type == .fixed_len_byte_array and field.type_length != batch.type_length) return error.InvalidBatch;
            if (!holdsCounts(batch)) return error.InvalidBatch;
            if (!field.nullable and view.nullCount() != 0) return error.InvalidBatch;
            if (field.utf8 and !isText(view)) return error.InvalidBatch;
        }
        errdefer buffered.state = .failed;
        var row: usize = 0;
        while (row < rows) {
            const fit = try buffered.fitRows(views, row, rows - row);
            if (fit.rows == 0) {
                try buffered.flush();
                continue;
            }
            for (views, buffered.group.chunks) |view, *chunk| {
                try chunk.addView(&buffered.writer.output, .{ .batch = view.batch, .offset = view.offset + row, .len = fit.rows });
            }
            buffered.group.rows += fit.rows;
            buffered.logical_bytes += fit.bytes;
            row += fit.rows;
        }
    }

    /// The rows from `from` on, up to `most`, that the open group takes, and their logical
    /// bytes. Fails for a row that no group takes.
    fn fitRows(buffered: *const BufferedWriter, views: []const reader.ColumnView, from: usize, most: usize) BufferedWriteError!struct { rows: usize, bytes: usize } {
        const limit = @min(most, buffered.options.max_group_rows - buffered.group.rows);
        const room = buffered.options.max_group_bytes - buffered.logical_bytes;
        var bytes: usize = 0;
        for (0..limit) |i| {
            var cost: usize = 0;
            for (views, buffered.writer.fields) |view, field| {
                const width: usize = field.physical_type.fixedWidth(field.type_length) orelse switch (field.physical_type) {
                    .boolean => 1,
                    else => 4 + if (view.isNull(from + i)) 0 else view.byteArray(from + i).len,
                };
                cost +|= width + 1;
            }
            if (cost > buffered.options.max_group_bytes - buffered.base_bytes) return error.GroupTooLarge;
            if (cost > room - bytes) return .{ .rows = i, .bytes = bytes };
            bytes += cost;
        }
        return .{ .rows = limit, .bytes = bytes };
    }

    /// Sets a pair of the footer's key-value metadata, as `Writer.setKeyValue` does.
    pub fn setKeyValue(buffered: *BufferedWriter, key: []const u8, value: ?[]const u8) BufferedWriteError!void {
        if (buffered.state != .open) return error.InvalidState;
        try buffered.writer.setKeyValue(key, value);
    }

    /// Ends the open group, if it has rows, and writes what is left of it.
    pub fn flush(buffered: *BufferedWriter) BufferedWriteError!void {
        if (buffered.state != .open) return error.InvalidState;
        if (buffered.group.rows == 0) return;
        errdefer buffered.state = .failed;
        try buffered.group.finish(&buffered.writer.output);
        buffered.logical_bytes = buffered.base_bytes;
    }

    pub fn finish(buffered: *BufferedWriter) BufferedWriteError!void {
        if (buffered.state != .open) return error.InvalidState;
        errdefer buffered.state = .failed;
        try buffered.flush();
        try buffered.writer.finish();
        buffered.state = .finished;
    }
};

// --- Record writer ---

pub const RecordWriterOptions = struct {
    writer: WriterOptions = .{},
    /// Root records in one row group.
    max_group_rows: usize = 1 << 20,
    /// Conservative logical bytes of one row group: level entries, values,
    /// byte-array offsets, and one validity byte per nullable slot. The writer
    /// holds the group's encoded pages instead, which are usually much smaller.
    max_group_bytes: usize = 64 * 1024 * 1024,
};

pub const RecordWriteError = WriteError || arrow.Error || error{ GroupTooLarge, StreamFailed };

/// Rows of a flat leaf that are converted at a time when Arrow has another form for them.
const converted_rows = 8192;

pub const RecordWriter = struct {
    allocator: std.mem.Allocator,
    records: arrow.Records,
    writer: Writer,
    /// The open row group.
    group: OpenGroup,
    /// One block of nested rows on its way into the group, split into the leaves: those that
    /// have levels of their own (`arrow.Records.nested`) in `entries`, the flat ones in `leaves`.
    /// Flat rows that lie in the Arrow array as they are needed stay there, in `lent`.
    leaves: []reader.ColumnChunk,
    lent: []?reader.FlatRows,
    entries: []reader.LeafEntries,
    lanes: std.ArrayList(arrow.LaneBuffers) = .empty,
    /// Rows are shredded in blocks of up to `block_rows`, which grows and shrinks with the
    /// length of the lists. False shreds them one by one; both write the same file.
    by_block: bool = true,
    block_rows: usize = arrow.block_rows,
    /// Flat rows that Arrow stores in another form.
    converted: reader.ColumnChunk = .{},
    options: RecordWriterOptions,
    /// Logical bytes of the open group.
    bytes: usize = 0,
    state: enum { open, failed, finished } = .open,

    /// Borrows `sink` until deinit. The schema is read here: its names are
    /// copied and it may be released after this call. The writer writes the
    /// leading magic at once.
    pub fn init(allocator: std.mem.Allocator, sink: *std.Io.Writer, schema: *const arrow.Schema, options: RecordWriterOptions) RecordWriteError!RecordWriter {
        if (options.max_group_rows == 0 or options.max_group_rows > std.math.maxInt(i64) or options.max_group_bytes == 0) return error.InvalidOptions;
        var records = try arrow.Records.init(allocator, schema);
        errdefer records.deinit();
        var writer = try Writer.initSchema(allocator, sink, records.nodes, options.writer);
        errdefer writer.deinit();
        const leaves = try allocator.alloc(reader.ColumnChunk, records.columns.len);
        errdefer allocator.free(leaves);
        for (leaves, records.columns) |*leaf, column| leaf.* = .{ .physical_type = column.physical_type, .type_length = @intCast(column.type_length), .max_definition_level = column.max_definition_level };
        const lent = try allocator.alloc(?reader.FlatRows, leaves.len);
        errdefer allocator.free(lent);
        @memset(lent, null);
        const entries = try allocator.alloc(reader.LeafEntries, leaves.len);
        errdefer allocator.free(entries);
        @memset(entries, .{});
        const group: OpenGroup = try .init(&writer.output, writer.columns);
        return .{ .allocator = allocator, .records = records, .writer = writer, .group = group, .leaves = leaves, .lent = lent, .entries = entries, .options = options };
    }

    /// Frees the buffers and the writer. Rows not yet flushed are dropped; an
    /// unfinished file has no footer.
    pub fn deinit(self: *RecordWriter) void {
        for (self.leaves) |*leaf| leaf.deinit(self.allocator);
        for (self.entries) |*entries| entries.deinit(self.allocator);
        self.allocator.free(self.leaves);
        self.allocator.free(self.lent);
        self.allocator.free(self.entries);
        for (self.lanes.items) |*lanes| lanes.deinit(self.allocator);
        self.lanes.deinit(self.allocator);
        self.converted.deinit(self.allocator);
        self.group.deinit(self.allocator);
        self.writer.deinit();
        self.records.deinit();
        self.* = undefined;
    }

    /// Adds the root records of a struct array whose children are the
    /// top-level fields, in schema order. Rows are cut into groups at record
    /// boundaries. Any error fails the writer, and no further call succeeds.
    pub fn writeArray(self: *RecordWriter, array: *const arrow.Array) RecordWriteError!void {
        if (self.state != .open) return error.InvalidState;
        errdefer self.state = .failed;
        try arrow.checkArray(&self.records, array);
        if (arrow.isFlat(&self.records, array)) return self.addFlat(array);
        const total: usize = @intCast(array.length);
        var row: usize = 0;
        while (row < total) {
            const count = @min(total - row, self.block_rows, self.options.max_group_rows - self.group.rows);
            if (self.by_block and count > 1) switch (try self.addBlock(array, row, count)) {
                .done => {
                    row += count;
                    continue;
                },
                .too_large => {
                    self.block_rows = count / 2;
                    continue;
                },
                .by_row => {},
            };
            // Row by row the group ends where it is full, and an error is that of the first row
            // that has one.
            const stop = row + @max(count, 1);
            while (row < stop) : (row += 1) try self.addRow(array, row);
        }
    }

    /// Writes every batch of an Arrow C stream whose schema has the shape of
    /// this writer's schema. Each array is released after it is written. The
    /// stream itself is not released; the caller finishes or deinitializes
    /// this writer.
    pub fn writeStream(self: *RecordWriter, stream: *arrow.Stream) RecordWriteError!void {
        if (self.state != .open) return error.InvalidState;
        errdefer self.state = .failed;
        const get_schema = stream.get_schema orelse return error.StreamFailed;
        const get_next = stream.get_next orelse return error.StreamFailed;
        var schema: arrow.Schema = .{};
        const schema_status = get_schema(stream, &schema);
        if (schema_status != 0) return arrow.streamFailure(schema_status);
        defer if (schema.release) |release| release(&schema);
        var records = try arrow.Records.init(self.allocator, &schema);
        defer records.deinit();
        if (!arrow.sameShape(&records, &self.records)) return error.InvalidSchema;
        while (true) {
            var array: arrow.Array = .{};
            const next_status = get_next(stream, &array);
            if (next_status != 0) return arrow.streamFailure(next_status);
            if (array.release == null) break;
            defer if (array.release) |release| release(&array);
            try self.writeArray(&array);
        }
    }

    /// Sets a pair of the footer's key-value metadata, as `Writer.setKeyValue` does.
    pub fn setKeyValue(self: *RecordWriter, key: []const u8, value: ?[]const u8) RecordWriteError!void {
        if (self.state != .open) return error.InvalidState;
        try self.writer.setKeyValue(key, value);
    }

    /// Ends the open row group early and writes what is left of it. The
    /// buffers keep their capacity for the next group.
    pub fn flush(self: *RecordWriter) RecordWriteError!void {
        if (self.state != .open) return error.InvalidState;
        if (self.group.rows == 0) return;
        errdefer self.state = .failed;
        try self.group.finish(&self.writer.output);
        self.bytes = 0;
    }

    /// Writes the last group and the footer, then flushes the sink. The writer
    /// cannot be used afterwards.
    pub fn finish(self: *RecordWriter) RecordWriteError!void {
        if (self.state != .open) return error.InvalidState;
        errdefer self.state = .failed;
        try self.flush();
        try self.writer.finish();
        self.state = .finished;
    }

    /// Adds the rows of a flat struct array a run at a time: each run is the
    /// longest that fits the open group, so the groups end where `addRow`
    /// would end them.
    fn addFlat(self: *RecordWriter, array: *const arrow.Array) RecordWriteError!void {
        const total: usize = @intCast(array.length);
        var row: usize = 0;
        while (row < total) {
            const fit = try arrow.flatFit(&self.records, array, row, total - row, self.options.max_group_rows - self.group.rows, self.options.max_group_bytes - self.bytes);
            if (fit.count == 0) {
                if (self.group.rows == 0) return error.GroupTooLarge;
                try self.flush();
                continue;
            }
            for (self.group.chunks, 0..) |*chunk, leaf| {
                const most = if (arrow.lendsRows(&self.records, leaf)) fit.count else converted_rows;
                var done: usize = 0;
                while (done < fit.count) {
                    const count = @min(most, fit.count - done);
                    try chunk.addRows(&self.writer.output, try arrow.flatRows(&self.records, self.allocator, &self.converted, leaf, array, row + done, count));
                    done += count;
                }
            }
            self.group.rows += fit.count;
            self.bytes += fit.cost;
            row += fit.count;
        }
    }

    /// Adds `count` rows at once. Nothing is added when they have too many entries for a
    /// block, and when they do not fit the open group or one has an error, which their rows
    /// find one by one.
    fn addBlock(self: *RecordWriter, array: *const arrow.Array, row: usize, count: usize) RecordWriteError!enum { done, too_large, by_row } {
        defer self.clearBlock();
        const cost = arrow.shredBlock(&self.records, self.allocator, self.leaves, self.lent, self.entries, &self.lanes, array, row, count) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            error.BlockTooLarge => return .too_large,
            else => return .by_row,
        };
        if (cost > self.options.max_group_bytes - self.bytes) return .by_row;
        try self.addShredded(count, cost);
        var most: usize = 0;
        for (self.lanes.items) |lanes| most = @max(most, lanes.index.items.len);
        if (count == self.block_rows and most <= arrow.block_entries / 4) self.block_rows = @min(2 * count, arrow.block_rows);
        return .done;
    }

    fn addRow(self: *RecordWriter, array: *const arrow.Array, row: usize) RecordWriteError!void {
        defer self.clearBlock();
        const cost = try self.records.shredRow(self.allocator, self.leaves, self.entries, array, row);
        if (self.group.rows == self.options.max_group_rows or cost > self.options.max_group_bytes - self.bytes) try self.flush();
        if (cost > self.options.max_group_bytes) return error.GroupTooLarge;
        try self.addShredded(1, cost);
    }

    /// Adds the shredded rows to the open group.
    fn addShredded(self: *RecordWriter, rows: usize, cost: usize) RecordWriteError!void {
        const out = &self.writer.output;
        for (self.group.chunks, self.leaves, self.lent, self.entries, self.records.nested) |*chunk, *leaf, lent, *entries, nested| {
            if (nested) try chunk.addRecords(out, entries.rows()) else try chunk.addRows(out, lent orelse .of(leaf, 0, leaf.len));
        }
        self.group.rows += rows;
        self.bytes += cost;
    }

    fn clearBlock(self: *RecordWriter) void {
        @memset(self.lent, null);
        for (self.leaves, self.entries) |*leaf, *entries| {
            leaf.clear();
            entries.clear();
        }
    }
};

// --- Column chunks and pages ---

const Builder = encodings_mod.DictionaryBuilder;
const FlatRows = reader.FlatRows;
const NestedRows = reader.NestedRows;

const ChunkError = std.Io.Writer.Error || error{ OutOfMemory, PageTooLarge, FooterTooLarge, CompressionFailed, UnsupportedCompression };

/// What the trial of a page showed about its column. The chunks of the next row groups go by
/// it, since a trial in each costs much where chunks are short.
const Learned = struct {
    /// How many more chunks go by it before one tries again.
    chunks: u8 = 0,
    /// Whether the chunk did without a dictionary, and the encoding of its pages without one.
    plain: bool = false,
    encoding: ?metadata.Encoding = null,

    const most_chunks = 7;
};

/// How the chunks of one leaf column are written.
const Leaf = struct {
    physical_type: metadata.PhysicalType = .boolean,
    /// Bytes of a FIXED_LEN_BYTE_ARRAY value.
    type_length: u32 = 0,
    max_definition_level: u16 = 0,
    max_repetition_level: u16 = 0,
    order: Order = .none,
    /// Whether the values are UTF-8.
    text: bool = false,
    /// The encoding of the pages that are not dictionary encoded, or null if each chunk has
    /// the one that makes it smallest, and whether the first pages have a dictionary.
    encoding: ?metadata.Encoding = .plain,
    dictionary: bool = false,
    /// Whether the dictionary ends when it does not make the chunk smaller.
    weighs: bool = false,
    compression: codec.Compression = .{},
    /// What the chunks of the row groups before showed.
    learned: Learned = .{},

    /// The encoding of a chunk's pages without a dictionary, or null if one of them has to
    /// settle it.
    fn knownEncoding(leaf: Leaf) ?metadata.Encoding {
        return leaf.encoding orelse if (leaf.learned.chunks > 0) leaf.learned.encoding else null;
    }

    /// Whether its rows arrive with levels. Others have a value or a null each.
    pub fn isNested(leaf: Leaf) bool {
        return leaf.max_definition_level > 1 or leaf.max_repetition_level > 0;
    }

    /// Bytes of a value as its rows have it, or null for a byte array.
    fn width(leaf: Leaf) ?usize {
        return if (leaf.physical_type == .boolean) 1 else leaf.physical_type.fixedWidth(leaf.type_length);
    }
};

/// One page of a column, for the OffsetIndex and ColumnIndex.
const PageEntry = struct {
    /// Where it begins in the file. While its chunk's pages wait, counted from the first one.
    offset: u64,
    size: u64,
    first_row: u64,
    nulls: u64,
    null_page: bool,
    /// False when the page has values but no bound could be written.
    valid: bool,
    lo: Bound = .{},
    hi: Bound = .{},
    lo_key: u64 = 0,
    hi_key: u64 = 0,
};

const Location = struct { offset: u64, length: u64 };

/// A column chunk in the file.
const Chunk = struct {
    offset: u64,
    /// Where the first data page starts: after the dictionary page, if any.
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

/// The byte lengths of the repetition and definition level sections at the
/// front of a page's payload. v2 headers record them; a v1 page has no use for them.
const Sections = struct { repetition: usize = 0, definition: usize = 0 };

/// A data page before its compression. The first `prefix` bytes are the level sections of a v2
/// page, which stay uncompressed.
const Body = struct { encoding: metadata.Encoding, sections: Sections = .{}, prefix: usize = 0, size: usize = 0 };

/// The compressed forms of the open page that its trial made, and of the dictionary that it
/// begins, so that none is compressed again to be written. They hold until the page is written.
const Kept = struct {
    with: Form = .{},
    without: Form = .{},
    dictionary: Form = .{},

    const Form = struct {
        /// Null when the form is not kept.
        body: ?Body = null,
        stored: std.ArrayList(u8) = .empty,

        /// Pages of long texts are compressed again. To keep them would cost more memory than
        /// the time is worth, and their trials are few.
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

/// Finished pages that wait for their place in the file. They lie one behind the other,
/// whichever chunks they are of, in blocks. So they take their own bytes and a part of one
/// block, and none is moved when others arrive. The blocks stay for the next row group, since
/// new memory costs a page fault for every 4 KiB of it.
const PageStore = struct {
    blocks: std.ArrayList(*[block_bytes]u8) = .empty,
    len: usize = 0,
    /// Bytes that others have taken in place of the blocks not in use, less than a block.
    owed: usize = 0,

    const block_bytes = 256 * 1024;

    const Span = struct { at: usize, len: usize };

    fn deinit(store: *PageStore, allocator: std.mem.Allocator) void {
        for (store.blocks.items) |block| allocator.destroy(block);
        store.blocks.deinit(allocator);
    }

    /// Frees blocks that are not in use for `bytes` that a dictionary has grown by. The
    /// dictionaries of a group are largest while its pages are few, so without this they would
    /// take their memory beside that of all pages of the group before.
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

/// What the chunks of a file share: the sink and what went into it, the store, and the
/// buffers that one page is encoded and compressed in.
const FileOutput = struct {
    allocator: std.mem.Allocator,
    sink: *std.Io.Writer,
    options: WriterOptions,
    position: u64 = 0,
    groups: std.ArrayList(Group) = .empty,
    chunks: std.ArrayList(Chunk) = .empty,
    /// Pages of the chunks in the file, in file order; a chunk names its range.
    pages: std.ArrayList(PageEntry) = .empty,
    /// Pages with an index entry, in `pages` or in an open chunk.
    indexed_pages: usize = 0,
    /// Bound bytes referenced by page entries and by chunk statistics.
    bound_bytes: std.ArrayList(u8) = .empty,
    store: PageStore = .{},
    payload: std.Io.Writer.Allocating,
    header: std.Io.Writer.Allocating,
    compressed: std.Io.Writer.Allocating,
    kept: Kept = .{},
    encoder: codec.Encoder,
    /// Definition levels of a flat page with nulls, and dictionary indices of a page of numbers.
    levels: std.ArrayList(u8) = .empty,
    indices: std.ArrayList(u32) = .empty,

    /// `leaves` are the columns whose chunks the file will hold.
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
            // Allocated before all that grows. Between buffers that come and go it would keep
            // the holes that they leave apart.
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
        out.levels.deinit(allocator);
        out.indices.deinit(allocator);
        out.* = undefined;
    }

    /// Writes `parts` to the sink.
    pub fn write(out: *FileOutput, parts: []const []const u8) ChunkError!void {
        for (parts) |part| {
            out.position = std.math.add(u64, out.position, part.len) catch return error.FooterTooLarge;
            if (out.position > std.math.maxInt(i64)) return error.FooterTooLarge;
            try out.sink.writeAll(part);
        }
    }

    /// Makes room for the records of a row group of `leaves` chunks, so that ending it cannot
    /// fail half way.
    pub fn reserveGroup(out: *FileOutput, leaves: usize) ChunkError!void {
        const needed = std.math.add(usize, out.chunks.items.len, leaves) catch return error.FooterTooLarge;
        const bytes = std.math.mul(usize, needed, @sizeOf(Chunk)) catch return error.FooterTooLarge;
        if (out.groups.items.len >= out.options.max_row_groups or bytes > out.options.max_footer_bytes) return error.FooterTooLarge;
        try out.chunks.ensureTotalCapacity(out.allocator, needed);
        try out.groups.ensureUnusedCapacity(out.allocator, 1);
    }

    /// Ends a row group whose `leaves` chunks are in the file.
    pub fn endGroup(out: *FileOutput, rows: u64, leaves: usize) ChunkError!void {
        var bytes: u64 = 0;
        for (out.chunks.items[out.chunks.items.len - leaves ..]) |chunk| bytes = std.math.add(u64, bytes, chunk.raw_size) catch return error.FooterTooLarge;
        if (bytes > std.math.maxInt(i64)) return error.FooterTooLarge;
        out.groups.appendAssumeCapacity(.{ .rows = rows, .bytes = bytes });
        out.emptyStore();
    }

    /// Forgets the pages that waited, once they are all in the file. Their memory stays.
    pub fn emptyStore(out: *FileOutput) void {
        out.store.len = 0;
    }

    /// Whether values feed the bounds at all: statistics or a page index use them.
    fn tracksBounds(out: *const FileOutput) bool {
        return out.options.statistics or out.options.page_index;
    }

    /// Whether a page of a repeated leaf holds whole records. An OffsetIndex gives the row
    /// that a page starts with, and a version 2 page counts the rows it holds.
    fn wholeRecords(out: *const FileOutput) bool {
        return out.options.page_index or out.options.page_version == .v2;
    }

    /// The compressed form of a page whose payload is `payload` and then `values`. The first
    /// `prefix` bytes, the level sections of a v2 page, stay uncompressed in front of it.
    fn compress(out: *FileOutput, compression: codec.Compression, payload: []const u8, values: OpenPage.Plain, prefix: usize) ChunkError![]const u8 {
        const body = if (values.len() == 0) payload[prefix..] else (try values.after(out, payload[prefix..]));
        const bound = codec.Encoder.maxCompressedSize(compression.codec, body.len);
        try out.compressed.ensureTotalCapacityPrecise(prefix + bound);
        out.compressed.clearRetainingCapacity();
        // `after` may have moved the payload.
        if (prefix > 0) try out.compressed.writer.writeAll(out.payload.written()[0..prefix]);
        const room = try out.compressed.writer.writableSliceGreedy(bound);
        const size = out.encoder.compress(compression, body, room[0..bound]) catch |err| return switch (err) {
            error.OutputTooSmall => error.PageTooLarge,
            else => |other| other,
        };
        out.compressed.writer.end = prefix + size;
        return out.compressed.written();
    }

    /// The fields of a page header other than its sizes and checksum.
    const PageShape = struct { entries: usize, rows: u64 = 0, nulls: u64 = 0, encoding: metadata.Encoding = .plain, sections: Sections = .{}, compressed: bool = false };

    /// Serializes the header of a page stored as `stored`, whose payload has `uncompressed`
    /// bytes. A data page is a v2 page when the options ask for it; a dictionary page is
    /// always v1.
    fn pageHeader(out: *FileOutput, kind: enum { data, dictionary }, shape: PageShape, uncompressed: usize, stored: [2][]const u8) ChunkError![]const u8 {
        try out.header.ensureTotalCapacityPrecise(128);
        out.header.clearRetainingCapacity();
        var compact: Compact = .{ .out = &out.header.writer };
        const v2 = kind == .data and out.options.page_version == .v2;
        try compact.integer(1, switch (kind) {
            .dictionary => 2,
            .data => if (v2) 3 else 0,
        });
        try compact.integer(2, try pageSize(uncompressed));
        try compact.integer(3, try pageSize(stored[0].len + stored[1].len));
        if (out.options.checksums) try compact.integer(4, @as(i32, @bitCast(codec.updateCrc32(codec.crc32(stored[0]), stored[1]))));
        switch (kind) {
            .data => if (v2) {
                try compact.field(8, 12);
                try compact.integer(1, try pageSize(shape.entries));
                try compact.integer(2, try pageSize(shape.nulls));
                try compact.integer(3, try pageSize(shape.rows));
                try compact.integer(4, compat.enumToInt(shape.encoding));
                try compact.integer(5, try pageSize(shape.sections.definition));
                try compact.integer(6, try pageSize(shape.sections.repetition));
                try compact.field(7, if (shape.compressed) 1 else 2);
                try compact.stop();
            } else {
                try compact.field(5, 12);
                try compact.integer(1, try pageSize(shape.entries));
                try compact.integer(2, compat.enumToInt(shape.encoding));
                try compact.integer(3, 3);
                try compact.integer(4, 3);
                try compact.stop();
            },
            .dictionary => {
                try compact.field(7, 12);
                try compact.integer(1, try pageSize(shape.entries));
                try compact.integer(2, compat.enumToInt(metadata.Encoding.plain));
                try compact.stop();
            },
        }
        try compact.stop();
        return out.header.written();
    }

    /// Stores the bound of a finished page or column in the writer's order. A
    /// column with no order has no bounds.
    fn storeBoundOf(out: *FileOutput, leaf: Leaf, bounds: *const Bounds, is_max: bool) ChunkError!?Bound {
        switch (leaf.order) {
            .none => return null,
            .bytes, .decimal_bytes => {
                const value = if (is_max) bounds.hi_bytes.items else bounds.lo_bytes.items;
                // A bound is a value of the column's type, which may have a fixed length. The
                // prefix of a decimal is another number.
                if (leaf.order == .bytes and leaf.physical_type == .byte_array) if (out.options.truncate_bounds) |limit| if (value.len > limit) {
                    var raised: [4]u8 = undefined;
                    if (shorten(value, limit, leaf.text, is_max, &raised)) |parts| return out.storeBound(parts, false);
                };
                return out.storeBound(.{ value, &.{} }, true);
            },
            .signed, .unsigned, .ieee => {
                var buffer: [8]u8 = undefined;
                return out.storeBound(.{ encodeKey(leaf.physical_type, leaf.order, boundKey(bounds, is_max), &buffer), &.{} }, true);
            },
        }
    }

    /// Appends a bound in two parts to `bound_bytes`. Returns null when it has more than
    /// `max_bound_bytes`.
    fn storeBound(out: *FileOutput, parts: [2][]const u8, exact: bool) ChunkError!?Bound {
        const start = out.bound_bytes.items.len;
        const len = parts[0].len + parts[1].len;
        if (len > out.options.max_bound_bytes) return null;
        for (parts) |part| try out.bound_bytes.appendSlice(out.allocator, part);
        return .{ .start = start, .len = len, .exact = exact };
    }
};

/// The page that the next rows of a chunk go to.
const OpenPage = struct {
    /// Level entries, which are the rows of a flat leaf; the rows that begin in the page; and
    /// the entries that hold a value.
    entries: usize = 0,
    rows: usize = 0,
    values: usize = 0,
    /// The bytes it counts for against `max_page_bytes`.
    cost: usize = 0,
    bounds: Bounds = .{},
    /// A bit for each row of a nullable flat leaf, set when the row holds a value.
    validity: std.ArrayList(u8) = .empty,
    /// The levels of a nested leaf. The depth that a schema may have keeps them in a byte.
    definition: std.ArrayList(u8) = .empty,
    repetition: std.ArrayList(u8) = .empty,
    /// The values: byte arrays as indices of the dictionary, if the page takes any, and
    /// others as PLAIN bytes. Values of one width are looked up when the page ends, all
    /// together, since a large dictionary is out of the cache each time the chunk is back.
    indices: std.ArrayList(u32) = .empty,
    plain: Plain = .{},

    /// PLAIN bytes behind a few that are free, so that short level sections fit before them
    /// and the two can be compressed as one.
    const Plain = struct {
        list: std.ArrayList(u8) = .empty,

        const front = 64;

        fn len(plain: Plain) usize {
            return plain.list.items.len -| front;
        }

        fn bytes(plain: Plain) []const u8 {
            return if (plain.list.items.len == 0) &.{} else plain.list.items[front..];
        }

        /// Room for `count` more bytes. A list that has to grow grows to `most` bytes at most,
        /// unless it needs more.
        fn add(plain: *Plain, allocator: std.mem.Allocator, count: usize, most: usize) error{OutOfMemory}![]u8 {
            if (plain.list.items.len == 0) {
                try grow(u8, &plain.list, allocator, front + count, front + most);
                plain.list.items.len = front;
            } else try grow(u8, &plain.list, allocator, plain.list.items.len + count, front + most);
            return plain.list.addManyAsSliceAssumeCapacity(count);
        }

        /// `head` and the bytes after it, as one.
        fn after(plain: Plain, out: *FileOutput, head: []const u8) ChunkError![]const u8 {
            if (head.len <= front) {
                @memcpy(plain.list.items[front - head.len ..][0..head.len], head);
                return plain.list.items[front - head.len ..];
            }
            // `head` is the end of the payload.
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

    /// Empties the page and keeps its buffers.
    fn clear(page: *OpenPage, leaf: Leaf) void {
        page.entries = 0;
        page.rows = 0;
        page.values = 0;
        // The length prefixes of two level sections, or of one with a byte more.
        page.cost = if (leaf.isNested()) 8 else if (leaf.max_definition_level > 0) 9 else 0;
        page.bounds.reset();
        page.validity.clearRetainingCapacity();
        page.definition.clearRetainingCapacity();
        page.repetition.clearRetainingCapacity();
        page.indices.clearRetainingCapacity();
        page.plain.list.clearRetainingCapacity();
    }
};

/// Gives `list` room for `needed` items: exactly that when it holds none yet, and twice as
/// much when it goes on, but not past `most` items, which is all that a page usually holds.
fn grow(comptime T: type, list: *std.ArrayList(T), allocator: std.mem.Allocator, needed: usize, most: usize) error{OutOfMemory}!void {
    if (needed <= list.capacity) return;
    return list.ensureTotalCapacityPrecise(allocator, if (list.items.len == 0) needed else @max(needed, @min(2 * needed, most)));
}

/// Rows, or entries of a nested leaf, that an open page takes, and what they add to it.
const Fit = struct {
    entries: usize = 0,
    rows: usize = 0,
    values: usize = 0,
    /// The PLAIN bytes of its values.
    plain: usize = 0,
    cost: usize = 0,
    /// They end the page, since it takes nothing more.
    last: bool = false,
};

const ChunkWriter = struct {
    leaf: Leaf = .{},
    /// Rows and level entries added, and the rows of its finished pages.
    rows: u64 = 0,
    values: u64 = 0,
    paged_rows: u64 = 0,
    /// Its finished pages with their headers, before compression.
    raw: u64 = 0,
    encodings: metadata.EncodingSet = .{},
    /// The encoding of the pages without indices, or null while no page has settled it.
    encoding: ?metadata.Encoding = .plain,
    bounds: Bounds = .{},
    pages: std.ArrayList(PageEntry) = .empty,
    page: OpenPage = .{},
    dictionary: Builder = .{},
    /// What the dictionary held when the store last made room for it.
    dictionary_bytes: usize = 0,
    /// Whether the open page takes indices: the type is eligible and the dictionary within
    /// its bound.
    indexed: bool = false,
    /// Whether the dictionary was clearly worth it when it was weighed last, and if not, the
    /// entries that the chunk has when it is weighed again.
    clear: bool = false,
    weigh_at: u64 = 0,
    /// Whether a page of the chunk was tried, and whether the dictionary was dropped then.
    tried: bool = false,
    dropped: bool = false,
    /// The rows that the chunk is likely to get, or 0 when nothing is known of them.
    likely_rows: u64 = 0,
    /// Where finished pages go. They wait while the dictionary may still grow, and while the
    /// chunks before this one are not in the file. `offset` is the chunk's place once known.
    waits: bool = false,
    offset: ?u64 = null,
    data_offset: u64 = 0,
    has_dictionary: bool = false,
    waiting: std.ArrayList(PageStore.Span) = .empty,
    waiting_bytes: u64 = 0,
    /// The dictionary page of a chunk whose dictionary ended before its place was known.
    waiting_dictionary: ?PageStore.Span = null,

    pub fn deinit(chunk: *ChunkWriter, allocator: std.mem.Allocator) void {
        chunk.bounds.deinit(allocator);
        chunk.pages.deinit(allocator);
        chunk.page.deinit(allocator);
        chunk.dictionary.deinit(allocator);
        chunk.waiting.deinit(allocator);
        chunk.* = undefined;
    }

    /// Frees the buffers that hold values, unless they are small: the next row group would
    /// only allocate them again.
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

    /// Lets the store make room for what the dictionary has grown by.
    fn settle(chunk: *ChunkWriter, out: *FileOutput) void {
        const held = chunk.dictionary.heldBytes();
        if (held > chunk.dictionary_bytes) out.store.giveUp(out.allocator, held - chunk.dictionary_bytes);
        chunk.dictionary_bytes = held;
    }

    /// Starts an empty chunk of `leaf`, keeping the buffers. Its place in the file is known
    /// when it is `next` to be written. It is likely to get as many as `rows`, if not 0.
    pub fn begin(chunk: *ChunkWriter, out: *const FileOutput, leaf: Leaf, next: bool, rows: u64) void {
        std.debug.assert(leaf.max_definition_level <= std.math.maxInt(u8) and leaf.max_repetition_level <= std.math.maxInt(u8));
        chunk.leaf = leaf;
        chunk.rows = 0;
        chunk.values = 0;
        chunk.paged_rows = 0;
        chunk.raw = 0;
        chunk.encodings = .{};
        chunk.encodings.add(.plain);
        chunk.encodings.add(.rle);
        chunk.encoding = leaf.knownEncoding();
        chunk.bounds.reset();
        chunk.pages.clearRetainingCapacity();
        chunk.page.clear(leaf);
        chunk.dictionary.reset(leaf.physical_type == .byte_array, leaf.width() orelse 0);
        const learned = leaf.learned;
        chunk.indexed = leaf.dictionary and !(leaf.weighs and learned.chunks > 0 and learned.plain);
        chunk.clear = learned.chunks > 0;
        chunk.weigh_at = 0;
        chunk.tried = false;
        chunk.dropped = false;
        chunk.likely_rows = rows;
        chunk.waits = chunk.indexed or !next;
        chunk.offset = if (next) out.position else null;
        chunk.data_offset = out.position;
        chunk.has_dictionary = false;
        chunk.waiting.clearRetainingCapacity();
        chunk.waiting_bytes = 0;
        chunk.waiting_dictionary = null;
    }

    /// Adds rows of a flat leaf.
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

    /// Adds the rows of a view of a flat leaf. Those of a dictionary view become values first.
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

    /// Adds whole records of a nested leaf. A page of a repeated leaf holds whole records when
    /// `FileOutput.wholeRecords` says so, and a record that is larger than the page limits has
    /// a page of its own. Otherwise the limits may split a record.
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

    /// Whether the dictionary is past its bound. The open page is then the last with indices.
    /// Byte arrays pass it by one row at most, since no more are added at a time than surely
    /// fit, and numbers, which are added when their page ends, by one page.
    fn passesBound(chunk: *const ChunkWriter, out: *const FileOutput) bool {
        return chunk.indexed and chunk.dictionary.bytes() > out.options.max_dictionary_page_bytes;
    }

    /// The PLAIN bytes that may be added to the open page at a time.
    fn dictionaryRoom(chunk: *const ChunkWriter, out: *const FileOutput) usize {
        if (!chunk.indexed or chunk.leaf.width() != null) return std.math.maxInt(usize);
        return out.options.max_dictionary_page_bytes -| chunk.dictionary.bytes();
    }

    /// The least that a value counts for in the open page: a dictionary index takes up to four
    /// bytes, more than a narrow value.
    fn leastWidth(chunk: *const ChunkWriter) usize {
        return if (chunk.indexed) 4 else 0;
    }

    // --- Rows of a flat leaf ---

    /// The rows from `from` on that the open page takes. A nullable row counts one byte for
    /// its level, and a null as much as the smallest value.
    fn fitRows(chunk: *const ChunkWriter, out: *const FileOutput, rows: FlatRows, from: usize) Fit {
        const free = out.options.max_page_rows - chunk.page.entries;
        var fit = chunk.costOf(rows, from, @min(rows.len - from, free));
        const added = chunk.dictionaryRoom(out);
        if (fit.plain > added) fit = chunk.halve(rows, from, fit.rows, .plain, added);
        // One row may pass the dictionary's bound.
        if (fit.rows == 0) fit = chunk.costOf(rows, from, 1);
        const room = out.options.max_page_bytes -| chunk.page.cost;
        fit.last = fit.rows == free;
        if (fit.cost > room) {
            fit = chunk.halve(rows, from, fit.rows, .cost, room);
            fit.last = true;
        }
        return fit;
    }

    /// As many of the `over` rows from `from` on, which are too many, as `limit` allows by
    /// what they cost or by their PLAIN bytes. Both rise with the rows, so halving finds them.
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
        const nulls = if (rows.nulls == 0) 0 else len - bits_mod.count(rows.validity, rows.validity_start + from, len);
        const present = len - nulls;
        const level: usize = @intFromBool(chunk.leaf.max_definition_level > 0);
        const least = chunk.leastWidth();
        const plain, const values = switch (rows.values) {
            .fixed, .boolean => .{ present *| chunk.leaf.width().?, present *| @max(chunk.leaf.width().?, least) },
            .bytes => |run| @as([2]usize, @splat(4 * present + (run.offsets[from + len] - run.offsets[from] - rows.nullBytes(from, len, nulls)))),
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
            if (rows.nulls == 0) bits_mod.fill(page.validity.items, page.entries, rows.len, true) else bits_mod.copy(page.validity.items, page.entries, rows.validity, rows.validity_start, rows.len);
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
            .bytes => |run| {
                var held: Held = .{ .indices = &page.indices };
                const total = run.offsets[rows.len] - run.offsets[0] - rows.nullBytes(0, rows.len, rows.nulls);
                const values: []u8 = if (chunk.indexed) &.{} else try page.plain.add(allocator, 4 * present + total, chunk.mostPlain(out));
                var at: usize = 0;
                for (0..rows.len) |i| {
                    if (rows.isNull(i)) continue;
                    const value = run.data[run.offsets[i]..run.offsets[i + 1]];
                    if (chunk.indexed) {
                        try held.add(chunk, out, value);
                        continue;
                    }
                    if (value.len > std.math.maxInt(i32)) return error.PageTooLarge;
                    std.mem.writeInt(u32, values[at..][0..4], @intCast(value.len), .little);
                    encodings_mod.copyBytes(values[at + 4 ..][0..value.len], value);
                    at += 4 + value.len;
                    try chunk.observe(out, value);
                }
                try held.flush(chunk, out);
                chunk.settle(out);
            },
        }
    }

    /// Adds the values of the rows that are not null to the open page's bits.
    fn putBooleans(chunk: *ChunkWriter, out: *FileOutput, rows: FlatRows, bitmap: []const u8, start: usize) ChunkError!void {
        const page = &chunk.page;
        const before = page.values;
        const present = rows.len - rows.nulls;
        const packed_bits = try chunk.moreBits(out, present);
        if (rows.nulls == 0) {
            bits_mod.copy(packed_bits, before, bitmap, start, present);
        } else {
            var to = before;
            var at: usize = 0;
            while (at < rows.len) : (at += 64) {
                var marked = bits_mod.load64(rows.validity, rows.validity_start + at);
                if (rows.len - at < 64) marked &= (@as(u64, 1) << @intCast(rows.len - at)) - 1;
                const word = bits_mod.load64(bitmap, start + at);
                var kept: u64 = 0;
                var taken: u7 = 0;
                while (marked != 0) : (marked &= marked - 1) {
                    kept |= (word >> @intCast(@ctz(marked)) & 1) << @intCast(taken);
                    taken += 1;
                }
                bits_mod.store(packed_bits, to, kept, taken);
                to += taken;
            }
        }
        page.bounds.addBooleans(bits_mod.count(packed_bits, before, present), present);
    }

    /// The open page's bits with room for `more`, which are zero.
    fn moreBits(chunk: *ChunkWriter, out: *FileOutput, more: usize) ChunkError![]u8 {
        const plain = &chunk.page.plain;
        const bytes = (chunk.page.values + more + 7) / 8;
        @memset(try plain.add(out.allocator, bytes - plain.len(), (out.options.max_page_rows +| 7) / 8), 0);
        return plain.list.items[OpenPage.Plain.front..];
    }

    // --- Records of a nested leaf ---

    /// The entries from `from` on that the open page takes. An entry counts six bytes for its
    /// levels, beside its value.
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
                // The limit falls inside a record, which goes to the next page, or gets one of
                // its own if it is the first in this one.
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

    /// The entries of the next records whose byte arrays have `added` PLAIN bytes together, or
    /// of one record that has more.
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

    /// What the next `len` entries hold, and what they count for.
    fn reach(chunk: *const ChunkWriter, records: NestedRows, from: Fit, len: usize) Fit {
        const leaf = chunk.leaf;
        const all = len == records.definition.len - from.entries;
        const values = if (all) records.values - from.values else bits_mod.countAtLeast(records.definition[from.entries..][0..len], leaf.max_definition_level);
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
        const rows = if (all) records.rows - from.rows else if (leaf.max_repetition_level > 0) bits_mod.countZeroLevels(records.repetition[from.entries..][0..len]) else len;
        return .{ .entries = len, .rows = rows, .values = values, .plain = plain, .cost = cost };
    }

    /// How many of the next `most` entries count for `room` bytes or less.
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

    /// What the largest value of `fit` counts for.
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
            bits_mod.narrowLevels(list.addManyAsSliceAssumeCapacity(fit.entries), levels[from.entries..][0..fit.entries]);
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
            return page.bounds.addBooleans(ones, run.len);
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

    // --- Values ---

    /// The most PLAIN bytes that an open page can hold, unless it holds one long record.
    fn mostPlain(chunk: *const ChunkWriter, out: *const FileOutput) usize {
        const width = chunk.leaf.width() orelse return out.options.max_page_bytes;
        return @min(out.options.max_page_bytes, out.options.max_page_rows *| width);
    }

    /// The dictionary indices of the open page's values. Values of one width are first added
    /// to the bounds, and to the dictionary if the page takes indices, and stay in the page as
    /// PLAIN bytes. The result is valid until the next page of the file.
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

    /// Values that are not short, on their way into the dictionary a block at a time. Their
    /// indices go to `indices`.
    const Held = struct {
        indices: *std.ArrayList(u32),
        values: [Builder.block][]const u8 = undefined,
        len: usize = 0,

        inline fn add(held: *Held, chunk: *ChunkWriter, out: *FileOutput, value: []const u8) ChunkError!void {
            held.values[held.len] = value;
            held.len += 1;
            if (held.len == held.values.len) try held.flush(chunk, out);
        }

        fn flush(held: *Held, chunk: *ChunkWriter, out: *FileOutput) ChunkError!void {
            if (held.len == 0) return;
            const values = held.values[0..held.len];
            held.len = 0;
            const page = &chunk.page;
            const order = chunk.leaf.order;
            var found: [Builder.block]Builder.Found = undefined;
            try chunk.dictionary.find(out.allocator, values, found[0..values.len]);
            try grow(u32, held.indices, out.allocator, held.indices.items.len + values.len, out.options.max_page_rows);
            const indices = held.indices.addManyAsSliceAssumeCapacity(values.len);
            const counts = out.tracksBounds() and (order == .bytes or order == .decimal_bytes);
            for (values, found[0..values.len], indices) |value, one, *index| {
                index.* = one.index;
                // A value that the page holds already moves no bound; it only counts.
                if (one.on_page and counts) page.bounds.count += 1 else try chunk.observe(out, value);
            }
        }
    };

    /// Adds one value to the open page's bounds. A byte array comes without its length.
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
                if (isNanBits(raw, width)) bounds.addNan(key) else bounds.addKey(key);
            },
            // Numbers arrive in runs.
            .signed, .unsigned => unreachable,
        }
    }

    /// `observe` for values of one width that follow each other.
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

    // --- Pages ---

    /// Ends the open page, if it holds anything.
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

    // --- Whether the dictionary pays ---

    /// The least values of a page that say something of the values to come, and how many of
    /// those count at most. More would not change the answer often.
    const least_weighed = 256;
    const most_ahead = 128 * 1024;

    /// The values that are likely to follow in the chunk, up to `most_ahead`.
    fn valuesAhead(chunk: *const ChunkWriter) usize {
        if (chunk.rows == 0 or chunk.rows > chunk.likely_rows) return most_ahead;
        return @intCast(@min(most_ahead, @as(u128, chunk.values) * (chunk.likely_rows - chunk.rows) / chunk.rows));
    }

    /// Whether the chunk goes on with its dictionary, ends it with the open page, whose indices
    /// these are, or does without one, if no page has used it. That takes a trial of the page.
    /// So it is found out on the first page that says enough, and again on one of which most
    /// values are new, or if the answer was close, when the chunk has four times as many. A
    /// chunk that goes by an earlier one tries only a page of which most values are new.
    fn weigh(chunk: *ChunkWriter, out: *FileOutput, indices: []const u32, ahead: usize) ChunkError!enum { keep, end, drop } {
        if (!chunk.leaf.weighs or indices.len == 0) return .keep;
        const first = chunk.dictionary.earlier.count == 0;
        const new = chunk.dictionary.len() - chunk.dictionary.earlier.count;
        const asked = if (chunk.clear) new > indices.len / 2 else chunk.values >= chunk.weigh_at;
        if (!asked) return .keep;
        // If nothing follows, only a page that can do without the dictionary has a choice.
        if (if (ahead == 0) !first else indices.len < least_weighed) return .keep;
        if (chunk.leaf.width() == null) try chunk.spellOut(out, indices);
        if (first and new == indices.len) {
            // The dictionary holds the values of the page once more, and needs their indices on
            // top. Those to come look as new, so no trial can speak for it.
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

    /// The open page, which holds its values as PLAIN bytes, with the dictionary and without.
    /// `indices` are those of its values.
    fn trial(chunk: *ChunkWriter, out: *FileOutput, indices: []const u32) ChunkError!encodings_mod.DictionaryTrial {
        const dictionary = &chunk.dictionary;
        const earlier = dictionary.earlier;
        // Values are numbered as they come, so the largest index of a half tells how many had.
        const half = @max(earlier.count, encodings_mod.maxIndex(indices[0 .. (indices.len + 1) / 2]) + 1);
        const with = try chunk.sizeAs(out, indices, .rle_dictionary, std.math.maxInt(usize));
        return .{
            .values = indices.len,
            .new = .{ half - earlier.count, dictionary.len() - half },
            .plain = try chunk.sizeWithout(out),
            .indices = with,
            .added = try chunk.sizeOfAdded(out),
        };
    }

    /// What the values that the open page adds to the dictionary take in the file.
    fn sizeOfAdded(chunk: *ChunkWriter, out: *FileOutput) ChunkError!usize {
        const from = chunk.dictionary.earlier.bytes;
        const added = chunk.dictionary.plain.items[from..];
        if (chunk.leaf.compression.codec == .uncompressed or added.len == 0) return added.len;
        const stored = try out.compress(chunk.leaf.compression, added, .{}, 0);
        // The dictionary of a chunk that ends with this page.
        if (from == 0) try out.kept.dictionary.keep(out.allocator, .{ .encoding = .plain, .size = added.len }, stored);
        return stored.len;
    }

    /// What the open page, whose values are its PLAIN bytes, takes in the file without a
    /// dictionary. If the leaf leaves the encoding open, it is settled by this page.
    fn sizeWithout(chunk: *ChunkWriter, out: *FileOutput) ChunkError!usize {
        const any = std.math.maxInt(usize);
        if (chunk.leaf.encoding) |given| return chunk.sizeAs(out, &.{}, given, any);
        chunk.tried = true;
        chunk.encoding = .plain;
        var least = try chunk.sizeAs(out, &.{}, .plain, any);
        // PLAIN values are read fastest, so another encoding has to save a twentieth of them.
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

    /// What the open page takes in the file with `indices`, or without any in `encoding`. The
    /// page is kept in this form if it takes less than `below`.
    fn sizeAs(chunk: *ChunkWriter, out: *FileOutput, indices: []const u32, encoding: metadata.Encoding, below: usize) ChunkError!usize {
        const body = try chunk.build(out, indices, encoding);
        if (chunk.leaf.compression.codec == .uncompressed) return body.size;
        const stored = try chunk.compressed(out, body);
        const form = if (indices.len > 0) &out.kept.with else &out.kept.without;
        if (stored.len < below) try form.keep(out.allocator, body, stored);
        return stored.len;
    }

    /// Writes the levels of the open page to the payload, and its values behind them: as
    /// `indices`, if there are any, or in `encoding`. PLAIN values stay in the page.
    fn build(chunk: *ChunkWriter, out: *FileOutput, indices: []const u32, encoding: metadata.Encoding) ChunkError!Body {
        const page = &chunk.page;
        const leaf = chunk.leaf;
        // Levels take up to three bytes each, and indices four, whatever the encoding makes of
        // them. An allocation that fails inside a write would come out as `WriteFailed`.
        out.payload.clearRetainingCapacity();
        try out.payload.ensureTotalCapacityPrecise(6 * page.entries + 4 * indices.len + 64);
        const prefixed = out.options.page_version == .v1;
        var body: Body = .{ .encoding = encoding };
        if (leaf.max_repetition_level > 0) body.sections.repetition = try writeLevels(&out.payload, page.repetition.items, leaf.max_repetition_level, prefixed);
        if (leaf.isNested()) {
            body.sections.definition = try writeLevels(&out.payload, page.definition.items, leaf.max_definition_level, prefixed);
        } else if (leaf.max_definition_level > 0) body.sections.definition = try chunk.writeValidity(out, prefixed);
        if (!prefixed) body.prefix = body.sections.repetition + body.sections.definition;
        if (indices.len > 0) {
            try encodings_mod.encodeIndices(&out.payload.writer, indices, chunk.dictionary.len());
        } else if (encoding != .plain) try chunk.encodeValues(out, encoding);
        body.size = out.payload.written().len + if (encoding == .plain) page.plain.len() else 0;
        return body;
    }

    /// The page that `build` made, as it is stored.
    fn compressed(chunk: *ChunkWriter, out: *FileOutput, body: Body) ChunkError![]const u8 {
        return out.compress(chunk.leaf.compression, out.payload.written(), if (body.encoding == .plain) chunk.page.plain else .{}, body.prefix);
    }

    /// Puts the byte arrays that `indices` stand for into the open page as PLAIN bytes.
    fn spellOut(chunk: *ChunkWriter, out: *FileOutput, indices: []const u32) ChunkError!void {
        var total: usize = 0;
        for (indices) |index| total += chunk.dictionary.plainOf(index).len;
        const values = try chunk.page.plain.add(out.allocator, total, chunk.mostPlain(out));
        var at: usize = 0;
        for (indices) |index| {
            const value = chunk.dictionary.plainOf(index);
            encodings_mod.copyBytes(values[at..][0..value.len], value);
            at += value.len;
        }
    }

    /// Does without a dictionary that no page has used yet.
    fn dropDictionary(chunk: *ChunkWriter, out: *FileOutput) ChunkError!void {
        chunk.indexed = false;
        chunk.freeDictionary(out.allocator);
        if (chunk.offset != null) try chunk.place(out);
    }

    // --- Pages in the file ---

    /// Encodes and compresses the open page, whose values are `indices` or its PLAIN bytes, and
    /// writes it or lets it wait. `ends` tells whether no values are likely to follow.
    fn writePage(chunk: *ChunkWriter, out: *FileOutput, indices: []const u32, ends: bool) ChunkError!void {
        const page = &chunk.page;
        const leaf = chunk.leaf;
        // A page of few values says little of those to come, and is PLAIN.
        if (chunk.encoding == null and !chunk.indexed and page.values >= @as(usize, if (ends) 1 else least_weighed)) _ = try chunk.sizeWithout(out);
        const encoding: metadata.Encoding = if (indices.len > 0) .rle_dictionary else if (chunk.indexed) .plain else chunk.encoding orelse .plain;
        const form = if (indices.len > 0) &out.kept.with else &out.kept.without;
        const kept = if (form.body) |body| body.encoding == encoding else false;
        const body = if (kept) form.body.? else try chunk.build(out, indices, encoding);
        // The next page needs the room again, unless its values are byte arrays.
        if (indices.len > 0 and leaf.width() == null) page.plain.list.clearAndFree(out.allocator) else if (encoding != .plain) page.plain.list.clearRetainingCapacity();
        const compresses = leaf.compression.codec != .uncompressed;
        const stored: [2][]const u8 = if (kept) .{ form.stored.items, &.{} } else if (compresses) .{ try chunk.compressed(out, body), &.{} } else .{ out.payload.written(), page.plain.bytes() };
        const header = try out.pageHeader(.data, .{ .entries = page.entries, .rows = page.rows, .nulls = page.bounds.nulls, .encoding = encoding, .sections = body.sections, .compressed = compresses }, body.size, stored);
        try chunk.addRaw(header.len + body.size);
        chunk.encodings.add(encoding);
        const size = header.len + stored[0].len + stored[1].len;
        try chunk.recordPage(out, if (chunk.waits) chunk.waiting_bytes else out.position, size);
        const parts = [_][]const u8{ header, stored[0], stored[1] };
        if (chunk.waits) {
            const span = try storeParts(out, &parts);
            // Pages of one chunk that follow each other are one span.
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

    /// Ends dictionary encoding for the rest of the chunk. Its values were not as those to
    /// come, so the next page settles their encoding, if that is open.
    fn endDictionary(chunk: *ChunkWriter, out: *FileOutput) ChunkError!void {
        chunk.indexed = false;
        chunk.encoding = chunk.leaf.knownEncoding();
        if (chunk.offset != null) try chunk.place(out) else chunk.waiting_dictionary = try storeParts(out, &try chunk.dictionaryPage(out));
        // The values and their hash table often take more memory than the pages.
        chunk.freeDictionary(out.allocator);
    }

    /// The chunk's place is where the file ends now: writes its dictionary page, if any value
    /// is in it, and then the pages that wait. The pages to come follow them.
    fn place(chunk: *ChunkWriter, out: *FileOutput) ChunkError!void {
        std.debug.assert(chunk.waits);
        chunk.offset = out.position;
        if (chunk.waiting_dictionary) |span| {
            try chunk.copyWaiting(out, span);
            chunk.has_dictionary = true;
        } else if (chunk.dictionary.len() > 0) {
            try out.write(&try chunk.dictionaryPage(out));
            chunk.has_dictionary = true;
        }
        chunk.data_offset = out.position;
        for (chunk.pages.items) |*entry| entry.offset = std.math.add(u64, entry.offset, out.position) catch return error.FooterTooLarge;
        for (chunk.waiting.items) |span| try chunk.copyWaiting(out, span);
        chunk.waiting.clearRetainingCapacity();
        chunk.waits = false;
    }

    fn copyWaiting(chunk: *const ChunkWriter, out: *FileOutput, span: PageStore.Span) ChunkError!void {
        _ = chunk;
        out.position = std.math.add(u64, out.position, span.len) catch return error.FooterTooLarge;
        if (out.position > std.math.maxInt(i64)) return error.FooterTooLarge;
        try out.store.write(out.sink, span);
    }

    fn storeParts(out: *FileOutput, parts: []const []const u8) ChunkError!PageStore.Span {
        const at = out.store.len;
        for (parts) |part| try out.store.append(out.allocator, part);
        return .{ .at = at, .len = out.store.len - at };
    }

    /// The header and the stored bytes of the dictionary page.
    fn dictionaryPage(chunk: *ChunkWriter, out: *FileOutput) ChunkError![2][]const u8 {
        const values = chunk.dictionary.plain.items;
        const compression = chunk.leaf.compression;
        const kept = &out.kept.dictionary;
        const is_kept = if (kept.body) |body| body.size == values.len else false;
        const stored = if (is_kept) kept.stored.items else if (compression.codec == .uncompressed) values else try out.compress(compression, values, .{}, 0);
        const header = try out.pageHeader(.dictionary, .{ .entries = chunk.dictionary.len() }, values.len, .{ stored, &.{} });
        try chunk.addRaw(header.len + values.len);
        return .{ header, stored };
    }

    /// Ends the chunk and writes what is left of it where the file ends now, or after its
    /// pages that are there. Its record goes to `out.chunks`, which has the room.
    pub fn finish(chunk: *ChunkWriter, out: *FileOutput) ChunkError!void {
        // With the values of the open page the dictionary is complete, so it can go first, and
        // the page after it without a wait.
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
        const stats: ?ChunkStats = if (!out.options.statistics) null else if (bounds.count == 0 and bounds.nans == 0) .{ .nulls = bounds.nulls, .nans = 0, .min = null, .max = null } else .{
            .nulls = bounds.nulls,
            .nans = bounds.nans,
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

    fn addRaw(chunk: *ChunkWriter, bytes: usize) ChunkError!void {
        chunk.raw = std.math.add(u64, chunk.raw, bytes) catch return error.FooterTooLarge;
        if (chunk.raw > std.math.maxInt(i64)) return error.FooterTooLarge;
    }

    /// Folds the finished page into the chunk and, for a leaf with an order, keeps its index
    /// entry when the file gets a page index.
    fn recordPage(chunk: *ChunkWriter, out: *FileOutput, offset: u64, size: u64) ChunkError!void {
        const page = &chunk.page;
        const leaf = chunk.leaf;
        if (out.options.page_index and leaf.order != .none) {
            const bounds = &page.bounds;
            var entry: PageEntry = .{ .offset = offset, .size = size, .first_row = chunk.paged_rows, .nulls = bounds.nulls, .null_page = bounds.count == 0 and bounds.nans == 0, .valid = true };
            if (!entry.null_page) {
                const lo = try out.storeBoundOf(leaf, bounds, false);
                const hi = if (lo != null) try out.storeBoundOf(leaf, bounds, true) else null;
                entry.valid = hi != null;
                entry.lo = lo orelse .{};
                entry.hi = hi orelse .{};
                entry.lo_key = boundKey(bounds, false);
                entry.hi_key = boundKey(bounds, true);
            }
            if (out.indexed_pages * @sizeOf(PageEntry) + out.bound_bytes.items.len >= out.options.max_footer_bytes) return error.FooterTooLarge;
            try chunk.pages.append(out.allocator, entry);
            out.indexed_pages += 1;
        }
        chunk.paged_rows += page.rows;
        try chunk.bounds.merge(out.allocator, leaf.order, &page.bounds);
    }

    /// Writes the definition levels of a flat page.
    fn writeValidity(chunk: *ChunkWriter, out: *FileOutput, prefixed: bool) ChunkError!usize {
        const page = &chunk.page;
        if (page.values == page.entries) return writeLevelRun(&out.payload, 1, page.entries, 1, prefixed);
        out.levels.clearRetainingCapacity();
        try out.levels.ensureTotalCapacityPrecise(out.allocator, page.entries);
        for (0..page.entries) |i| out.levels.appendAssumeCapacity(@intFromBool(bits_mod.get(page.validity.items, i)));
        return writeLevels(&out.payload, out.levels.items, 1, prefixed);
    }

    /// Encodes the page's PLAIN bytes into the payload with an encoding other than PLAIN.
    fn encodeValues(chunk: *ChunkWriter, out: *FileOutput, encoding: metadata.Encoding) ChunkError!void {
        const allocator = out.allocator;
        const plain = chunk.page.plain.bytes();
        const count_of = chunk.page.values;
        // No delta or run encoding of a page exceeds twice its PLAIN bytes plus
        // a few headers; reserving that keeps allocation failures out of the sink.
        try out.payload.ensureUnusedCapacity(2 * plain.len + 256);
        const writer = &out.payload.writer;
        switch (encoding) {
            .delta_binary_packed => switch (chunk.leaf.physical_type) {
                inline .int32, .int64 => |physical| {
                    const Value = if (physical == .int32) i32 else i64;
                    const values = try allocator.alloc(Value, count_of);
                    defer allocator.free(values);
                    for (values, 0..) |*value, i| value.* = std.mem.readInt(Value, plain[i * @sizeOf(Value) ..][0..@sizeOf(Value)], .little);
                    try encodings_mod.encodeBinaryPacked(Value, writer, values);
                },
                else => unreachable,
            },
            .delta_length_byte_array => try encodings_mod.encodeLengthByteArray(allocator, writer, plain, count_of),
            .delta_byte_array => if (chunk.leaf.physical_type == .fixed_len_byte_array)
                try encodings_mod.encodeFixedByteArray(allocator, writer, plain, chunk.leaf.type_length, count_of)
            else
                try encodings_mod.encodeByteArray(allocator, writer, plain, count_of),
            .byte_stream_split => try encodings_mod.encodeByteStreamSplit(allocator, writer, plain, chunk.leaf.width().?),
            .rle => try encodings_mod.encodeBooleans(allocator, &out.payload, plain, count_of),
            else => unreachable,
        }
    }
};

/// The chunks of a row group whose rows arrive for all its columns together.
const OpenGroup = struct {
    chunks: []ChunkWriter,
    rows: u64 = 0,

    pub fn init(out: *const FileOutput, leaves: []const Leaf) error{OutOfMemory}!OpenGroup {
        const group: OpenGroup = .{ .chunks = try out.allocator.alloc(ChunkWriter, leaves.len) };
        for (group.chunks, leaves, 0..) |*chunk, leaf, i| {
            chunk.* = .{};
            chunk.begin(out, leaf, i == 0, 0);
        }
        return group;
    }

    pub fn deinit(group: *OpenGroup, allocator: std.mem.Allocator) void {
        for (group.chunks) |*chunk| chunk.deinit(allocator);
        allocator.free(group.chunks);
        group.* = undefined;
    }

    /// Writes the group and starts an empty one.
    pub fn finish(group: *OpenGroup, out: *FileOutput) ChunkError!void {
        try out.reserveGroup(group.chunks.len);
        for (group.chunks) |*chunk| {
            try chunk.finish(out);
            // Each of the chunks to come may build its dictionary only now, with its last page.
            // The memory of this one is enough for the next.
            chunk.release(out.allocator);
        }
        try out.endGroup(group.rows, group.chunks.len);
        for (group.chunks, 0..) |*chunk, i| chunk.begin(out, chunk.leaf, i == 0, group.rows);
        group.rows = 0;
    }
};

/// A page size as the i32 Thrift field that stores it. A value past i32 cannot
/// be named in a page header, so it is refused.
fn pageSize(value: anytype) error{PageTooLarge}!i32 {
    return std.math.cast(i32, value) orelse error.PageTooLarge;
}

/// Writes one level section at the end of `payload`: the RLE/bit-packed hybrid
/// of `levels` at the bit width of `maximum`. A v1 section starts with its
/// 4-byte little-endian length; a v2 section has none, because its header holds
/// the length. Returns the section's byte length, including a v1 prefix. The
/// caller has checked that no level exceeds `maximum`.
fn writeLevels(payload: *std.Io.Writer.Allocating, levels: []const u8, maximum: u16, prefixed: bool) ChunkError!usize {
    const section = try beginLevels(payload, prefixed);
    try encodings_mod.encodeHybrid(u8, &payload.writer, levels, encodings_mod.bitWidth(maximum));
    return finishLevels(payload, section, prefixed);
}

/// Writes a level section of `count` entries that all equal `level`; the bytes
/// are those `writeLevels` writes for that slice.
fn writeLevelRun(payload: *std.Io.Writer.Allocating, level: u16, count: usize, maximum: u16, prefixed: bool) ChunkError!usize {
    const section = try beginLevels(payload, prefixed);
    try encodings_mod.encodeHybridRun(&payload.writer, level, count, encodings_mod.bitWidth(maximum));
    return finishLevels(payload, section, prefixed);
}

/// Where a level section starts, and where its runs begin after a v1 length.
const LevelSection = struct { start: usize, body: usize };

fn beginLevels(payload: *std.Io.Writer.Allocating, prefixed: bool) ChunkError!LevelSection {
    const start = payload.written().len;
    if (prefixed) try payload.writer.writeInt(u32, 0, .little);
    return .{ .start = start, .body = payload.written().len };
}

/// Fills in a v1 section's length and returns the section's byte length.
fn finishLevels(payload: *std.Io.Writer.Allocating, section: LevelSection, prefixed: bool) ChunkError!usize {
    if (prefixed) {
        const length = std.math.cast(u32, payload.written().len - section.body) orelse return error.PageTooLarge;
        std.mem.writeInt(u32, payload.written()[section.start..][0..4], length, .little);
    }
    return payload.written().len - section.start;
}

/// Copies the values of the slots that `validity` marks, from bit `start` on, to `dst`
/// without gaps. `slots` holds `len` values of `width` bytes, and `dst` as many as are marked.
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
        var marked = bits_mod.load64(validity, start + from);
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

/// Sort order that bounds use for one leaf. `ieee` is the IEEE 754 total order
/// of a FLOAT, DOUBLE, or FLOAT16 leaf. `none` writes null counts only.
const Order = enum { signed, unsigned, ieee, bytes, decimal_bytes, none };

const sign_bit: u64 = 1 << 63;

/// A stored bound: a span of `Writer.bound_bytes`. `exact` is false when the
/// bound was truncated.
const Bound = struct { start: usize = 0, len: usize = 0, exact: bool = true };

/// Running bounds of one page or column chunk. Numeric orders keep order keys
/// (see `totalKey` and `signedKey`); byte orders keep copies of the bounds.
const Bounds = struct {
    nulls: u64 = 0,
    nans: u64 = 0,
    /// Values with a bound: non-null and, for floats, not NaN.
    count: u64 = 0,
    lo: u64 = 0,
    hi: u64 = 0,
    /// Smallest and largest NaN keys, kept for a page or chunk whose non-null
    /// values are all NaN. Only set when `nans` is not zero.
    nan_lo: u64 = 0,
    nan_hi: u64 = 0,
    lo_bytes: std.ArrayList(u8) = .empty,
    hi_bytes: std.ArrayList(u8) = .empty,
    /// The first bytes of `lo_bytes` and `hi_bytes` as integers (see `leadingKey`),
    /// which settle most comparisons.
    lo_key: u128 = 0,
    hi_key: u128 = 0,

    pub fn reset(bounds: *Bounds) void {
        bounds.nulls = 0;
        bounds.nans = 0;
        bounds.count = 0;
        bounds.lo_bytes.clearRetainingCapacity();
        bounds.hi_bytes.clearRetainingCapacity();
    }

    pub fn deinit(bounds: *Bounds, allocator: std.mem.Allocator) void {
        bounds.lo_bytes.deinit(allocator);
        bounds.hi_bytes.deinit(allocator);
    }

    pub inline fn addKey(bounds: *Bounds, key: u64) void {
        if (bounds.count == 0) {
            bounds.lo = key;
            bounds.hi = key;
        } else {
            bounds.lo = @min(bounds.lo, key);
            bounds.hi = @max(bounds.hi, key);
        }
        bounds.count += 1;
    }

    /// Counts a NaN and keeps the order key of its bit pattern in the NaN range.
    pub inline fn addNan(bounds: *Bounds, key: u64) void {
        if (bounds.nans == 0) {
            bounds.nan_lo = key;
            bounds.nan_hi = key;
        } else {
            bounds.nan_lo = @min(bounds.nan_lo, key);
            bounds.nan_hi = @max(bounds.nan_hi, key);
        }
        bounds.nans += 1;
    }

    /// Adds the PLAIN bytes of INT32, INT64, FLOAT, or DOUBLE values that follow each
    /// other, in one pass over vectors of them.
    pub fn addRun(bounds: *Bounds, physical: metadata.PhysicalType, order: Order, bytes: []const u8) void {
        switch (physical) {
            .int32 => {
                const flip: u32 = if (order == .signed) 1 << 31 else 0;
                const run = integerRange(u32, bytes, flip) orelse return;
                // A signed key of 32 bits widens to the key of the same value in 64 bits.
                const signed = order == .signed;
                bounds.addRange(if (signed) signedKey(@as(i32, @bitCast(run.lo ^ flip))) else run.lo, if (signed) signedKey(@as(i32, @bitCast(run.hi ^ flip))) else run.hi, bytes.len / 4);
            },
            .int64 => {
                const run = integerRange(u64, bytes, if (order == .signed) sign_bit else 0) orelse return;
                bounds.addRange(run.lo, run.hi, bytes.len / 8);
            },
            .float => bounds.addFloats(u32, bytes),
            .double => bounds.addFloats(u64, bytes),
            else => unreachable,
        }
    }

    /// Adds `count` booleans, of which `ones` are true.
    pub fn addBooleans(bounds: *Bounds, ones: usize, count: usize) void {
        if (count > 0) bounds.addRange(@intFromBool(ones == count), @intFromBool(ones > 0), count);
    }

    fn addRange(bounds: *Bounds, lo: u64, hi: u64, count: u64) void {
        bounds.lo = if (bounds.count == 0) lo else @min(bounds.lo, lo);
        bounds.hi = if (bounds.count == 0) hi else @max(bounds.hi, hi);
        bounds.count += count;
    }

    fn addFloats(bounds: *Bounds, comptime Bits: type, bytes: []const u8) void {
        const run = floatRange(Bits, bytes);
        const total = bytes.len / @sizeOf(Bits);
        if (run.nans < total) bounds.addRange(run.lo, run.hi, total - run.nans);
        if (run.nans == 0) return;
        bounds.nan_lo = if (bounds.nans == 0) run.nan_lo else @min(bounds.nan_lo, run.nan_lo);
        bounds.nan_hi = if (bounds.nans == 0) run.nan_hi else @max(bounds.nan_hi, run.nan_hi);
        bounds.nans += run.nans;
    }

    pub fn addBytes(bounds: *Bounds, allocator: std.mem.Allocator, order: Order, value: []const u8) error{OutOfMemory}!void {
        defer bounds.count += 1;
        const first = bounds.count == 0;
        const key = leadingKey(order, value);
        // Keys that differ order the values as the values themselves are ordered. Keys of
        // decimals do only when the values have one length.
        const keyed = !first and (order == .bytes or (value.len == bounds.lo_bytes.items.len and value.len == bounds.hi_bytes.items.len));
        if (keyed and key > bounds.lo_key and key < bounds.hi_key) return;
        if (first or (if (keyed and key != bounds.lo_key) key < bounds.lo_key else compareBytes(order, value, bounds.lo_bytes.items) == .lt)) {
            try bounds.setLow(allocator, order, value);
        }
        if (first or (if (keyed and key != bounds.hi_key) key > bounds.hi_key else compareBytes(order, value, bounds.hi_bytes.items) == .gt)) {
            try bounds.setHigh(allocator, order, value);
        }
    }

    /// `addBytes` for values of `width` bytes each, at most eight, that follow each other.
    pub fn addBytesRun(bounds: *Bounds, allocator: std.mem.Allocator, order: Order, width: usize, values: []const u8) error{OutOfMemory}!void {
        if (values.len == 0) return;
        const flip: u64 = if (order == .decimal_bytes) sign_bit else 0;
        var lo: u64 = std.math.maxInt(u64);
        var hi: u64 = 0;
        var at: usize = 0;
        while (at < values.len) : (at += width) {
            // The value's first byte becomes the key's highest, as `leadingKey` has it.
            const key = @byteSwap(loadBytes(values, at, width)) ^ flip;
            lo = @min(lo, key);
            hi = @max(hi, key);
        }
        const count = bounds.count + values.len / width;
        for ([_]u64{ lo, hi }) |key| {
            var value: [8]u8 = undefined;
            std.mem.writeInt(u64, &value, key ^ flip, .big);
            try bounds.addBytes(allocator, order, value[0..width]);
        }
        bounds.count = count;
    }

    fn setLow(bounds: *Bounds, allocator: std.mem.Allocator, order: Order, value: []const u8) error{OutOfMemory}!void {
        bounds.lo_bytes.clearRetainingCapacity();
        try bounds.lo_bytes.appendSlice(allocator, value);
        bounds.lo_key = leadingKey(order, value);
    }

    fn setHigh(bounds: *Bounds, allocator: std.mem.Allocator, order: Order, value: []const u8) error{OutOfMemory}!void {
        bounds.hi_bytes.clearRetainingCapacity();
        try bounds.hi_bytes.appendSlice(allocator, value);
        bounds.hi_key = leadingKey(order, value);
    }

    /// Folds a finished page into a chunk's bounds.
    pub fn merge(bounds: *Bounds, allocator: std.mem.Allocator, order: Order, page: *const Bounds) error{OutOfMemory}!void {
        bounds.nulls += page.nulls;
        if (page.nans > 0) {
            if (bounds.nans == 0) {
                bounds.nan_lo = page.nan_lo;
                bounds.nan_hi = page.nan_hi;
            } else {
                bounds.nan_lo = @min(bounds.nan_lo, page.nan_lo);
                bounds.nan_hi = @max(bounds.nan_hi, page.nan_hi);
            }
        }
        bounds.nans += page.nans;
        if (page.count == 0) return;
        switch (order) {
            .bytes, .decimal_bytes => {
                if (bounds.count == 0 or compareBytes(order, page.lo_bytes.items, bounds.lo_bytes.items) == .lt) {
                    try bounds.setLow(allocator, order, page.lo_bytes.items);
                }
                if (bounds.count == 0 or compareBytes(order, page.hi_bytes.items, bounds.hi_bytes.items) == .gt) {
                    try bounds.setHigh(allocator, order, page.hi_bytes.items);
                }
            },
            else => {
                if (bounds.count == 0) {
                    bounds.lo = page.lo;
                    bounds.hi = page.hi;
                } else {
                    bounds.lo = @min(bounds.lo, page.lo);
                    bounds.hi = @max(bounds.hi, page.hi);
                }
            },
        }
        bounds.count += page.count;
    }
};

/// The leading bytes of `value` as an integer (see `bits_mod.shortKey`). A decimal's sign
/// bit is flipped, so that keys of one length order as the two's complement values do.
fn leadingKey(order: Order, value: []const u8) u128 {
    const key = bits_mod.shortKey(value);
    return if (order == .decimal_bytes) key ^ (1 << 127) else key;
}

/// Bytes that one step of a run covers.
const run_step = 64;

/// The smallest and largest key of a run of little-endian integers, the key of a value
/// being its bits with `flip` changed. Null when the run is empty.
fn integerRange(comptime Bits: type, bytes: []const u8, flip: Bits) ?struct { lo: Bits, hi: Bits } {
    const width = @sizeOf(Bits);
    if (bytes.len < width) return null;
    const lanes = run_step / width;
    const Keys = @Vector(lanes, Bits);
    var lows: Keys = @splat(std.math.maxInt(Bits));
    var highs: Keys = @splat(0);
    var at: usize = 0;
    while (at + run_step <= bytes.len) : (at += run_step) {
        const keys = loadAs(Keys, bytes[at..][0..run_step]) ^ @as(Keys, @splat(flip));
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

/// The smallest and largest total order key of a run of floats, for its NaNs and for its
/// other values apart, and the count of its NaNs. A range that holds nothing is not set.
fn floatRange(comptime Bits: type, bytes: []const u8) struct { lo: Bits, hi: Bits, nan_lo: Bits, nan_hi: Bits, nans: u64 } {
    const width = @sizeOf(Bits);
    const lanes = run_step / width;
    const Keys = @Vector(lanes, Bits);
    const max: Bits = std.math.maxInt(Bits);
    const sign: Bits = 1 << (@bitSizeOf(Bits) - 1);
    // The bits of infinity: a NaN has the same exponent and a larger fraction.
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
        // The last step repeats the run's last value, which changes no range.
        const step: *const [run_step]u8 = if (rest.len >= run_step) rest[0..run_step] else blk: {
            @memcpy(padded[0..rest.len], rest);
            var filled = rest.len;
            while (filled < run_step) : (filled += width) @memcpy(padded[filled..][0..width], rest[rest.len - width ..]);
            break :blk &padded;
        };
        const raw = loadAs(Keys, step);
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

/// The key of the minimum or maximum of a page or chunk: its smallest or
/// largest non-NaN key, or, when every value is NaN, its smallest or largest NaN key.
fn boundKey(bounds: *const Bounds, is_max: bool) u64 {
    if (bounds.count == 0) return if (is_max) bounds.nan_hi else bounds.nan_lo;
    return if (is_max) bounds.hi else bounds.lo;
}

/// A shorter bound in place of `value`, which has more than `limit` bytes: a prefix of at most
/// `limit` bytes, and for a maximum its last byte raised, which comes second. The bound of a
/// text is a text too: it ends between two characters, and the last one is raised to the next.
/// Null when no such bound exists. `raised` holds the second part.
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

/// Where the byte at `index` begins, or in a text the character that it is a part of.
fn characterStart(value: []const u8, index: usize, text: bool) usize {
    var start = index;
    while (text and start > 0 and index - start < 3 and value[start] & 0xc0 == 0x80) start -= 1;
    return start;
}

/// The byte or the character that follows `last` and has its length, or null when there is none.
fn raise(last: []const u8, text: bool, buffer: *[4]u8) ?[]const u8 {
    const next = buffer[0..last.len];
    @memcpy(next, last);
    var i = last.len - 1;
    // The bytes of a character after its first count from 0x80 to 0xbf.
    while (i > 0 and next[i] == 0xbf) : (i -= 1) next[i] = 0x80;
    next[i] +%= 1;
    return if (if (text) bits_mod.isUtf8(next) else next[0] != 0) next else null;
}

/// Column statistics of one chunk, or of one page in the page index.
const ChunkStats = struct {
    nulls: u64,
    nans: u64,
    min: ?Bound,
    max: ?Bound,
};

/// Sort order of a leaf whose schema node carries no annotation or only the
/// physical type matters.
fn fieldOrder(physical: metadata.PhysicalType) Order {
    return switch (physical) {
        .boolean => .unsigned,
        .int32, .int64 => .signed,
        .float, .double => .ieee,
        .byte_array, .fixed_len_byte_array => .bytes,
        else => .none,
    };
}

/// Sort order of a leaf from its logical or converted type. An unknown annotation
/// falls back to the physical type.
fn leafOrder(node: metadata.SchemaNode, physical: metadata.PhysicalType) Order {
    const base = fieldOrder(physical);
    if (node.logical_type) |logical| return switch (logical) {
        .integer => |integer| integerOrder(integer.signed, physical),
        .decimal => decimalOrder(physical),
        .float16 => if (physical == .fixed_len_byte_array) .ieee else base,
        .unknown => .none,
        else => base,
    };
    if (node.converted_type) |converted| return switch (converted) {
        .uint_8, .uint_16, .uint_32, .uint_64 => integerOrder(false, physical),
        .int_8, .int_16, .int_32, .int_64 => integerOrder(true, physical),
        .decimal => decimalOrder(physical),
        .interval => .none,
        else => base,
    };
    return base;
}

fn integerOrder(signed: bool, physical: metadata.PhysicalType) Order {
    return switch (physical) {
        .int32, .int64 => if (signed) .signed else .unsigned,
        else => fieldOrder(physical),
    };
}

/// Decimals compare by value: as integers when stored as INT32 or INT64, and
/// as signed big-endian two's complement when stored as bytes.
fn decimalOrder(physical: metadata.PhysicalType) Order {
    return switch (physical) {
        .int32, .int64 => .signed,
        .byte_array, .fixed_len_byte_array => .decimal_bytes,
        else => .none,
    };
}

/// Maps a signed integer to an unsigned key with the same order.
fn signedKey(value: i64) u64 {
    return @as(u64, @bitCast(value)) ^ sign_bit;
}

/// The width in bits of a float leaf's value, or null for other types.
fn floatWidth(physical: metadata.PhysicalType) ?u7 {
    return switch (physical) {
        .float => 32,
        .double => 64,
        .fixed_len_byte_array => 16,
        else => null,
    };
}

/// The bits of a PLAIN-encoded float value of `physical`, zero-extended.
fn floatBits(physical: metadata.PhysicalType, bytes: []const u8) u64 {
    return switch (physical) {
        .float => std.mem.readInt(u32, bytes[0..4], .little),
        .double => std.mem.readInt(u64, bytes[0..8], .little),
        .fixed_len_byte_array => std.mem.readInt(u16, bytes[0..2], .little),
        else => unreachable,
    };
}

/// Whether the bits of a float of `width` bits are a NaN of any payload.
fn isNanBits(raw: u64, width: u7) bool {
    return switch (width) {
        16 => std.math.isNan(@as(f16, @bitCast(@as(u16, @truncate(raw))))),
        32 => std.math.isNan(@as(f32, @bitCast(@as(u32, @truncate(raw))))),
        else => std.math.isNan(@as(f64, @bitCast(raw))),
    };
}

/// Maps the bits of a float of `width` bits to an unsigned key in the IEEE 754
/// total order: -NaN < -Inf < ... < -0.0 < +0.0 < ... < +Inf < +NaN. Every bit
/// pattern has its own key, so -0.0 and +0.0 are distinct and a NaN keeps its payload order.
fn totalKey(raw: u64, width: u7) u64 {
    const sign = signBitOf(width);
    return if (raw & sign != 0) ~raw & (sign | (sign - 1)) else raw | sign;
}

/// Inverts `totalKey`.
fn totalBits(key: u64, width: u7) u64 {
    const sign = signBitOf(width);
    return if (key & sign != 0) key & ~sign else ~key & (sign | (sign - 1));
}

fn signBitOf(width: u7) u64 {
    return @as(u64, 1) << @intCast(width - 1);
}

/// Writes a bound of a numeric order in PLAIN encoding into `out`.
fn encodeKey(physical: metadata.PhysicalType, order: Order, key: u64, out: *[8]u8) []const u8 {
    switch (physical) {
        .boolean => {
            out[0] = @truncate(key);
            return out[0..1];
        },
        // The low 32 bits of a signed key are the bits of the value.
        .int32 => {
            std.mem.writeInt(u32, out[0..4], @truncate(key), .little);
            return out[0..4];
        },
        .int64 => {
            std.mem.writeInt(u64, out, if (order == .signed) key ^ sign_bit else key, .little);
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

/// Compares two's complement big-endian values of any length. The shorter
/// value is sign-extended, so the first byte compares as signed.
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
    return .{ .offset = 0, .size = 0, .first_row = 0, .nulls = 0, .null_page = false, .valid = true, .lo_key = signedKey(low), .hi_key = signedKey(high) };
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
    // Every block is in use.
    store.giveUp(gpa, 2 * block);
    try std.testing.expectEqual(@as(usize, 4), store.blocks.items.len);
    store.len = 0;
    // The growth adds up until it is worth a block.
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
    try encodings_mod.encodeHybrid(u16, &out, levels, bit_width);
    try std.testing.expectEqualSlices(u8, expected, out.buffered());
    var decoder = try encodings_mod.RleDecoder.init(out.buffered(), bit_width);
    var decoded: [256]u16 = undefined;
    try decoder.decode(u16, decoded[0..levels.len]);
    try std.testing.expectEqualSlices(u16, levels, decoded[0..levels.len]);
}

test "[unit] - [level encoder]: thirty equal levels form one RLE run" {
    // Header 30 << 1 = 0x3c, then the one-byte value 1.
    try expectHybrid(&@as([30]u16, @splat(1)), 1, &.{ 0x3c, 0x01 });
}

test "[edge] - [level encoder]: eight equal levels at bit width 1 stay bit-packed" {
    // Below the bit width 1 threshold of 24 values, the run is packed: header 0x03, byte 0xff.
    try expectHybrid(&@as([8]u16, @splat(1)), 1, &.{ 0x03, 0xff });
}

test "[unit] - [level encoder]: alternating levels form one bit-packed group" {
    // Header (1 << 1) | 1 = 0x03. Level 1 at positions 1, 3, 5, 7 sets bits 1, 3, 5, 7.
    try expectHybrid(&.{ 0, 1, 0, 1, 0, 1, 0, 1 }, 1, &.{ 0x03, 0xaa });
}

test "[edge] - [level encoder]: all-null levels form one RLE run of zeros" {
    // Header 24 << 1 = 0x30, then the value 0.
    try expectHybrid(&@as([24]u16, @splat(0)), 1, &.{ 0x30, 0x00 });
}

test "[edge] - [level encoder]: a section ending mid-group zero-fills its last group" {
    // Two groups: the first holds 0,1,0,1,0,1,0,1 (0xaa); the second holds
    // 0,1,0,1,0 and three zero pad values (0x0a). Header (2 << 1) | 1 = 0x05.
    try expectHybrid(&.{ 0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0 }, 1, &.{ 0x05, 0xaa, 0x0a });
}

test "[edge] - [level encoder]: a literal run takes values from the RLE run after it" {
    // Levels 0,1 are the literal run. It is padded to a group with six zeros
    // from the 41-zero run that follows; the 35 zeros left form one RLE run.
    // Header (1 << 1) | 1 = 0x03, the group 0,1,0,0,0,0,0,0 = 0x02, then the RLE
    // header 35 << 1 = 0x46 and the value 0.
    var levels: [43]u16 = @splat(0);
    levels[1] = 1;
    try expectHybrid(&levels, 1, &.{ 0x03, 0x02, 0x46, 0x00 });
}

test "[unit] - [level encoder]: runs around a group of 8 mix RLE and bit-packed runs" {
    // Two bit width 2 values per level. Literal group 1,2,1,2,1,2,1,2 packs to
    // 0x99 0x99 under header 0x03. Twelve 3s form one RLE run: header 12 << 1 = 0x18,
    // value 0x03. The tail 0,1,2 is one group, 0x24 0x00, under header 0x03.
    var levels: [23]u16 = undefined;
    for (levels[0..8], 0..) |*level, i| level.* = if (i % 2 == 0) 1 else 2;
    @memset(levels[8..20], 3);
    levels[20..23].* = .{ 0, 1, 2 };
    try expectHybrid(&levels, 2, &.{ 0x03, 0x99, 0x99, 0x18, 0x03, 0x03, 0x24, 0x00 });
}

test "[unit] - [level encoder]: bit width 9 stores RLE values in two bytes" {
    // Header 8 << 1 = 0x10, then the value 300 = 0x012c little-endian.
    try expectHybrid(&@as([8]u16, @splat(300)), 9, &.{ 0x10, 0x2c, 0x01 });
}

test "[unit] - [level encoder]: bit width 9 packs a group into nine bytes" {
    // Value 256 sets bit 8, which is bit 0 of the second byte.
    try expectHybrid(&.{ 256, 0, 0, 0, 0, 0, 0, 0 }, 9, &.{ 0x03, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00 });
}

test "[unit] - [level encoder]: a level section starts with its byte length" {
    var payload: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer payload.deinit();
    _ = try writeLevels(&payload, &@as([30]u8, @splat(1)), 1, true);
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
        try encodings_mod.encodeHybrid(u16, &out, levels[0..count], encodings_mod.bitWidth(maximum));
        var decoder = try encodings_mod.RleDecoder.init(out.buffered(), encodings_mod.bitWidth(maximum));
        var decoded: [200]u16 = undefined;
        try decoder.decode(u16, decoded[0..count]);
        try std.testing.expectEqualSlices(u16, levels[0..count], decoded[0..count]);
    }
}

test "[edge] - [cut bounds]: a bound of text is cut between characters, and its last one is raised" {
    const cases = [_]struct { value: []const u8, limit: usize, min: ?[]const u8, max: ?[]const u8, text: bool = true }{
        // The limit falls inside a character, or behind it.
        .{ .value = "a\u{e9}x", .limit = 2, .min = "a", .max = "b" },
        .{ .value = "a\u{e9}x", .limit = 3, .min = "a\u{e9}", .max = "a\u{ea}" },
        .{ .value = "\u{6f3f}x", .limit = 3, .min = "\u{6f3f}", .max = "\u{6f40}" },
        // The next character is longer, or a surrogate, or there is none.
        .{ .value = "a\u{7ff}x", .limit = 3, .min = "a\u{7ff}", .max = "b" },
        .{ .value = "a\u{d7ff}x", .limit = 4, .min = "a\u{d7ff}", .max = "b" },
        .{ .value = "\u{10ffff}x", .limit = 4, .min = "\u{10ffff}", .max = null },
        .{ .value = "\x7fx", .limit = 1, .min = "\x7f", .max = null },
        // The first character is longer than the limit.
        .{ .value = "\u{6f22}\u{5b57}", .limit = 2, .min = null, .max = null },
        // Bytes are cut anywhere.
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
            // Only the lengths whose first bit is the number's sign.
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

/// Adds the values of `bytes` one at a time, as `addRun` must.
fn addEach(bounds: *Bounds, physical: metadata.PhysicalType, order: Order, bytes: []const u8) void {
    const width = physical.fixedWidth(0).?;
    var at: usize = 0;
    while (at < bytes.len) : (at += width) {
        const raw: u64 = if (width == 4) std.mem.readInt(u32, bytes[at..][0..4], .little) else std.mem.readInt(u64, bytes[at..][0..8], .little);
        if (floatWidth(physical)) |float_width| {
            const key = totalKey(raw, float_width);
            if (isNanBits(raw, float_width)) bounds.addNan(key) else bounds.addKey(key);
        } else if (width == 4) {
            bounds.addKey(if (order == .signed) signedKey(@as(i32, @bitCast(@as(u32, @truncate(raw))))) else raw);
        } else bounds.addKey(if (order == .signed) raw ^ sign_bit else raw);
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
            // Two runs in turn, the first often empty, of random bits, small numbers, and NaNs.
            for (0..2) |_| {
                const count = random.uintLessThan(usize, 40);
                const values = bytes[0 .. count * width];
                random.bytes(values);
                if (case.order == .ieee) for (0..count) |i| {
                    // The top bytes of a NaN, an infinity, or a zero, of either sign.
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
            try std.testing.expectEqual(each.count, run.count);
            try std.testing.expectEqual(each.nans, run.nans);
            if (each.count > 0) try std.testing.expectEqual([2]u64{ each.lo, each.hi }, [2]u64{ run.lo, run.hi });
            if (each.nans > 0) try std.testing.expectEqual([2]u64{ each.nan_lo, each.nan_hi }, [2]u64{ run.nan_lo, run.nan_hi });
        }
    }
}

test "[property] - [bounds]: a run of short byte values has the bounds of its values added one by one" {
    const gpa = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    // Few distinct bytes make values that are equal or differ in their last byte common.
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
        try std.testing.expectEqual(each.count, run.count);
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
        // Few distinct bytes and long shared starts make ties and prefixes common.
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
        try std.testing.expectEqual(@as(u64, values.len), bounds.count);
    };
}
