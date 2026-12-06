//! Writes Parquet data pages, as data page v1 or v2, to a caller-owned
//! synchronous sink. Values are PLAIN, in the encoding set for their physical type
//! (`WriterOptions.encodings`), or dictionary encoded within a bound
//! (`WriterOptions.dictionary`). Each page is compressed with the codec of its
//! column chunk.
//!
//! Columns arrive in schema order. Each append borrows its input only for the
//! call and emits bounded pages, optionally combining small appends. Footer
//! metadata grows with row groups. finish writes the page indexes, then the
//! footer, and flushes; deinit only frees memory.
//!
//! Statistics are computed while each page is encoded. Bounds follow the
//! column order of the logical type: signed or unsigned integers, floats in the
//! IEEE 754 total order (NaN counted apart, and bounded by NaN only when every
//! value is NaN), byte-wise for strings and binary, and signed big-endian for
//! decimals. Columns without a defined order (INT96) carry null counts only.

const std = @import("std");
const thrift = @import("thrift.zig");
const stats_mod = @import("writer_stats.zig");
const Order = stats_mod.Order;
const sign_bit = stats_mod.sign_bit;
const Bound = stats_mod.Bound;
const Bounds = stats_mod.Bounds;
const ChunkStats = stats_mod.ChunkStats;
const fieldOrder = stats_mod.fieldOrder;
const leafOrder = stats_mod.leafOrder;
const integerOrder = stats_mod.integerOrder;
const decimalOrder = stats_mod.decimalOrder;
const signedKey = stats_mod.signedKey;
const boundKey = stats_mod.boundKey;
const floatBits = stats_mod.floatBits;
const floatWidth = stats_mod.floatWidth;
const isNanBits = stats_mod.isNanBits;
const totalKey = stats_mod.totalKey;
const encodeKey = stats_mod.encodeKey;
const compareBytes = stats_mod.compareBytes;
const compareSignedBigEndian = stats_mod.compareSignedBigEndian;
const builtin = @import("builtin");
const codec = @import("codec.zig");
const metadata = @import("metadata.zig");
const compat = @import("compat.zig");
const stream = @import("stream.zig");
const batch_mod = @import("batch.zig");
const bits = @import("bits.zig");
const level_bits = @import("levels.zig");
const rle = @import("rle.zig");
const dict_encoding = @import("encoding/dictionary.zig");
const delta = @import("encoding/delta.zig");
const byte_stream_split = @import("encoding/byte_stream_split.zig");
const crc32 = @import("crc32.zig");
const utf8 = @import("utf8.zig");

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
/// dictionary form (not BOOLEAN or INT96).
pub const DictionaryPolicy = enum { off, byte_arrays, all };

/// Data page layout. v2 stores the level sections uncompressed, outside the
/// compressed values, and records the null and row counts in its header.
pub const PageVersion = enum { v1, v2 };

/// INT32 and INT64 values. DELTA_BINARY_PACKED stores differences between
/// neighbours in blocks of 128 values. BYTE_STREAM_SPLIT puts each byte position
/// of the values in its own stream.
pub const IntegerEncoding = enum { plain, delta_binary_packed, byte_stream_split };

/// BYTE_ARRAY values. The delta encodings store the lengths as
/// DELTA_BINARY_PACKED; DELTA_BYTE_ARRAY also stores each value's prefix shared
/// with the previous value.
pub const ByteArrayEncoding = enum { plain, delta_length_byte_array, delta_byte_array };

/// FLOAT and DOUBLE values. BYTE_STREAM_SPLIT puts each byte position of the
/// values in its own stream.
pub const FloatEncoding = enum { plain, byte_stream_split };

/// FIXED_LEN_BYTE_ARRAY values. DELTA_BYTE_ARRAY shares each value's prefix with
/// the previous value; BYTE_STREAM_SPLIT works as for the fixed-width types.
pub const FixedLenEncoding = enum { plain, delta_byte_array, byte_stream_split };

/// BOOLEAN values. RLE stores runs of equal values in the RLE/bit-packed hybrid.
pub const BooleanEncoding = enum { plain, rle };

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
    /// Whether its pages are dictionary encoded while the dictionary is within its bound.
    /// BOOLEAN and INT96 have no dictionary. Null keeps the file's policy.
    dictionary: ?bool = null,
};

/// Value encodings of the pages that are not dictionary encoded. Each option
/// applies to the physical types named in its comment; other types stay PLAIN.
pub const Encodings = struct {
    integer: IntegerEncoding = .plain,
    byte_array: ByteArrayEncoding = .plain,
    float: FloatEncoding = .plain,
    fixed_len_byte_array: FixedLenEncoding = .plain,
    boolean: BooleanEncoding = .plain,
};

pub const WriterOptions = struct {
    /// Codec of every page: uncompressed, Snappy, Gzip, Zstd, LZ4_RAW, Brotli, or
    /// LZ4 in its deprecated Hadoop framing, one frame per page (codec 5).
    compression: metadata.Codec = .uncompressed,
    /// Zstd level (1 to 22) or Brotli quality (0 to 11). Null selects the codec's
    /// default. A codec without a level refuses a value.
    compression_level: ?i32 = null,
    page_version: PageVersion = .v1,
    /// Value encodings of pages that are not dictionary encoded.
    encodings: Encodings = .{},
    /// Dictionary encoding of value pages. A column's first pages use it until
    /// its dictionary passes `max_dictionary_page_bytes`; the rest of the column
    /// chunk uses `encodings`. PyArrow and parquet-rs enable dictionaries by
    /// default for every type, so `all` matches them; this default covers byte
    /// arrays only.
    dictionary: DictionaryPolicy = .byte_arrays,
    /// Columns whose encoding differs from `encodings` and `dictionary`. Read by `init`.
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
    /// Byte-array bounds longer than this are truncated and marked inexact:
    /// min keeps a prefix, max keeps a prefix with its last byte raised. Null
    /// keeps every bound whole. Decimal bounds are never truncated: a prefix of
    /// a signed big-endian number is not a bound on it.
    truncate_bounds: ?usize = null,
    /// Bounds longer than this many bytes after truncation are not written, and a chunk with
    /// a page that has none has no ColumnIndex.
    max_bound_bytes: usize = 4096,
};

pub const WriteError = std.Io.Writer.Error || error{
    OutOfMemory,
    InvalidSchema,
    InvalidBatch,
    InvalidState,
    RowCountMismatch,
    UnsupportedType,
    UnsupportedCompression,
    CompressionFailed,
    UnsupportedNesting,
    PageTooLarge,
    MetadataTooLarge,
};

const Group = struct { rows: u64, bytes: u64 };

/// Values of the current column on their way into the dictionary, a block at a time.
const Held = struct {
    values: [dict_encoding.Builder.block][]const u8 = undefined,
    len: usize = 0,

    inline fn add(held: *Held, writer: *Writer, value: []const u8) WriteError!void {
        held.values[held.len] = value;
        held.len += 1;
        if (held.len == held.values.len) try held.flush(writer);
    }

    fn flush(held: *Held, writer: *Writer) WriteError!void {
        if (held.len == 0) return;
        const values = held.values[0..held.len];
        held.len = 0;
        if (!writer.dictionary.isShort()) return writer.putIndices(values);
        // Short values are moved together; each is written as a word, which the next overlaps.
        var run: [(dict_encoding.Builder.block + 1) * dict_encoding.Builder.short_width]u8 = undefined;
        const width = writer.dictionary.width;
        for (values, 0..) |value, i| std.mem.writeInt(u64, run[i * width ..][0..8], bits.loadBytes(value, 0, width), .little);
        try writer.putShort(run[0 .. values.len * width]);
    }
};

/// What the entries of a page are charged, and the most a page takes. It holds the writer's
/// settings, which the loops over a page's entries would otherwise load for each one.
const PageRoom = struct {
    bytes: usize,
    /// The least a present value is charged: a dictionary index takes up to four bytes.
    least: usize,

    fn init(writer: *const Writer) PageRoom {
        return .{ .bytes = writer.options.max_page_bytes, .least = if (writer.current.dict_enabled) 4 else 0 };
    }

    /// The bytes of an entry whose value takes `width`: the value, and up to six for its levels.
    inline fn charge(room: PageRoom, width: usize, present: bool) usize {
        return (if (present) @max(width, room.least) else width) +| 6;
    }
};

/// Where a page of a nested leaf ends: the entry after its last, the value slot or the byte
/// of the values there, the bytes the page may take, and the rows and nulls in it.
const Cut = struct {
    entry: usize,
    place: usize,
    cost: usize,
    rows: u64,
    nulls: usize,

    /// What a page without entries costs: the length prefixes of its two level sections.
    const empty_cost = 8;
};

/// The encoding of a leaf's pages that are not dictionary encoded, and whether its first
/// pages are.
const ColumnEncoding = struct { values: metadata.Encoding, dictionary: bool };

/// One page of a column, for the OffsetIndex and ColumnIndex.
const PageEntry = struct {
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

/// The state of a column chunk whose pages are being written.
pub const OpenChunk = struct {
    rows: u64 = 0,
    /// Level entries of its pages, or rows of a flat column.
    values: u64 = 0,
    /// Its pages with their headers, before compression.
    raw: u64 = 0,
    encodings: metadata.EncodingSet = .{},
    bounds: Bounds = .{},
    /// Its pages in file order, and the rows before the next one.
    pages: std.ArrayList(PageEntry) = .empty,
    page_first_row: u64 = 0,
    /// Whether its values are dictionary encoded: the type is eligible and the dictionary
    /// is within its bound.
    dict_enabled: bool = false,
    /// While `staging`, pages wait until the dictionary page can be written ahead of them.
    /// The offsets in `pages` count from the first of them until then.
    staging: bool = false,
    /// Whether the file has its dictionary page, and where its first data page is.
    has_dictionary: bool = false,
    data_offset: ?u64 = null,
    /// What `encodeAhead` has made of it before its row group began: whether that is
    /// anything, where the chunk begins in the file if that is known, the pages that wait,
    /// and the values of its dictionary as PLAIN bytes.
    ahead: bool = false,
    start: ?u64 = null,
    ahead_pages: std.ArrayList(u8) = .empty,
    ahead_values: std.ArrayList(u8) = .empty,
    ahead_count: usize = 0,

    pub fn deinit(chunk: *OpenChunk, allocator: std.mem.Allocator) void {
        chunk.bounds.deinit(allocator);
        chunk.pages.deinit(allocator);
        chunk.ahead_pages.deinit(allocator);
        chunk.ahead_values.deinit(allocator);
        chunk.* = undefined;
    }

    /// Empties the chunk and keeps its buffers.
    fn clear(chunk: *OpenChunk) void {
        chunk.bounds.reset();
        chunk.pages.clearRetainingCapacity();
        chunk.ahead_pages.clearRetainingCapacity();
        chunk.ahead_values.clearRetainingCapacity();
        chunk.* = .{ .bounds = chunk.bounds, .pages = chunk.pages, .ahead_pages = chunk.ahead_pages, .ahead_values = chunk.ahead_values };
    }
};

pub const Writer = struct {
    allocator: std.mem.Allocator,
    sink: *std.Io.Writer,
    fields: []const Field,
    schema: ?[]const metadata.SchemaNode = null,
    leaves: ?[]const metadata.Column = null,
    schema_arena: ?std.heap.ArenaAllocator = null,
    options: WriterOptions,
    position: u64 = 4,
    chunks: std.ArrayList(Chunk) = .empty,
    groups: std.ArrayList(Group) = .empty,
    payload: std.Io.Writer.Allocating,
    header: std.Io.Writer.Allocating,
    compressed: std.Io.Writer.Allocating,
    encoder: codec.Encoder,
    /// Definition levels of the page being written, when the batch carries none.
    levels: std.ArrayList(u16) = .empty,
    group_raw: u64 = 0,
    pending: batch_mod.ColumnChunk = .{},
    pending_bytes: usize = 0,
    /// PLAIN bytes of the pending run's present values, which is what the run
    /// can add to a dictionary.
    pending_plain: usize = 0,
    /// `ahead` holds inside `encodeAhead` alone.
    state: enum { ready, ahead, group, failed, finished } = .ready,
    group_rows: u64 = 0,
    column_start: u64 = 4,
    column: usize = 0,
    /// The chunk of the current column.
    current: OpenChunk = .{},
    /// Sort order of each leaf, owned by the writer.
    orders: []Order = &.{},
    /// How each leaf's values are encoded, owned by the writer.
    encodings: []ColumnEncoding = &.{},
    /// Bounds of the page being encoded.
    page: Bounds = .{},
    /// Whether values feed the bounds at all: statistics or a page index use
    /// them. Without either, the per-value work is skipped.
    tracks_bounds: bool = true,
    /// Pages of finished columns, in file order; a chunk names its range.
    pages: std.ArrayList(PageEntry) = .empty,
    /// Pages with an index entry, in `pages` or in an open chunk.
    indexed_pages: usize = 0,
    /// Bound bytes referenced by page entries and by chunk statistics.
    bound_bytes: std.ArrayList(u8) = .empty,
    /// Dictionary of the current chunk, and its pages that wait for it.
    dictionary: dict_encoding.Builder = .{},
    staged: std.Io.Writer.Allocating,
    /// Dictionary indices of the non-null values of the page being encoded.
    indices: std.ArrayList(u32) = .empty,
    /// PLAIN bytes of the page's present values, before a value encoding that
    /// is not PLAIN transforms them into the payload. `page_values` counts them.
    plain_values: std.Io.Writer.Allocating,
    page_values: usize = 0,
    /// The most bytes the values of the page being written may take: `max_page_bytes`, or
    /// more for a page that holds one long record.
    page_limit: usize = 0,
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
        if (!codec.isSupported(options.compression)) return error.UnsupportedCompression;
        if (options.compression_level) |level| {
            const range = codec.levelRange(options.compression) orelse return error.UnsupportedCompression;
            if (level < range.min or level > range.max) return error.InvalidSchema;
        }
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
            if (options.max_page_bytes < 14 + @max(4, fixedValueBytes(field) orelse 4)) return error.InvalidSchema;
        }
        for (options.sorting_columns) |sorting| if (sorting.column >= fields.len) return error.InvalidSchema;
        const encodings = try columnEncodings(allocator, fields, leaves, options);
        errdefer allocator.free(encodings);
        const orders = try allocator.alloc(Order, fields.len);
        errdefer allocator.free(orders);
        for (orders, fields) |*order, field| order.* = fieldOrder(field.physical_type);
        try sink.writeAll("PAR1");
        const encoder: codec.Encoder = .{ .codec = options.compression, .level = options.compression_level };
        return .{ .allocator = allocator, .sink = sink, .fields = fields, .options = options, .payload = .init(allocator), .header = .init(allocator), .compressed = .init(allocator), .staged = .init(allocator), .plain_values = .init(allocator), .encoder = encoder, .orders = orders, .encodings = encodings, .tracks_bounds = options.statistics or options.page_index };
    }

    pub fn deinit(writer: *Writer) void {
        writer.chunks.deinit(writer.allocator);
        writer.dictionary.deinit(writer.allocator);
        writer.indices.deinit(writer.allocator);
        writer.staged.deinit();
        writer.plain_values.deinit();
        writer.groups.deinit(writer.allocator);
        writer.pages.deinit(writer.allocator);
        writer.bound_bytes.deinit(writer.allocator);
        writer.page.deinit(writer.allocator);
        writer.current.deinit(writer.allocator);
        writer.allocator.free(writer.orders);
        writer.allocator.free(writer.encodings);
        writer.payload.deinit();
        writer.header.deinit();
        writer.compressed.deinit();
        writer.levels.deinit(writer.allocator);
        writer.encoder.deinit();
        writer.pending.deinit(writer.allocator);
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
        for (fields, leaves) |*field, leaf| field.* = .{ .name = leaf.path[leaf.path.len - 1], .physical_type = leaf.physical_type, .type_length = @intCast(@max(0, leaf.type_length)), .nullable = leaf.max_definition_level > 0 };
        // Leaf names can repeat under different parents; validate flat init
        // with unique temporary names, then retain the actual schema paths.
        const names = try arena.allocator().alloc(Field, leaves.len);
        for (names, fields, 0..) |*field, actual, i| {
            field.* = actual;
            field.name = try std.fmt.allocPrint(arena.allocator(), "{d}", .{i});
        }
        var writer = try open(allocator, sink, names, leaves, options);
        for (writer.orders, leaves) |*order, leaf| order.* = leafOrder(schema[leaf.node], leaf.physical_type);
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
        if (key.len +| text.len > writer.options.max_footer_bytes) return error.MetadataTooLarge;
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
        if (writer.groups.items.len >= writer.options.max_row_groups) return error.MetadataTooLarge;
        const needed = std.math.add(usize, writer.chunks.items.len, writer.fields.len) catch return error.MetadataTooLarge;
        const bytes = std.math.mul(usize, needed, @sizeOf(Chunk)) catch return error.MetadataTooLarge;
        if (bytes > writer.options.max_footer_bytes) return error.MetadataTooLarge;
        try writer.chunks.ensureTotalCapacityPrecise(writer.allocator, needed);
        try writer.groups.ensureTotalCapacityPrecise(writer.allocator, writer.groups.items.len + 1);
        writer.group_rows = rows;
        writer.group_raw = 0;
        writer.column = 0;
        writer.column_start = writer.position;
        writer.beginColumn();
        writer.state = .group;
    }

    /// Appends rows to the current column, splitting pages by rows and bytes.
    /// Validation before emission leaves the writer usable. Any error after
    /// emission starts leaves it failed; no footer may then be written.
    pub fn appendColumn(writer: *Writer, view: stream.ColumnView) WriteError!void {
        if (writer.state != .group) return error.InvalidState;
        _ = try writer.columnPages(view, false);
    }

    /// `appendColumn`, or with `whole` only the pages that a limit ends whatever rows follow.
    /// Returns the rows of the pages.
    fn columnPages(writer: *Writer, view: stream.ColumnView, whole: bool) WriteError!usize {
        const batch = view.batch;
        const field = writer.fields[writer.column];
        if (writer.leaves) |leaves| {
            if (leaves[writer.column].max_repetition_level != 0 or leaves[writer.column].max_definition_level != batch.max_definition_level) return error.UnsupportedNesting;
        }
        if (batch.max_repetition_level != 0 or batch.max_definition_level > 1) return error.UnsupportedNesting;
        if (batch.layout != .spaced or batch.physical_type != field.physical_type or view.offset > batch.value_count or view.len > batch.value_count - view.offset) return error.InvalidBatch;
        if (field.physical_type == .fixed_len_byte_array and field.type_length != batch.type_length) return error.InvalidBatch;
        if (view.len > writer.group_rows - writer.current.rows) return error.RowCountMismatch;
        if (!holdsCounts(batch)) return error.InvalidBatch;
        if (!field.nullable and view.nullCount() != 0) return error.InvalidBatch;
        if (field.utf8) for (0..view.len) |i| {
            if (!view.isNull(i) and !utf8.isValid(view.byteArray(i))) return error.InvalidBatch;
        };
        errdefer writer.state = .failed;
        if (writer.options.coalesce_pages) {
            try writer.appendBuffered(view, field);
            writer.current.values += view.len;
            return view.len;
        }
        var start: usize = 0;
        while (start < view.len) {
            if (whole and writer.fitsPage(view.len - start, flatBytes(view, start))) break;
            var count = @min(view.len - start, writer.options.max_page_rows);
            // One byte per optional definition is a conservative encoding bound.
            var bytes: usize = if (field.nullable) 9 else 0;
            // A dictionary index takes up to four bytes, more than a narrow PLAIN value.
            const index_minimum: usize = if (writer.current.dict_enabled) 4 else 0;
            var accepted: usize = 0;
            if (fixedValueBytes(field) != null and view.nullCount() == 0) {
                // Every value has one size, so the budget gives the count directly.
                const each = @max(fixedValueBytes(field).?, index_minimum) + @intFromBool(field.nullable);
                accepted = if (each == 0) count else @min(count, (writer.options.max_page_bytes -| bytes) / each);
                bytes += accepted * each;
            } else if (field.physical_type == .byte_array and !view.batch.dictionary and view.nullCount() == 0) {
                // Each value costs its length, its four-byte prefix, and the one
                // nullable byte, so the offsets give the cost of any run of values.
                const each: usize = 4 + @as(usize, @intFromBool(field.nullable));
                const offsets = view.batch.byteArrayOffsets()[view.offset..][0 .. view.len + 1];
                const first = offsets[start];
                var low: usize = 0;
                var high: usize = count;
                while (low < high) {
                    const middle = (low + high + 1) / 2;
                    const cost = bytes + middle * each + (offsets[start + middle] - first);
                    if (cost <= writer.options.max_page_bytes) low = middle else high = middle - 1;
                }
                accepted = low;
                bytes += accepted * each + (offsets[start + accepted] - first);
            } else for (0..count) |i| {
                const row = start + i;
                const value_bytes: usize = if (view.isNull(row)) 0 else switch (field.physical_type) {
                    .byte_array => std.math.add(usize, view.byteArray(row).len, 4) catch return error.PageTooLarge,
                    else => fixedValueBytes(field) orelse return error.UnsupportedType,
                };
                const next_bytes = std.math.add(usize, bytes, @max(value_bytes, index_minimum) + @intFromBool(field.nullable)) catch return error.PageTooLarge;
                if (next_bytes > writer.options.max_page_bytes) break;
                bytes = next_bytes;
                accepted += 1;
            }
            count = accepted;
            if (count == 0) return error.PageTooLarge;
            if (whole and start + count == view.len and count < writer.options.max_page_rows) break;
            try writer.writePage(.{ .batch = batch, .offset = view.offset + start, .len = count }, field, bytes);
            start += count;
            writer.current.rows += count;
        }
        writer.current.values += start;
        return start;
    }

    /// Appends complete root records of the current leaf. A batch must be spaced
    /// and carry the schema's levels. A page of a repeated leaf holds whole records when
    /// `page_index` is set or the pages are version 2, and a record that is larger than
    /// the page limits has a page of its own. Otherwise the limits may split a record.
    pub fn appendLeaf(writer: *Writer, batch: *const batch_mod.ColumnChunk) WriteError!void {
        if (writer.state != .group) return error.InvalidState;
        const leaves = writer.leaves orelse return error.InvalidSchema;
        const leaf = leaves[writer.column];
        if (batch.layout != .spaced or batch.physical_type != leaf.physical_type or batch.max_definition_level != leaf.max_definition_level or batch.max_repetition_level != leaf.max_repetition_level or batch.element_definition_level != leaf.element_definition_level) return error.InvalidBatch;
        if (batch.physical_type == .fixed_len_byte_array and batch.type_length != leaf.type_length) return error.InvalidBatch;
        if (batch.rowCount() > writer.group_rows - writer.current.rows) return error.RowCountMismatch;
        if (batch.len == 0) return;
        if (!holdsCounts(batch) or batch.row_count != (if (leaf.max_repetition_level > 0) level_bits.countZero(batch.rep_levels.items) else batch.len)) return error.InvalidBatch;
        if (leaf.max_repetition_level > 0 and !batch_mod.levelsFormLists(leaf.list_definition_levels, batch.rep_levels.items, batch.def_levels.items, null)) return error.InvalidBatch;
        const node = writer.schema.?[leaf.node];
        if (holdsUtf8(node)) {
            if (batch.physical_type != .byte_array) return error.InvalidSchema;
            // ASCII bytes are valid UTF-8, so a scan of all the bytes usually settles the check.
            if (!bits.isAscii(batch.byteArrayData())) for (0..batch.value_count) |i| {
                if (!batch.isNull(i) and !utf8.isValid(batch.byteArray(i))) return error.InvalidBatch;
            };
        }
        errdefer writer.state = .failed;
        // Byte-array widths are read per entry; every other type has one width.
        const fixed_width: usize = batch.physical_type.fixedWidth(batch.type_length) orelse switch (batch.physical_type) {
            .boolean => 1,
            .byte_array => 0,
            else => return error.UnsupportedType,
        };
        var entry: usize = 0;
        var slot: usize = 0;
        while (entry < batch.len) {
            const first = entry;
            const first_slot = slot;
            const use_dictionary = writer.current.dict_enabled;
            const field = writer.fields[writer.column];
            const encoding = writer.encodings[writer.column].values;
            const staged = !use_dictionary and encoding != .plain;
            writer.indices.clearRetainingCapacity();
            writer.plain_values.clearRetainingCapacity();
            writer.page_values = 0;
            const computed_levels = batch.definitionLevels() == null and leaf.max_definition_level > 0;
            if (computed_levels) {
                writer.levels.clearRetainingCapacity();
                try writer.levels.ensureTotalCapacityPrecise(writer.allocator, @min(writer.options.max_page_rows, batch.len - first));
            }
            var cut = try writer.cutSlots(batch, leaf, fixed_width, first, first_slot, batch.len, true);
            if (writer.recordAt(leaf, batch.rep_levels.items, first, cut.entry)) |end| {
                cut = try writer.cutSlots(batch, leaf, fixed_width, first, first_slot, end, false);
            }
            if (cut.entry == first) return error.PageTooLarge;
            entry = cut.entry;
            slot = cut.place;
            const cost = cut.cost;
            const page_rows = cut.rows;
            const page_nulls = cut.nulls;
            writer.page_limit = @max(writer.options.max_page_bytes, cost);
            try writer.payload.ensureTotalCapacityPrecise(cost);
            writer.payload.clearRetainingCapacity();
            try writer.header.ensureTotalCapacityPrecise(128);
            if (staged) try writer.plain_values.ensureUnusedCapacity(cost);
            const out = if (staged) &writer.plain_values.writer else &writer.payload.writer;
            const prefixed = writer.options.page_version == .v1;
            var sections: Levels = .{};
            if (leaf.max_repetition_level > 0) sections.repetition = try writeLevels(&writer.payload, batch.rep_levels.items[first..entry], leaf.max_repetition_level, prefixed);
            if (leaf.max_definition_level > 0) {
                const def_levels: []const u16 = if (batch.definitionLevels()) |levels| levels[first..entry] else writer.levels.items;
                sections.definition = try writeLevels(&writer.payload, def_levels, leaf.max_definition_level, prefixed);
            }
            var current_slot = first_slot;
            var held: Held = .{};
            var boolean_byte: u8 = 0;
            var boolean_count: u4 = 0;
            const short = use_dictionary and writer.dictionary.isShort();
            const bulk = (!use_dictionary or short) and page_nulls == 0 and field.physical_type != .boolean and fixedValueBytes(field) != null;
            if (bulk) {
                // Every entry holds a value, so the PLAIN values are one run of value slots.
                const width = fixedValueBytes(field).?;
                const count = entry - first;
                const values = batch.valueBytes()[first_slot * width ..][0 .. count * width];
                if (short) {
                    try writer.putShort(values);
                } else {
                    try writer.observeRun(batch.physical_type, writer.orders[writer.column], width, values);
                    try out.writeAll(values);
                }
                writer.page_values = count;
                current_slot = first_slot + count;
            } else for (first..entry) |i| {
                const definition: u16 = if (batch.definitionLevels()) |levels| levels[i] else if (leaf.max_definition_level == 0) 0 else @intFromBool(!batch.isNull(current_slot));
                if (definition < leaf.max_definition_level) writer.page.nulls += 1;
                if (definition == leaf.max_definition_level) switch (batch.physical_type) {
                    .boolean => {
                        if (batch.boolean(current_slot)) boolean_byte |= @as(u8, 1) << @intCast(boolean_count);
                        writer.page.addKey(@intFromBool(batch.boolean(current_slot)));
                        boolean_count += 1;
                        if (boolean_count == 8) {
                            try out.writeByte(boolean_byte);
                            boolean_byte = 0;
                            boolean_count = 0;
                        }
                    },
                    .byte_array => {
                        const bytes = batch.byteArray(current_slot);
                        const order = writer.orders[writer.column];
                        if (use_dictionary) {
                            try held.add(writer, bytes);
                        } else {
                            try out.writeInt(u32, @intCast(bytes.len), .little);
                            try out.writeAll(bytes);
                            try writer.observe(.byte_array, order, bytes);
                        }
                    },
                    else => {
                        const width = batch.physical_type.fixedWidth(batch.type_length).?;
                        const bytes = batch.valueBytes()[current_slot * width ..][0..width];
                        if (use_dictionary) {
                            try held.add(writer, bytes);
                        } else try writer.putFixed(out, batch.physical_type, writer.orders[writer.column], bytes);
                    },
                };
                current_slot += @intFromBool(definition >= leaf.element_definition_level);
                writer.page_values += @intFromBool(definition == leaf.max_definition_level);
            }
            if (boolean_count != 0) try out.writeByte(boolean_byte);
            try held.flush(writer);
            const used = writer.indices.items.len > 0;
            if (used) try dict_encoding.encodeIndices(out, writer.indices.items, writer.dictionary.len());
            if (staged) try writer.encodeValues(field);
            try writer.emitPage(entry - first, page_rows, if (used) .rle_dictionary else if (staged) encoding else .plain, sections);
            try writer.afterDataPage(used);
        }
        if (slot != batch.value_count) return error.InvalidBatch;
        writer.current.rows += batch.rowCount();
        writer.current.values += batch.len;
    }

    /// Appends the entries of the current leaf as the record writer buffers a
    /// nested leaf (`batch.LeafEntries`): every entry's levels, and the PLAIN
    /// bytes of the present values with no slot for a null or an empty list.
    /// Pages are cut and written as `appendLeaf` cuts and writes the same
    /// entries held in a `ColumnChunk`, so the file's bytes are the same. A page
    /// that is not dictionary encoded takes its values as one run of the PLAIN
    /// bytes. The leaf must be nested and not BOOLEAN.
    pub fn appendEntries(writer: *Writer, entries: *const batch_mod.LeafEntries) WriteError!void {
        if (writer.state != .group) return error.InvalidState;
        const front = try writer.entryPages(entries, false);
        if (front.plain == entries.plain.items.len and front.values == entries.values) return;
        writer.state = .failed;
        return error.InvalidBatch;
    }

    /// `appendEntries`, or with `whole` only the pages that a limit ends whatever entries
    /// follow. Returns the entries of the pages.
    fn entryPages(writer: *Writer, entries: *const batch_mod.LeafEntries, whole: bool) WriteError!batch_mod.LeafEntries.Front {
        const leaves = writer.leaves orelse return error.InvalidSchema;
        const leaf = leaves[writer.column];
        if (leaf.physical_type == .boolean or (leaf.max_definition_level <= 1 and leaf.max_repetition_level == 0)) return error.InvalidBatch;
        if (entries.row_count > writer.group_rows - writer.current.rows) return error.RowCountMismatch;
        if (entries.len == 0) return .{};
        if (entries.def_levels.items.len != entries.len) return error.InvalidBatch;
        if (leaf.max_repetition_level > 0) {
            const levels = entries.rep_levels.items;
            // Entries begin with a record, unless a page made ahead of them ended inside it.
            if (levels.len != entries.len or (levels[0] != 0 and !writer.current.ahead)) return error.InvalidBatch;
        }
        errdefer writer.state = .failed;
        // A byte array's width is its length prefix plus its bytes; every other type has one width.
        const fixed_width: usize = leaf.physical_type.fixedWidth(std.math.cast(usize, leaf.type_length) orelse return error.InvalidSchema) orelse 0;
        const plain = entries.plain.items;
        const def_levels = entries.def_levels.items;
        const rep_levels = entries.rep_levels.items;
        var entry: usize = 0;
        // Byte offset in `plain` of the next present value, and the values and rows before it.
        var at: usize = 0;
        var values: usize = 0;
        var rows: usize = 0;
        while (entry < entries.len) {
            if (whole and writer.fitsPage(entries.len - entry, plain.len - at)) break;
            const first = entry;
            const first_at = at;
            const first_value = values;
            const use_dictionary = writer.current.dict_enabled;
            const field = writer.fields[writer.column];
            const encoding = writer.encodings[writer.column].values;
            const staged = !use_dictionary and encoding != .plain;
            writer.indices.clearRetainingCapacity();
            writer.plain_values.clearRetainingCapacity();
            writer.page_values = 0;
            var cut = try writer.cutAtRows(entries, leaf, fixed_width, first, first_at) orelse try writer.cutEntries(entries, leaf, fixed_width, first, first_at, entries.len, true);
            if (writer.recordAt(leaf, rep_levels, first, cut.entry)) |end| {
                cut = try writer.cutEntries(entries, leaf, fixed_width, first, first_at, end, false);
            }
            if (cut.entry == first) return error.PageTooLarge;
            if (whole and cut.entry == entries.len and cut.entry - first < writer.options.max_page_rows) break;
            entry = cut.entry;
            at = cut.place;
            const cost = cut.cost;
            const page_rows = cut.rows;
            const page_nulls = cut.nulls;
            values += entry - first - page_nulls;
            writer.page_limit = @max(writer.options.max_page_bytes, cost);
            try writer.payload.ensureTotalCapacityPrecise(cost);
            writer.payload.clearRetainingCapacity();
            try writer.header.ensureTotalCapacityPrecise(128);
            if (staged) try writer.plain_values.ensureUnusedCapacity(cost);
            const out = if (staged) &writer.plain_values.writer else &writer.payload.writer;
            const prefixed = writer.options.page_version == .v1;
            var sections: Levels = .{};
            if (leaf.max_repetition_level > 0) sections.repetition = try writeLevels(&writer.payload, rep_levels[first..entry], leaf.max_repetition_level, prefixed);
            sections.definition = try writeLevels(&writer.payload, def_levels[first..entry], leaf.max_definition_level, prefixed);
            writer.page.nulls += page_nulls;
            const run = plain[first_at..at];
            const order = writer.orders[writer.column];
            if (use_dictionary and writer.dictionary.isShort()) {
                try writer.putShort(run);
            } else if (use_dictionary or order != .none) {
                var held: Held = .{};
                var k: usize = 0;
                while (k < run.len) {
                    const start = if (fixed_width != 0) k else k + 4;
                    const len = if (fixed_width != 0) fixed_width else std.mem.readInt(u32, run[k..][0..4], .little);
                    const bytes = run[start..][0..len];
                    if (use_dictionary) {
                        try held.add(writer, bytes);
                    } else try writer.observe(field.physical_type, order, bytes);
                    k = start + len;
                }
                try held.flush(writer);
            }
            // An uncompressed PLAIN page is written as its levels and then the run
            // where it lies; any other page takes the run into its payload.
            const tail = !use_dictionary and !staged and writer.options.compression == .uncompressed and !writer.current.staging;
            if (!use_dictionary and !tail) try out.writeAll(run);
            writer.page_values = values - first_value;
            const used = writer.indices.items.len > 0;
            if (used) try dict_encoding.encodeIndices(out, writer.indices.items, writer.dictionary.len());
            if (staged) try writer.encodeValues(field);
            try writer.emitPageTail(entry - first, page_rows, if (used) .rle_dictionary else if (staged) encoding else .plain, sections, if (tail) run else &.{});
            try writer.afterDataPage(used);
            rows += @intCast(page_rows);
        }
        writer.current.rows += rows;
        writer.current.values += entry;
        return .{ .len = entry, .rows = rows, .values = values, .plain = at };
    }

    /// Whether a page surely holds `entries` more entries with `bytes` bytes of values, and
    /// could hold another one. An entry is charged at most six bytes besides its value, or
    /// ten when a dictionary index takes the value's place.
    fn fitsPage(writer: *const Writer, entries: usize, bytes: usize) bool {
        return entries < writer.options.max_page_rows and bytes +| entries *| 10 +| 9 <= writer.options.max_page_bytes;
    }

    /// The buffered rows of a leaf that `encodeAhead` takes pages from.
    pub const Rows = union(enum) { flat: *batch_mod.ColumnChunk, entries: *batch_mod.LeafEntries };

    /// `encodeAhead` goes on with a chunk when this many entries wait for each value in its
    /// dictionary, since the table of those values is built again first.
    const ahead_share = 16;

    /// Encodes the pages that `rows` fill, and removes the rows of those pages. They are the
    /// next rows of leaf `column` in a row group that has not begun. A page that no limit has
    /// ended stays in `rows`, so the pages are those that all rows of the group at once would
    /// give. `chunk` keeps them until `resumeChunk`, but for those of the first column: its
    /// place in the file is known, so they are written once no dictionary holds them back.
    pub fn encodeAhead(writer: *Writer, column: usize, chunk: *OpenChunk, rows: Rows) WriteError!void {
        if (writer.state != .ready) return error.InvalidState;
        const waiting, const bytes = switch (rows) {
            .flat => |batch| .{ batch.len, flatBytes(.{ .batch = batch, .offset = 0, .len = batch.len }, 0) },
            .entries => |entries| .{ entries.len, entries.plain.items.len },
        };
        if (writer.fitsPage(waiting, bytes) or (chunk.dict_enabled and waiting / ahead_share < chunk.ahead_count)) return;
        std.mem.swap(OpenChunk, &writer.current, chunk);
        defer std.mem.swap(OpenChunk, &writer.current, chunk);
        writer.column = column;
        writer.group_rows = std.math.maxInt(i64);
        writer.group_raw = 0;
        writer.state = .ahead;
        errdefer writer.state = .failed;
        const current = &writer.current;
        if (!current.ahead) {
            writer.beginColumn();
            current.ahead = true;
            if (column == 0) current.start = writer.position else current.staging = true;
        } else if (current.dict_enabled) try writer.restoreDictionary();
        const adds = current.dict_enabled;
        switch (rows) {
            .flat => |batch| batch.dropRows(try writer.columnPages(.{ .batch = batch, .offset = 0, .len = batch.len }, true)),
            .entries => |entries| entries.drop(try writer.entryPages(entries, true), writer.fields[column].physical_type == .byte_array),
        }
        if (adds and current.staging) {
            try current.ahead_values.appendSlice(writer.allocator, writer.dictionary.plain.items[current.ahead_values.items.len..]);
            current.ahead_count = writer.dictionary.len();
        }
        writer.state = .ready;
    }

    /// Goes on with the current column where `encodeAhead` left it: `chunk` becomes its chunk,
    /// until `returnChunk`.
    pub fn resumeChunk(writer: *Writer, chunk: *OpenChunk) WriteError!void {
        if (writer.state != .group) return error.InvalidState;
        errdefer writer.state = .failed;
        std.mem.swap(OpenChunk, &writer.current, chunk);
        if (writer.current.start) |start| writer.column_start = start;
        if (!writer.current.staging) return;
        try writer.restoreDictionary();
        // Without a dictionary to add to, nothing holds the pages back.
        if (!writer.current.dict_enabled) try writer.flushStaged();
    }

    /// Hands the memory that `resumeChunk` took back to `chunk`, after `endColumn`.
    pub fn returnChunk(writer: *Writer, chunk: *OpenChunk) void {
        std.mem.swap(OpenChunk, &writer.current, chunk);
        if (writer.state == .group) writer.beginColumn();
    }

    /// Fills the dictionary with the values that the current chunk had ahead of its group.
    fn restoreDictionary(writer: *Writer) WriteError!void {
        writer.resetDictionary();
        try writer.dictionary.restore(writer.allocator, writer.current.ahead_values.items, writer.current.ahead_count);
    }

    /// The entries of one page of `batch`, from entry `first` and value slot `slot`: as many
    /// as the page limits allow, and none from `stop` on. Without `limited` they end at
    /// `stop`, and only a value that is larger than a page is refused.
    fn cutSlots(writer: *Writer, batch: *const batch_mod.ColumnChunk, leaf: metadata.Column, fixed_width: usize, first: usize, slot: usize, stop: usize, comptime limited: bool) WriteError!Cut {
        const computed_levels = batch.definitionLevels() == null and leaf.max_definition_level > 0;
        const last = if (limited) @min(stop, first +| writer.options.max_page_rows) else stop;
        const room: PageRoom = .init(writer);
        var entry = first;
        var place = slot;
        var cost: usize = Cut.empty_cost;
        var rows: u64 = 0;
        var nulls: usize = 0;
        while (entry < last) {
            const definition: u16 = if (batch.definitionLevels()) |levels| levels[entry] else if (leaf.max_definition_level == 0) 0 else @intFromBool(!batch.isNull(place));
            if (definition > leaf.max_definition_level or (leaf.max_repetition_level > 0 and batch.rep_levels.items[entry] > leaf.max_repetition_level)) return error.InvalidBatch;
            const has_slot = definition >= leaf.element_definition_level;
            const present = definition == leaf.max_definition_level;
            if (has_slot and place >= batch.value_count) return error.InvalidBatch;
            const width: usize = if (!present) 0 else if (batch.physical_type == .byte_array) batch.byteArray(place).len + 4 else fixed_width;
            const charged = room.charge(width, present);
            if (limited and charged > room.bytes - cost) break;
            if (!limited and charged > room.bytes - Cut.empty_cost) return error.PageTooLarge;
            cost = std.math.add(usize, cost, charged) catch return error.PageTooLarge;
            place += @intFromBool(has_slot);
            if (computed_levels) writer.levels.appendAssumeCapacity(definition);
            rows += @intFromBool(leaf.max_repetition_level == 0 or batch.rep_levels.items[entry] == 0);
            nulls += @intFromBool(!present);
            entry += 1;
        }
        return .{ .entry = entry, .place = place, .cost = cost, .rows = rows, .nulls = nulls };
    }

    /// The page from entry `first` on when `max_page_rows` ends it, or null when its bytes may
    /// reach `max_page_bytes` first, which `cutEntries` finds out entry by entry. Both give the
    /// same page.
    fn cutAtRows(writer: *const Writer, entries: *const batch_mod.LeafEntries, leaf: metadata.Column, fixed_width: usize, first: usize, at: usize) WriteError!?Cut {
        const last = @min(entries.len, first +| writer.options.max_page_rows);
        const count = last - first;
        const definitions = entries.def_levels.items[first..last];
        const present = level_bits.countAtLeast(definitions, leaf.max_definition_level);
        if (level_bits.countAtLeast(definitions, leaf.max_definition_level + 1) != 0) return error.InvalidBatch;
        var rows = count;
        if (leaf.max_repetition_level > 0) {
            const repetitions = entries.rep_levels.items[first..last];
            if (level_bits.countAtLeast(repetitions, leaf.max_repetition_level + 1) != 0) return error.InvalidBatch;
            rows = level_bits.countZero(repetitions);
        }
        const room: PageRoom = .init(writer);
        const plain = entries.plain.items;
        var place = at;
        var values: usize = 0;
        if (fixed_width != 0) {
            if (present > (plain.len - at) / fixed_width) return error.InvalidBatch;
            place += present * fixed_width;
            values = present *| @max(fixed_width, room.least);
        } else {
            for (0..present) |_| {
                if (plain.len - place < 4) return error.InvalidBatch;
                const width = @as(usize, std.mem.readInt(u32, plain[place..][0..4], .little)) + 4;
                if (width > plain.len - place) return error.InvalidBatch;
                place += width;
            }
            values = place - at;
        }
        const cost = Cut.empty_cost +| count *| 6 +| values;
        if (cost > room.bytes) return null;
        return .{ .entry = last, .place = place, .cost = cost, .rows = rows, .nulls = count - present };
    }

    /// `cutSlots` for the entries of a nested leaf, whose next value is at byte `at` of the
    /// PLAIN bytes.
    fn cutEntries(writer: *const Writer, entries: *const batch_mod.LeafEntries, leaf: metadata.Column, fixed_width: usize, first: usize, at: usize, stop: usize, comptime limited: bool) WriteError!Cut {
        const plain = entries.plain.items;
        const def_levels = entries.def_levels.items;
        const rep_levels = entries.rep_levels.items;
        const last = if (limited) @min(stop, first +| writer.options.max_page_rows) else stop;
        const room: PageRoom = .init(writer);
        var entry = first;
        var place = at;
        var cost: usize = Cut.empty_cost;
        var rows: u64 = 0;
        var nulls: usize = 0;
        while (entry < last) {
            const definition = def_levels[entry];
            if (definition > leaf.max_definition_level or (leaf.max_repetition_level > 0 and rep_levels[entry] > leaf.max_repetition_level)) return error.InvalidBatch;
            const present = definition == leaf.max_definition_level;
            var width: usize = 0;
            if (present) {
                width = fixed_width;
                if (width == 0) {
                    if (plain.len - place < 4) return error.InvalidBatch;
                    width = @as(usize, std.mem.readInt(u32, plain[place..][0..4], .little)) + 4;
                }
                if (width > plain.len - place) return error.InvalidBatch;
            }
            const charged = room.charge(width, present);
            if (limited and charged > room.bytes - cost) break;
            if (!limited and charged > room.bytes - Cut.empty_cost) return error.PageTooLarge;
            cost = std.math.add(usize, cost, charged) catch return error.PageTooLarge;
            place += width;
            rows += @intFromBool(leaf.max_repetition_level == 0 or rep_levels[entry] == 0);
            nulls += @intFromBool(!present);
            entry += 1;
        }
        return .{ .entry = entry, .place = place, .cost = cost, .rows = rows, .nulls = nulls };
    }

    /// The entry at which a page of a repeated leaf that starts at `first` ends when the
    /// page limits end it at `entry`, inside a record: the start of that record, or the end
    /// of a record that is the page's only one. Null when the page may end at `entry`.
    fn recordAt(writer: *const Writer, leaf: metadata.Column, rep_levels: []const u16, first: usize, entry: usize) ?usize {
        if (leaf.max_repetition_level == 0 or !writer.wholeRecords()) return null;
        if (entry == first or entry == rep_levels.len or rep_levels[entry] == 0) return null;
        if (std.mem.lastIndexOfScalar(u16, rep_levels[first + 1 .. entry], 0)) |start| return first + 1 + start;
        return if (std.mem.indexOfScalarPos(u16, rep_levels, entry, 0)) |end| end else rep_levels.len;
    }

    /// Whether a page of a repeated leaf holds whole records. An OffsetIndex gives the row
    /// that a page starts with, and a version 2 page counts the rows it holds.
    fn wholeRecords(writer: *const Writer) bool {
        return writer.options.page_index or writer.options.page_version == .v2;
    }

    /// Ends the current column; ending the last column commits its row group.
    pub fn endColumn(writer: *Writer) WriteError!void {
        if (writer.state != .group) return error.InvalidState;
        if (writer.current.rows != writer.group_rows) return error.RowCountMismatch;
        errdefer writer.state = .failed;
        try writer.flushPending(writer.fields[writer.column]);
        if (writer.current.staging) try writer.flushStaged();
        const stats: ?ChunkStats = if (writer.options.statistics) try writer.chunkStats() else null;
        const first_page = writer.pages.items.len;
        try writer.pages.appendSlice(writer.allocator, writer.current.pages.items);
        writer.chunks.appendAssumeCapacity(.{
            .offset = writer.column_start,
            .data_offset = writer.current.data_offset orelse writer.column_start,
            .dictionary_offset = if (writer.current.has_dictionary) writer.column_start else null,
            .encodings = writer.current.encodings,
            .size = writer.position - writer.column_start,
            .raw_size = writer.current.raw,
            .values = writer.current.values,
            .stats = stats,
            .first_page = first_page,
            .page_count = writer.current.pages.items.len,
        });
        writer.group_raw += writer.current.raw;
        writer.current.clear();
        writer.column += 1;
        writer.column_start = writer.position;
        if (writer.column == writer.fields.len) {
            writer.groups.appendAssumeCapacity(.{ .rows = writer.group_rows, .bytes = writer.group_raw });
            writer.state = .ready;
        } else writer.beginColumn();
    }

    /// Starts the chunk of the current column, with an empty dictionary.
    fn beginColumn(writer: *Writer) void {
        writer.current.clear();
        writer.current.dict_enabled = writer.encodings[writer.column].dictionary;
        writer.current.staging = writer.current.dict_enabled;
        writer.current.encodings.add(.plain);
        writer.current.encodings.add(.rle);
        writer.staged.clearRetainingCapacity();
        writer.resetDictionary();
    }

    /// Empties the dictionary for the values of the current column.
    fn resetDictionary(writer: *Writer) void {
        const field = writer.fields[writer.column];
        const width: usize = switch (field.physical_type) {
            .int32, .float => 4,
            .int64, .double => 8,
            .fixed_len_byte_array => field.type_length,
            else => 0,
        };
        writer.dictionary.reset(field.physical_type == .byte_array, width);
    }

    fn appendBuffered(writer: *Writer, view: stream.ColumnView, field: Field) WriteError!void {
        const pending = &writer.pending;
        const allocator = writer.allocator;
        const width: usize = field.physical_type.fixedWidth(field.type_length) orelse switch (field.physical_type) {
            .boolean => 1,
            .byte_array => 0,
            else => return error.UnsupportedType,
        };
        for (0..view.len) |i| {
            const absent = view.isNull(i);
            const length: usize = if (field.physical_type == .byte_array) (if (absent) 4 else view.byteArray(i).len + 4) else width;
            const cost = length + @intFromBool(field.nullable);
            const initial: usize = if (field.nullable) 9 else 0;
            if (cost > writer.options.max_page_bytes -| initial) return error.PageTooLarge;
            // The PLAIN bytes of a run's present values bound what the run adds to the
            // dictionary, so a run is cut before those bytes would pass the room left.
            const plain: usize = if (absent) 0 else length;
            const dictionary_room: usize = if (writer.current.dict_enabled) writer.options.max_dictionary_page_bytes -| writer.dictionary.bytes() else std.math.maxInt(usize);
            if (pending.len == writer.options.max_page_rows or (pending.len != 0 and (cost > writer.options.max_page_bytes - writer.pending_bytes or writer.pending_plain + plain > dictionary_room))) try writer.flushPending(field);
            if (pending.len == 0) {
                pending.physical_type = field.physical_type;
                pending.type_length = field.type_length;
                pending.max_definition_level = @intFromBool(field.nullable);
                writer.pending_bytes = initial;
                if (field.physical_type == .byte_array) try pending.offsets.append(allocator, 0);
            }
            const index = pending.len;
            if (index % 8 == 0) try pending.validity_bits.append(allocator, 0);
            bits.set(pending.validity_bits.items, index, !absent);
            if (field.physical_type == .byte_array) {
                if (!absent) try pending.bytes.appendSlice(allocator, view.byteArray(i));
                try pending.offsets.append(allocator, @intCast(pending.bytes.items.len));
            } else if (field.physical_type == .boolean) {
                if (index % 8 == 0) try pending.value_bytes.append(allocator, 0);
                bits.set(pending.value_bytes.items, index, !absent and view.boolean(i));
            } else {
                const bytes = view.batch.valueBytes()[(view.offset + i) * width ..][0..width];
                try pending.value_bytes.appendSlice(allocator, bytes);
            }
            pending.len += 1;
            pending.value_count += 1;
            pending.row_count += 1;
            pending.null_slots += @intFromBool(absent);
            pending.null_entries = pending.null_slots;
            writer.pending_bytes += cost;
            writer.pending_plain += plain;
            writer.current.rows += 1;
        }
    }

    fn flushPending(writer: *Writer, field: Field) WriteError!void {
        const pending = &writer.pending;
        if (pending.len == 0) return;
        try writer.writePage(.{ .batch = pending, .offset = 0, .len = pending.len }, field, writer.pending_bytes);
        pending.len = 0;
        pending.value_count = 0;
        pending.row_count = 0;
        pending.null_slots = 0;
        pending.null_entries = 0;
        pending.validity_bits.clearRetainingCapacity();
        pending.value_bytes.clearRetainingCapacity();
        pending.bytes.clearRetainingCapacity();
        pending.offsets.clearRetainingCapacity();
        writer.pending_bytes = 0;
        writer.pending_plain = 0;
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
        group_bytes = std.math.add(usize, group_bytes, std.math.mul(usize, writer.options.sorting_columns.len, 16) catch return error.MetadataTooLarge) catch return error.MetadataTooLarge;
        const groups_bytes = std.math.mul(usize, group_bytes, writer.groups.items.len) catch return error.MetadataTooLarge;
        const footer_capacity = std.math.add(usize, schema_bytes, groups_bytes) catch return error.MetadataTooLarge;
        if (footer_capacity > writer.options.max_footer_bytes) return error.MetadataTooLarge;
        try writer.header.ensureTotalCapacityPrecise(footer_capacity);
        writer.header.clearRetainingCapacity();
        var compact: Compact = .{ .out = &writer.header.writer };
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
        for (writer.groups.items) |group| rows = std.math.add(u64, rows, group.rows) catch return error.MetadataTooLarge;
        if (rows > std.math.maxInt(i64)) return error.MetadataTooLarge;
        try compact.long(3, @intCast(rows));
        try compact.field(4, 9);
        try compact.list(writer.groups.items.len, 12);
        for (writer.groups.items, 0..) |group, g| {
            try compact.field(1, 9);
            try compact.list(writer.fields.len, 12);
            for (writer.fields, writer.chunks.items[g * writer.fields.len ..][0..writer.fields.len], 0..) |field, chunk, column| {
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
                try compact.integer(4, compat.enumToInt(writer.options.compression));
                try compact.long(5, @intCast(chunk.values));
                try compact.long(6, @intCast(chunk.raw_size));
                try compact.long(7, @intCast(chunk.size));
                try compact.long(9, @intCast(chunk.data_offset));
                if (chunk.dictionary_offset) |offset| try compact.long(11, @intCast(offset));
                if (chunk.stats) |stats| {
                    try compact.field(12, 12);
                    try writer.writeStatistics(&compact, stats, writer.orders[column]);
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
            if (writer.options.sorting_columns.len > 0) {
                try compact.field(4, 9);
                try compact.list(writer.options.sorting_columns.len, 12);
                for (writer.options.sorting_columns) |sorting| {
                    try compact.integer(1, @intCast(sorting.column));
                    try compact.field(2, if (sorting.descending) 1 else 2);
                    try compact.field(3, if (sorting.nulls_first) 1 else 2);
                    try compact.stop();
                }
            }
            try compact.stop();
            if (writer.header.written().len > writer.options.max_footer_bytes) return error.MetadataTooLarge;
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
        if (writer.options.statistics and writer.ordersDefined()) {
            // A union with one member: IEEE_754_TOTAL_ORDER (2) for floats, and
            // TYPE_ORDER (1) for every other leaf. Each member is an empty struct.
            try compact.field(7, 9);
            try compact.list(writer.orders.len, 12);
            for (writer.orders) |order| {
                try compact.field(if (order == .ieee) 2 else 1, 12);
                try compact.stop();
                try compact.stop();
            }
        }
        try compact.stop();
        const footer = writer.header.written();
        if (footer.len > writer.options.max_footer_bytes or footer.len > std.math.maxInt(u32)) return error.MetadataTooLarge;
        try writer.sink.writeAll(footer);
        var tail: [8]u8 = undefined;
        std.mem.writeInt(u32, tail[0..4], @intCast(footer.len), .little);
        @memcpy(tail[4..], "PAR1");
        try writer.sink.writeAll(&tail);
        try writer.sink.flush();
        writer.state = .finished;
    }

    fn writePage(writer: *Writer, view: stream.ColumnView, field: Field, capacity: usize) WriteError!void {
        writer.page_limit = writer.options.max_page_bytes;
        try writer.payload.ensureTotalCapacityPrecise(capacity);
        try writer.header.ensureTotalCapacityPrecise(128);
        writer.payload.clearRetainingCapacity();
        var sections: Levels = .{};
        if (field.nullable) {
            const prefixed = writer.options.page_version == .v1;
            if (view.nullCount() == 0) {
                sections.definition = try writeLevelRun(&writer.payload, 1, view.len, 1, prefixed);
            } else {
                writer.levels.clearRetainingCapacity();
                try writer.levels.ensureTotalCapacityPrecise(writer.allocator, view.len);
                for (0..view.len) |i| writer.levels.appendAssumeCapacity(@intFromBool(!view.isNull(i)));
                sections.definition = try writeLevels(&writer.payload, writer.levels.items, 1, prefixed);
            }
        }
        var boolean_byte: u8 = 0;
        var boolean_bits: u4 = 0;
        const use_dictionary = writer.current.dict_enabled and view.len > view.nullCount();
        const encoding = writer.encodings[writer.column].values;
        // A value encoding other than PLAIN is applied to the page's PLAIN bytes.
        const staged = !use_dictionary and encoding != .plain;
        writer.indices.clearRetainingCapacity();
        writer.plain_values.clearRetainingCapacity();
        writer.page_values = view.len - view.nullCount();
        // Reserving the staging bytes first keeps allocation failures out of the
        // staging writer, which reports them as WriteFailed.
        if (staged) try writer.plain_values.ensureUnusedCapacity(capacity);
        const out = if (staged) &writer.plain_values.writer else &writer.payload.writer;
        const bulk = builtin.cpu.arch.endian() == .little and field.physical_type != .boolean and field.physical_type != .byte_array and !use_dictionary;
        if (use_dictionary and writer.dictionary.isShort()) {
            const width = field.physical_type.fixedWidth(field.type_length).?;
            const slots = view.batch.valueBytes()[view.offset * width ..][0 .. view.len * width];
            if (writer.page_values == view.len) {
                try writer.putShort(slots);
            } else {
                writer.page.nulls += view.len - writer.page_values;
                try writer.plain_values.ensureUnusedCapacity(writer.page_values * width);
                const run = (try writer.plain_values.writer.writableSliceGreedy(writer.page_values * width))[0 .. writer.page_values * width];
                packPresent(run, slots, width, view.batch.validity().?, view.offset, view.len);
                try writer.putShort(run);
            }
        } else if (bulk) {
            const width = field.physical_type.fixedWidth(field.type_length).?;
            const order = writer.orders[writer.column];
            const slots = view.batch.valueBytes()[view.offset * width ..][0 .. view.len * width];
            if (writer.page_values == view.len) {
                try writer.observeRun(field.physical_type, order, width, slots);
                try out.writeAll(slots);
            } else {
                // The present values move together in the page, where they are one run too.
                writer.page.nulls += view.len - writer.page_values;
                const run = (try out.writableSliceGreedy(writer.page_values * width))[0 .. writer.page_values * width];
                packPresent(run, slots, width, view.batch.validity().?, view.offset, view.len);
                out.end += run.len;
                try writer.observeRun(field.physical_type, order, width, run);
            }
        } else if (use_dictionary and (field.physical_type == .byte_array or field.physical_type == .fixed_len_byte_array)) {
            var held: Held = .{};
            for (0..view.len) |i| {
                if (view.isNull(i)) {
                    writer.page.nulls += 1;
                    continue;
                }
                const bytes = view.byteArray(i);
                if (bytes.len > std.math.maxInt(i32)) return error.PageTooLarge;
                try held.add(writer, bytes);
            }
            try held.flush(writer);
        } else if (field.physical_type == .byte_array and !use_dictionary and !view.batch.dictionary and view.nullCount() == 0) {
            try writer.writePlainByteArrays(out, view);
        } else for (0..view.len) |i| {
            if (view.isNull(i)) {
                writer.page.nulls += 1;
                continue;
            }
            const order = writer.orders[writer.column];
            var number: [8]u8 = undefined;
            switch (field.physical_type) {
                .boolean => {
                    if (view.boolean(i)) boolean_byte |= @as(u8, 1) << @intCast(boolean_bits);
                    writer.page.addKey(@intFromBool(view.boolean(i)));
                    boolean_bits += 1;
                    if (boolean_bits == 8) {
                        try out.writeByte(boolean_byte);
                        boolean_byte = 0;
                        boolean_bits = 0;
                    }
                },
                .int32, .float => {
                    const value: u32 = if (field.physical_type == .int32) @bitCast((view.values(i32) catch return error.InvalidBatch)[i]) else @bitCast((view.values(f32) catch return error.InvalidBatch)[i]);
                    std.mem.writeInt(u32, number[0..4], value, .little);
                    try writer.putFixed(out, field.physical_type, order, number[0..4]);
                },
                .int64, .double => {
                    const value: u64 = if (field.physical_type == .int64) @bitCast((view.values(i64) catch return error.InvalidBatch)[i]) else @bitCast((view.values(f64) catch return error.InvalidBatch)[i]);
                    std.mem.writeInt(u64, &number, value, .little);
                    try writer.putFixed(out, field.physical_type, order, &number);
                },
                .int96 => {
                    const bytes = &(view.values([12]u8) catch return error.InvalidBatch)[i];
                    try writer.observe(field.physical_type, order, bytes);
                    try out.writeAll(bytes);
                },
                .byte_array => {
                    const bytes = view.byteArray(i);
                    if (bytes.len > std.math.maxInt(i32)) return error.PageTooLarge;
                    std.mem.writeInt(u32, number[0..4], @intCast(bytes.len), .little);
                    try out.writeAll(number[0..4]);
                    try out.writeAll(bytes);
                    try writer.observe(field.physical_type, order, bytes);
                },
                .fixed_len_byte_array => {
                    const bytes = view.byteArray(i);
                    try writer.putFixed(out, field.physical_type, order, bytes);
                },
                else => return error.UnsupportedType,
            }
        }
        if (boolean_bits > 0) try out.writeByte(boolean_byte);
        const used = writer.indices.items.len > 0;
        if (used) try dict_encoding.encodeIndices(out, writer.indices.items, writer.dictionary.len());
        if (staged) try writer.encodeValues(field);
        try writer.emitPage(view.len, view.len, if (used) .rle_dictionary else if (staged) encoding else .plain, sections);
        try writer.afterDataPage(used);
    }

    /// Writes the PLAIN bytes of a page of present byte-array values: each value
    /// is its four-byte length and its bytes. The page's bytes are reserved once
    /// and filled in order, without a write call per value.
    fn writePlainByteArrays(writer: *Writer, out: *std.Io.Writer, view: stream.ColumnView) WriteError!void {
        const offsets = view.batch.byteArrayOffsets()[view.offset..][0 .. view.len + 1];
        const data = view.batch.byteArrayData();
        const total = std.math.add(usize, 4 * view.len, @as(usize, offsets[view.len] - offsets[0])) catch return error.PageTooLarge;
        const dst = try out.writableSliceGreedy(total);
        const order = writer.orders[writer.column];
        var at: usize = 0;
        for (0..view.len) |i| {
            const bytes = data[offsets[i]..offsets[i + 1]];
            if (bytes.len > std.math.maxInt(i32)) return error.PageTooLarge;
            std.mem.writeInt(u32, dst[at..][0..4], @intCast(bytes.len), .little);
            @memcpy(dst[at + 4 ..][0..bytes.len], bytes);
            at += 4 + bytes.len;
            try writer.observe(.byte_array, order, bytes);
        }
        out.end += total;
    }

    /// Writes one page whose header counts `entries` level or value slots, whose
    /// values use `encoding`, and that holds `rows` rows. `sections` gives the
    /// byte lengths of the level sections at the front of the payload. The
    /// page's bounds are recorded before any byte reaches the sink. While the
    /// column is staging, the page waits for flushStaged.
    fn emitPage(writer: *Writer, entries: usize, rows: u64, encoding: metadata.Encoding, sections: Levels) WriteError!void {
        return writer.emitPageTail(entries, rows, encoding, sections, &.{});
    }

    /// `emitPage` for a page whose payload continues with `tail`, which is
    /// written from where it lies instead of copied into the payload. Only an
    /// uncompressed page of a column that is not staging takes a tail.
    fn emitPageTail(writer: *Writer, entries: usize, rows: u64, encoding: metadata.Encoding, sections: Levels, tail: []const u8) WriteError!void {
        std.debug.assert(tail.len == 0 or (writer.options.compression == .uncompressed and !writer.current.staging));
        const payload = writer.payload.written();
        const payload_len = payload.len + tail.len;
        // The page limit counts the PLAIN size of the values, which the callers
        // estimate before encoding. An encoded page may exceed that size by its
        // encoding's overhead, so only PLAIN payloads are checked against the limit.
        if (encoding == .plain and payload_len > writer.page_limit) return error.PageTooLarge;
        const v2 = writer.options.page_version == .v2;
        const prefix = if (v2) sections.repetition + sections.definition else 0;
        const stored = try writer.storePayload(payload, prefix);
        const stored_len = stored.len + tail.len;
        if (stored_len > std.math.maxInt(i32)) return error.PageTooLarge;
        const checksum: ?u32 = if (writer.options.checksums) crc32.update(crc32.hash(stored), tail) else null;
        const header = try writer.pageHeader(.data, .{ .entries = entries, .rows = rows, .encoding = encoding, .sections = sections }, payload_len, stored_len, checksum);
        writer.current.raw = std.math.add(u64, writer.current.raw, header.len + payload_len) catch return error.MetadataTooLarge;
        if (writer.current.raw > std.math.maxInt(i64) - writer.group_raw) return error.MetadataTooLarge;
        writer.current.encodings.add(encoding);
        if (writer.current.staging) {
            const ahead = &writer.current.ahead_pages;
            if (writer.state == .ahead) {
                try ahead.ensureUnusedCapacity(writer.allocator, header.len + stored.len);
                try writer.recordPage(ahead.items.len, header.len + stored.len, rows);
                ahead.appendSliceAssumeCapacity(header);
                ahead.appendSliceAssumeCapacity(stored);
                return;
            }
            // Reserve first: an allocation failure must not reach the sink writer,
            // which reports it as WriteFailed.
            try writer.staged.ensureUnusedCapacity(header.len + stored.len);
            try writer.recordPage(ahead.items.len + writer.staged.written().len, header.len + stored.len, rows);
            try writer.staged.writer.writeAll(header);
            try writer.staged.writer.writeAll(stored);
            return;
        }
        const next = std.math.add(u64, writer.position, header.len + stored_len) catch return error.MetadataTooLarge;
        if (next > std.math.maxInt(i64)) return error.MetadataTooLarge;
        if (writer.current.data_offset == null) writer.current.data_offset = writer.position;
        try writer.recordPage(writer.position, header.len + stored_len, rows);
        try writer.sink.writeAll(header);
        try writer.sink.writeAll(stored);
        try writer.sink.writeAll(tail);
        writer.position = next;
    }

    /// The bytes a page stores: its payload, compressed with the column's codec.
    /// The first `prefix` bytes, the level sections of a v2 page, stay
    /// uncompressed in front of the compressed values.
    fn storePayload(writer: *Writer, payload: []const u8, prefix: usize) WriteError![]const u8 {
        if (writer.options.compression == .uncompressed) return payload;
        const body = payload[prefix..];
        const bound = codec.Encoder.maxCompressedSize(writer.options.compression, body.len);
        try writer.compressed.ensureTotalCapacityPrecise(prefix + bound);
        writer.compressed.clearRetainingCapacity();
        try writer.compressed.writer.writeAll(payload[0..prefix]);
        const out = try writer.compressed.writer.writableSliceGreedy(bound);
        const size = writer.encoder.compress(body, out[0..bound]) catch |err| return switch (err) {
            error.OutOfMemory => error.OutOfMemory,
            error.OutputTooSmall => error.PageTooLarge,
            error.CompressionFailed => error.CompressionFailed,
            error.UnsupportedCompression => error.UnsupportedCompression,
        };
        writer.compressed.writer.end = prefix + size;
        return writer.compressed.written();
    }

    /// The fields of a page header other than its sizes and checksum.
    const PageShape = struct {
        entries: usize,
        rows: u64 = 0,
        encoding: metadata.Encoding = .plain,
        sections: Levels = .{},
    };

    /// Serializes a page header into `header`. `uncompressed` is the payload
    /// size and `stored` the bytes that follow the header. A data page is a v2
    /// page when the options ask for it; a dictionary page is always v1.
    fn pageHeader(writer: *Writer, kind: enum { data, dictionary }, shape: PageShape, uncompressed: usize, stored_len: usize, checksum: ?u32) WriteError![]const u8 {
        try writer.header.ensureTotalCapacityPrecise(128);
        writer.header.clearRetainingCapacity();
        var compact: Compact = .{ .out = &writer.header.writer };
        const v2 = kind == .data and writer.options.page_version == .v2;
        try compact.integer(1, switch (kind) {
            .dictionary => 2,
            .data => if (v2) 3 else 0,
        });
        try compact.integer(2, try pageSize(uncompressed));
        try compact.integer(3, try pageSize(stored_len));
        if (checksum) |value| try compact.integer(4, @as(i32, @bitCast(value)));
        switch (kind) {
            .data => if (v2) {
                try compact.field(8, 12);
                try compact.integer(1, try pageSize(shape.entries));
                try compact.integer(2, try pageSize(writer.page.nulls));
                try compact.integer(3, try pageSize(shape.rows));
                try compact.integer(4, compat.enumToInt(shape.encoding));
                try compact.integer(5, try pageSize(shape.sections.definition));
                try compact.integer(6, try pageSize(shape.sections.repetition));
                try compact.field(7, if (writer.options.compression != .uncompressed) 1 else 2);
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
        return writer.header.written();
    }

    /// Writes the column's dictionary page, if any value used it, then the
    /// staged pages, and stops staging. Nothing written earlier in the chunk
    /// refers to the dictionary after this point, so the rest of the chunk
    /// streams. Staged offsets become file offsets.
    fn flushStaged(writer: *Writer) WriteError!void {
        writer.current.staging = false;
        if (writer.dictionary.len() > 0) {
            const payload = writer.dictionary.plain.items;
            if (payload.len > std.math.maxInt(i32)) return error.PageTooLarge;
            const stored = try writer.storePayload(payload, 0);
            const checksum: ?u32 = if (writer.options.checksums) crc32.hash(stored) else null;
            const header = try writer.pageHeader(.dictionary, .{ .entries = writer.dictionary.len() }, payload.len, stored.len, checksum);
            writer.current.raw = std.math.add(u64, writer.current.raw, header.len + payload.len) catch return error.MetadataTooLarge;
            if (writer.current.raw > std.math.maxInt(i64) - writer.group_raw) return error.MetadataTooLarge;
            const next = std.math.add(u64, writer.position, header.len + stored.len) catch return error.MetadataTooLarge;
            if (next > std.math.maxInt(i64)) return error.MetadataTooLarge;
            try writer.sink.writeAll(header);
            try writer.sink.writeAll(stored);
            writer.position = next;
            writer.current.has_dictionary = true;
        }
        if (writer.current.data_offset == null) writer.current.data_offset = writer.position;
        const base = writer.position;
        for (writer.current.pages.items) |*entry| {
            entry.offset = std.math.add(u64, entry.offset, base) catch return error.MetadataTooLarge;
        }
        for ([_][]const u8{ writer.current.ahead_pages.items, writer.staged.written() }) |staged| {
            const next = std.math.add(u64, writer.position, staged.len) catch return error.MetadataTooLarge;
            if (next > std.math.maxInt(i64)) return error.MetadataTooLarge;
            try writer.sink.writeAll(staged);
            writer.position = next;
        }
        writer.current.ahead_pages.clearRetainingCapacity();
        writer.staged.clearRetainingCapacity();
    }

    /// Ends dictionary encoding for the rest of the column once a page leaves
    /// the dictionary past its bound. The page that crossed the bound stays
    /// dictionary encoded, so the dictionary page may exceed the bound by the
    /// values of that one page.
    fn afterDataPage(writer: *Writer, used_dictionary: bool) WriteError!void {
        if (!used_dictionary or writer.dictionary.bytes() <= writer.options.max_dictionary_page_bytes) return;
        writer.current.dict_enabled = false;
        // Ahead of its row group only the first chunk has a place in the file.
        if (writer.state != .ahead or writer.current.start != null) try writer.flushStaged();
    }

    /// Encodes the PLAIN bytes staged for a page, which hold `page_values`
    /// present values, into the payload with the column's value encoding.
    fn encodeValues(writer: *Writer, field: Field) WriteError!void {
        const plain = writer.plain_values.written();
        const count = writer.page_values;
        // No delta or run encoding of a page exceeds twice its PLAIN bytes plus
        // a few headers; reserving that keeps allocation failures out of the sink.
        try writer.payload.ensureUnusedCapacity(2 * plain.len + 256);
        const out = &writer.payload.writer;
        switch (writer.encodings[writer.column].values) {
            .delta_binary_packed => if (field.physical_type == .int64) {
                const values = try writer.allocator.alloc(i64, count);
                defer writer.allocator.free(values);
                for (values, 0..) |*value, i| value.* = std.mem.readInt(i64, plain[i * 8 ..][0..8], .little);
                try delta.encodeBinaryPacked(i64, out, values);
            } else {
                const values = try writer.allocator.alloc(i32, count);
                defer writer.allocator.free(values);
                for (values, 0..) |*value, i| value.* = std.mem.readInt(i32, plain[i * 4 ..][0..4], .little);
                try delta.encodeBinaryPacked(i32, out, values);
            },
            .delta_length_byte_array => try delta.encodeLengthByteArray(writer.allocator, out, plain, count),
            .delta_byte_array => if (field.physical_type == .fixed_len_byte_array)
                try delta.encodeFixedByteArray(writer.allocator, out, plain, field.type_length, count)
            else
                try delta.encodeByteArray(writer.allocator, out, plain, count),
            .byte_stream_split => try byte_stream_split.encode(writer.allocator, out, plain, fixedValueBytes(field) orelse return error.UnsupportedType),
            .rle => try rle.encodeBooleans(writer.allocator, &writer.payload, plain, count),
            else => unreachable,
        }
        writer.plain_values.clearRetainingCapacity();
    }

    /// Adds one non-null value to the page's bounds, and writes it as PLAIN bytes.
    fn putFixed(writer: *Writer, out: *std.Io.Writer, physical: metadata.PhysicalType, order: Order, bytes: []const u8) WriteError!void {
        try writer.observe(physical, order, bytes);
        try out.writeAll(bytes);
    }

    /// Adds short values that follow each other to the page's bounds, and records their
    /// dictionary indices.
    fn putShort(writer: *Writer, values: []const u8) WriteError!void {
        const width = writer.dictionary.width;
        try writer.observeRun(writer.fields[writer.column].physical_type, writer.orders[writer.column], width, values);
        const indices = try writer.indices.addManyAsSlice(writer.allocator, values.len / width);
        try writer.dictionary.addShort(writer.allocator, values, indices);
    }

    /// Adds up to `Builder.block` non-null values that are not short to the page's bounds, and
    /// records their dictionary indices.
    fn putIndices(writer: *Writer, values: []const []const u8) WriteError!void {
        const physical = writer.fields[writer.column].physical_type;
        const order = writer.orders[writer.column];
        var found: [dict_encoding.Builder.block]dict_encoding.Builder.Found = undefined;
        try writer.dictionary.find(writer.allocator, values, found[0..values.len]);
        const indices = try writer.indices.addManyAsSlice(writer.allocator, values.len);
        for (values, found[0..values.len], indices) |value, one, *index| {
            index.* = one.index;
            // A value that the page holds already moves no bound; it only counts.
            const counted = one.on_page and writer.tracks_bounds and (order == .bytes or order == .decimal_bytes);
            if (counted) writer.page.count += 1 else try writer.observe(physical, order, value);
        }
    }

    /// Folds the finished page into the column and, for an indexed column,
    /// keeps its index entry. Pages of a column that is not indexed keep no entry.
    fn recordPage(writer: *Writer, offset: u64, size: u64, rows: u64) WriteError!void {
        const page = &writer.page;
        if (writer.pageIndexed()) {
            var entry: PageEntry = .{
                .offset = offset,
                .size = size,
                .first_row = writer.current.page_first_row,
                .nulls = page.nulls,
                .null_page = page.count == 0 and page.nans == 0,
                .valid = true,
            };
            if (!entry.null_page) {
                entry.valid = (page.count > 0 or page.nans > 0) and blk: {
                    entry.lo = (try writer.storeBoundOf(page, false)) orelse break :blk false;
                    entry.hi = (try writer.storeBoundOf(page, true)) orelse break :blk false;
                    break :blk true;
                };
                entry.lo_key = boundKey(page, false);
                entry.hi_key = boundKey(page, true);
            }
            if (writer.indexed_pages * @sizeOf(PageEntry) + writer.bound_bytes.items.len >= writer.options.max_footer_bytes) return error.MetadataTooLarge;
            try writer.current.pages.append(writer.allocator, entry);
            writer.indexed_pages += 1;
        }
        writer.current.page_first_row += rows;
        try writer.current.bounds.merge(writer.allocator, writer.orders[writer.column], page);
        page.reset();
        writer.dictionary.newPage();
    }

    /// Stores the bound of a finished page or column in the writer's order. A
    /// column with no order has no bounds.
    fn storeBoundOf(writer: *Writer, bounds: *const Bounds, is_max: bool) WriteError!?Bound {
        const order = writer.orders[writer.column];
        switch (order) {
            .none => return null,
            .bytes => return writer.storeBound(if (is_max) bounds.hi_bytes.items else bounds.lo_bytes.items, is_max, true),
            .decimal_bytes => return writer.storeBound(if (is_max) bounds.hi_bytes.items else bounds.lo_bytes.items, is_max, false),
            .signed, .unsigned, .ieee => {
                var buffer: [8]u8 = undefined;
                const bytes = encodeKey(writer.fields[writer.column].physical_type, order, boundKey(bounds, is_max), &buffer);
                return writer.storeBound(bytes, is_max, false);
            },
        }
    }

    /// Appends a bound to `bound_bytes`, truncating it when allowed. Returns
    /// null when the stored bound would exceed `max_bound_bytes`.
    fn storeBound(writer: *Writer, bytes: []const u8, is_max: bool, truncatable: bool) WriteError!?Bound {
        const start = writer.bound_bytes.items.len;
        var keep = bytes.len;
        var exact = true;
        var raise_last = false;
        if (truncatable) if (writer.options.truncate_bounds) |limit| {
            if (bytes.len > limit) {
                keep = limit;
                exact = false;
                if (is_max) {
                    // A prefix ending in 0xff has no shorter upper bound; the whole value is kept.
                    while (keep > 0 and bytes[keep - 1] == 0xff) keep -= 1;
                    if (keep == 0) {
                        keep = bytes.len;
                        exact = true;
                    } else raise_last = true;
                }
            }
        };
        try writer.bound_bytes.appendSlice(writer.allocator, bytes[0..keep]);
        if (raise_last) writer.bound_bytes.items[start + keep - 1] += 1;
        if (keep > writer.options.max_bound_bytes) {
            writer.bound_bytes.shrinkRetainingCapacity(start);
            return null;
        }
        return .{ .start = start, .len = keep, .exact = exact };
    }

    /// Chunk statistics of the column just written. Its pages are already merged.
    fn chunkStats(writer: *Writer) WriteError!ChunkStats {
        const column = &writer.current.bounds;
        var stats: ChunkStats = .{ .nulls = column.nulls, .nans = column.nans, .min = null, .max = null };
        if (column.count > 0 or column.nans > 0) {
            stats.min = try writer.storeBoundOf(column, false);
            stats.max = try writer.storeBoundOf(column, true);
        }
        return stats;
    }

    /// Whether the current column gets a page index: one with a defined order, when enabled.
    fn pageIndexed(writer: *const Writer) bool {
        return writer.options.page_index and writer.orders[writer.column] != .none;
    }

    /// Adds one plain-encoded non-null value to the page bounds. Byte arrays
    /// pass their bytes without the length prefix.
    inline fn observe(writer: *Writer, physical: metadata.PhysicalType, order: Order, bytes: []const u8) WriteError!void {
        if (!writer.tracks_bounds) return;
        const page = &writer.page;
        switch (order) {
            .none => {},
            .bytes, .decimal_bytes => try page.addBytes(writer.allocator, order, bytes),
            .ieee => {
                const width = floatWidth(physical) orelse unreachable;
                const raw = floatBits(physical, bytes);
                const key = totalKey(raw, width);
                if (isNanBits(raw, width)) page.addNan(key) else page.addKey(key);
            },
            .signed, .unsigned => switch (physical) {
                .int32 => {
                    const raw = std.mem.readInt(u32, bytes[0..4], .little);
                    page.addKey(if (order == .signed) signedKey(@as(i32, @bitCast(raw))) else raw);
                },
                .int64 => {
                    const raw = std.mem.readInt(u64, bytes[0..8], .little);
                    page.addKey(if (order == .signed) raw ^ sign_bit else raw);
                },
                else => unreachable,
            },
        }
    }

    /// `observe` for the PLAIN bytes of fixed-width values that follow each other.
    fn observeRun(writer: *Writer, physical: metadata.PhysicalType, order: Order, width: usize, values: []const u8) WriteError!void {
        if (!writer.tracks_bounds or order == .none) return;
        switch (physical) {
            .int32, .int64, .float, .double => writer.page.addRun(physical, order, values),
            else => if (width <= 8 and order != .ieee) try writer.page.addBytesRun(writer.allocator, order, width, values) else {
                var at: usize = 0;
                while (at < values.len) : (at += width) try writer.observe(physical, order, values[at..][0..width]);
            },
        }
    }

    /// Writes the fields of a Statistics struct in id order. NaN counts are
    /// written for floating-point columns even when zero, so a reader can tell a
    /// count of zero from an absent count.
    fn writeStatistics(writer: *const Writer, compact: *Compact, stats: ChunkStats, order: Order) WriteError!void {
        try compact.long(3, @intCast(stats.nulls));
        if (stats.max) |max| try compact.binary(5, writer.bound_bytes.items[max.start..][0..max.len]);
        if (stats.min) |min| try compact.binary(6, writer.bound_bytes.items[min.start..][0..min.len]);
        if (stats.max) |max| try compact.field(7, if (max.exact) 1 else 2);
        if (stats.min) |min| try compact.field(8, if (min.exact) 1 else 2);
        if (order == .ieee) try compact.long(9, @intCast(stats.nans));
    }

    /// Whether every leaf has a defined order. Otherwise the footer has no
    /// column orders, and readers ignore the bounds.
    fn ordersDefined(writer: *const Writer) bool {
        for (writer.orders) |order| if (order == .none) return false;
        return true;
    }

    /// Writes the ColumnIndex and OffsetIndex of each indexed chunk, and
    /// their locations in the chunk. Runs after the last row group.
    fn writeIndexes(writer: *Writer) WriteError!void {
        for (writer.chunks.items, 0..) |*chunk, index| {
            if (chunk.page_count == 0) continue;
            const order = writer.orders[index % writer.orders.len];
            const pages = writer.pages.items[chunk.first_page..][0..chunk.page_count];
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
        for (pages) |page| try compact.string(if (page.null_page) "" else writer.bound_bytes.items[page.lo.start..][0..page.lo.len]);
        try compact.field(3, 9);
        try compact.list(pages.len, 8);
        for (pages) |page| try compact.string(if (page.null_page) "" else writer.bound_bytes.items[page.hi.start..][0..page.hi.len]);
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
        writer.header.clearRetainingCapacity();
        try writer.header.ensureTotalCapacityPrecise(room +| 64);
        return .{ .out = &writer.header.writer };
    }

    /// Writes the serialized index held in `header` before the footer and
    /// returns where it went.
    fn emitIndex(writer: *Writer) WriteError!Location {
        const bytes = writer.header.written();
        const location: Location = .{ .offset = writer.position, .length = bytes.len };
        try writer.sink.writeAll(bytes);
        writer.position = std.math.add(u64, writer.position, bytes.len) catch return error.MetadataTooLarge;
        if (writer.position > std.math.maxInt(i64) or bytes.len > std.math.maxInt(i32)) return error.MetadataTooLarge;
        return location;
    }
};

/// Whether the buffers of a batch hold what it counts, so that each of its entries and slots
/// can be read. The offsets of a byte array are the caller's, but for the last one.
fn holdsCounts(batch: *const batch_mod.ColumnChunk) bool {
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
        .byte_array => batch.offsets.items.len > slots and batch.offsets.items[slots] <= batch.bytes.items.len,
        else => |physical| batch.valueBytes().len / @max(1, physical.fixedWidth(batch.type_length) orelse return false) >= slots,
    };
}

/// Bytes of the values of a flat view from row `start` on.
fn flatBytes(view: stream.ColumnView, start: usize) usize {
    const batch = view.batch;
    if (batch.physical_type == .byte_array) {
        if (batch.offsets.items.len == 0) return 0;
        const offsets = batch.byteArrayOffsets()[view.offset..][0 .. view.len + 1];
        return offsets[view.len] - offsets[start];
    }
    return (view.len - start) * (batch.physical_type.fixedWidth(batch.type_length) orelse 1);
}

/// The PLAIN size of one value of a fixed-width field, or null for a byte array
/// or a type the writer does not take.
fn fixedValueBytes(field: Field) ?usize {
    if (field.physical_type == .boolean) return 1;
    return field.physical_type.fixedWidth(field.type_length);
}

/// The encoding of each leaf: the file's options, and `options.columns` in their place for
/// the leaves it names. Fails when a path names no leaf, more than one, or one that was
/// named before, and when an encoding or a dictionary does not exist for the leaf's type.
/// The caller frees the result.
fn columnEncodings(allocator: std.mem.Allocator, fields: []const Field, leaves: ?[]const metadata.Column, options: WriterOptions) WriteError![]ColumnEncoding {
    const encodings = try allocator.alloc(ColumnEncoding, fields.len);
    errdefer allocator.free(encodings);
    for (encodings, fields) |*encoding, field| encoding.* = .{ .values = valueEncoding(options, field), .dictionary = dictionaryEnabled(options.dictionary, field) };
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
        const encoding = &encodings[index];
        if (column.encoding) |values| {
            if (!hasEncoding(fields[index].physical_type, values)) return error.InvalidSchema;
            encoding.* = .{ .values = values, .dictionary = false };
        }
        if (column.dictionary) |wanted| {
            if (wanted and !dictionaryEnabled(.all, fields[index])) return error.InvalidSchema;
            encoding.dictionary = wanted;
        }
    }
    return encodings;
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
        .all => switch (field.physical_type) {
            .int32, .int64, .float, .double, .fixed_len_byte_array, .byte_array => true,
            else => false,
        },
    };
}

/// The encoding of a page's values when they are not dictionary encoded.
fn valueEncoding(options: WriterOptions, field: Field) metadata.Encoding {
    return switch (field.physical_type) {
        .int32, .int64 => switch (options.encodings.integer) {
            .plain => .plain,
            .delta_binary_packed => .delta_binary_packed,
            .byte_stream_split => .byte_stream_split,
        },
        .byte_array => switch (options.encodings.byte_array) {
            .plain => .plain,
            .delta_length_byte_array => .delta_length_byte_array,
            .delta_byte_array => .delta_byte_array,
        },
        .float, .double => if (options.encodings.float == .byte_stream_split) .byte_stream_split else .plain,
        .fixed_len_byte_array => switch (options.encodings.fixed_len_byte_array) {
            .plain => .plain,
            .delta_byte_array => .delta_byte_array,
            .byte_stream_split => .byte_stream_split,
        },
        .boolean => if (options.encodings.boolean == .rle) .rle else .plain,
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

/// A page size as the i32 Thrift field that stores it. A value past i32 cannot
/// be named in a page header, so it is refused.
fn pageSize(value: anytype) WriteError!i32 {
    return std.math.cast(i32, value) orelse error.PageTooLarge;
}

/// Compares two stored bounds of one column.
fn compareBounds(writer: *const Writer, order: Order, a_key: u64, a: Bound, b_key: u64, b: Bound) std.math.Order {
    return switch (order) {
        .bytes, .decimal_bytes => compareBytes(order, writer.bound_bytes.items[a.start..][0..a.len], writer.bound_bytes.items[b.start..][0..b.len]),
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

/// The byte lengths of the repetition and definition level sections at the
/// front of a page's payload. v2 headers record them; a v1 page has no use for them.
const Levels = struct { repetition: usize = 0, definition: usize = 0 };

/// Writes one level section at the end of `payload`: the RLE/bit-packed hybrid
/// of `levels` at the bit width of `maximum`. A v1 section starts with its
/// 4-byte little-endian length; a v2 section has none, because its header holds
/// the length. Returns the section's byte length, including a v1 prefix. The
/// caller has checked that no level exceeds `maximum`.
fn writeLevels(payload: *std.Io.Writer.Allocating, levels: []const u16, maximum: u16, prefixed: bool) WriteError!usize {
    const section = try beginLevels(payload, prefixed);
    try rle.encodeHybrid(u16, &payload.writer, levels, rle.bitWidth(maximum));
    return finishLevels(payload, section, prefixed);
}

/// Writes a level section of `count` entries that all equal `level`; the bytes
/// are those `writeLevels` writes for that slice.
fn writeLevelRun(payload: *std.Io.Writer.Allocating, level: u16, count: usize, maximum: u16, prefixed: bool) WriteError!usize {
    const section = try beginLevels(payload, prefixed);
    try rle.encodeHybridRun(&payload.writer, level, count, rle.bitWidth(maximum));
    return finishLevels(payload, section, prefixed);
}

/// Where a level section starts, and where its runs begin after a v1 length.
const LevelSection = struct { start: usize, body: usize };

fn beginLevels(payload: *std.Io.Writer.Allocating, prefixed: bool) WriteError!LevelSection {
    const start = payload.written().len;
    if (prefixed) try payload.writer.writeInt(u32, 0, .little);
    return .{ .start = start, .body = payload.written().len };
}

/// Fills in a v1 section's length and returns the section's byte length.
fn finishLevels(payload: *std.Io.Writer.Allocating, section: LevelSection, prefixed: bool) WriteError!usize {
    if (prefixed) {
        const length = std.math.cast(u32, payload.written().len - section.body) orelse return error.PageTooLarge;
        std.mem.writeInt(u32, payload.written()[section.start..][0..4], length, .little);
    }
    return payload.written().len - section.start;
}

const Compact = thrift.Writer;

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

fn expectHybrid(levels: []const u16, bit_width: u8, expected: []const u8) !void {
    var buf: [256]u8 = undefined;
    var out = std.Io.Writer.fixed(&buf);
    try rle.encodeHybrid(u16, &out, levels, bit_width);
    try std.testing.expectEqualSlices(u8, expected, out.buffered());
    var decoder = try rle.Decoder.init(out.buffered(), bit_width);
    var decoded: [256]u16 = undefined;
    try decoder.decode(u16, decoded[0..levels.len]);
    try std.testing.expectEqualSlices(u16, levels, decoded[0..levels.len]);
}

test "[property] - [page cuts]: a page that the row limit ends is the one its entries add up to" {
    const allocator = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(std.testing.random_seed);
    errdefer std.debug.print("random_seed {d}\n", .{std.testing.random_seed});
    const random = prng.random();
    var sink: std.Io.Writer.Discarding = .init(&.{});
    var by_rows: usize = 0;
    for (0..200) |round| {
        const fixed_width: usize = ([_]usize{ 0, 1, 4, 8 })[round % 4];
        const leaf: metadata.Column = .{ .path = &.{}, .node = 0, .physical_type = .byte_array, .type_length = 0, .max_definition_level = 3, .max_repetition_level = @intCast(round / 4 % 2), .element_definition_level = 0, .list_definition_levels = &.{} };
        var entries: batch_mod.LeafEntries = .{};
        defer entries.deinit(allocator);
        for (0..random.uintAtMost(usize, 300)) |i| {
            const definition = random.uintAtMost(u16, 3);
            try entries.def_levels.append(allocator, definition);
            if (leaf.max_repetition_level > 0) try entries.rep_levels.append(allocator, if (i == 0) 0 else random.uintAtMost(u16, 1));
            entries.len += 1;
            if (definition < 3) continue;
            const length: u32 = if (fixed_width == 0) random.uintAtMost(u32, 20) else @intCast(fixed_width);
            if (fixed_width == 0) try entries.plain.appendSlice(allocator, std.mem.asBytes(&std.mem.nativeToLittle(u32, length)));
            try entries.plain.appendNTimes(allocator, 7, length);
        }
        var writer = try Writer.init(allocator, &sink.writer, &.{.{ .name = "x", .physical_type = .byte_array, .nullable = true }}, .{ .max_page_rows = random.intRangeAtMost(usize, 1, 200), .max_page_bytes = random.intRangeAtMost(usize, 100, 6000) });
        defer writer.deinit();
        writer.current.dict_enabled = random.boolean();
        var first: usize = 0;
        var at: usize = 0;
        while (first < entries.len) {
            const cut = try writer.cutEntries(&entries, leaf, fixed_width, first, at, entries.len, true);
            if (try writer.cutAtRows(&entries, leaf, fixed_width, first, at)) |page| {
                by_rows += 1;
                try std.testing.expectEqual(cut, page);
            } else try std.testing.expect(cut.entry < @min(entries.len, first + writer.options.max_page_rows));
            first = cut.entry;
            at = cut.place;
        }
    }
    try std.testing.expect(by_rows > 100);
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

test "[failure] - [page header]: a size past the i32 header field is refused" {
    try std.testing.expectEqual(@as(i32, std.math.maxInt(i32)), try pageSize(std.math.maxInt(i32)));
    try std.testing.expectError(error.PageTooLarge, pageSize(@as(u64, 1) << 31));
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
    _ = try writeLevels(&payload, &@as([30]u16, @splat(1)), 1, true);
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
        try rle.encodeHybrid(u16, &out, levels[0..count], rle.bitWidth(maximum));
        var decoder = try rle.Decoder.init(out.buffered(), rle.bitWidth(maximum));
        var decoded: [200]u16 = undefined;
        try decoder.decode(u16, decoded[0..count]);
        try std.testing.expectEqualSlices(u16, levels[0..count], decoded[0..count]);
    }
}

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
