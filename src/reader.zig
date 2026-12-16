//! An open file, the decoded values of its column chunks, and cursors over them.
//!
//! Opens a Parquet file held in memory or behind a `std.Io.File`.
//!
//! A `Reader` owns its parsed metadata and decode scratch. With `openBuffer`
//! it borrows the caller's bytes, which must stay unchanged until `deinit`.
//! With `openFile` it reads the footer into memory it owns and later reads
//! column chunks with positional reads; the caller keeps the file open until
//! `deinit`.
//!
//! The decoded values of one leaf column chunk.
//!
//! A `ColumnChunk` owns its buffers and keeps their capacity when it is decoded
//! into again, so a caller that reads many chunks into one batch allocates
//! only when a chunk is larger than any before it.
//!
//! Incremental flat-leaf reads with reusable page storage.
//!
//! A cursor borrows its Reader and source until deinit. Returned views expire
//! on the next call to next or deinit. Memory grows with the largest page and
//! dictionary, not the row group; configured limits reject oversized pages.

const std = @import("std");

const bits = @import("bits.zig");
const decode = @import("decode.zig");
const metadata = @import("metadata.zig");

const file_magic = "PAR1";
const encrypted_magic = "PARE";

/// The whole-column decode budget when `ReaderOptions.max_decode_bytes` is null.
pub const default_column_decode_bytes: usize = 1024 * 1024 * 1024;

/// Footer, page, and optional per-column limits. These do not bound RSS.
pub const ReaderOptions = struct {
    max_footer_bytes: u32 = 64 * 1024 * 1024,
    /// Bytes of one ColumnIndex or OffsetIndex, read by filtered and seeked
    /// streams. Its parsed form is charged to the same bound.
    max_index_bytes: usize = 64 * 1024 * 1024,
    /// Applied to the declared uncompressed size of every page.
    max_uncompressed_page_bytes: u32 = 64 * 1024 * 1024,
    /// Bytes a page header may take in a whole-column read. Cursors and streams
    /// take their own `max_header_bytes`. A header holds its page's smallest and
    /// largest value, which some writers store whole however long the text is.
    max_header_bytes: usize = 16 * 1024 * 1024,
    /// Maximum stored chunk bytes read or borrowed. Compatibility padding
    /// uses only the remaining budget. Unlimited by default.
    max_chunk_bytes: usize = std.math.maxInt(usize),
    /// Maximum live requested bytes in ColumnChunk and decode scratch buffers,
    /// including retained capacity and overlapping allocations during growth.
    /// Excludes metadata, chunk bytes, allocator overhead, and the input. A
    /// read from a file also holds one stored page outside it, bounded by
    /// `max_uncompressed_page_bytes`.
    /// An existing chunk above this limit must be freed before reuse. Null
    /// selects `default_column_decode_bytes`, which bounds the reservation a chunk's
    /// footer count asks for before any page is read.
    max_decode_bytes: ?usize = null,
    verify_checksums: bool = true,
    limits: metadata.Limits = .{},
};

pub const OpenError = error{
    InvalidMagic,
    Truncated,
    FooterTooLarge,
    Encrypted,
} || metadata.Error;

pub const FileOpenError = OpenError || std.Io.File.ReadPositionalError || std.Io.File.LengthError;

pub const ReadColumnOptions = struct {
    layout: Layout = .spaced,
};

pub const ReadError = decode.Error || std.Io.File.ReadPositionalError || error{
    RowGroupOutOfRange,
    ColumnOutOfRange,
    InvalidMetadata,
    Encrypted,
    ExternalColumnChunk,
    IndexTooLarge,
    HeaderTooLarge,
};

/// Bytes a legacy file's chunk may read past its declared end. parquet-mr
/// before 1.2.9 left the dictionary page header out of `total_compressed_size`
/// (PARQUET-816), so the last page of such a chunk can end this far past it.
const legacy_chunk_padding = 100;

/// Where a column chunk lies in the file, validated against its metadata.
const ChunkSpan = struct {
    chunk: metadata.ColumnMetaData,
    /// The chunk's first page: its dictionary page when it has one.
    start: u64,
    /// The chunk's declared end. A page must start before it.
    declared: u64,
    /// The last byte the chunk may read: `declared`, or `declared` plus the
    /// legacy padding for a file that needs it.
    end: u64,
};

/// Whether a file written by `created_by` may end a page past its chunk's
/// declared end. Only parquet-mr before 1.2.9 does, and a parquet-mr file
/// that names no version is treated as one of them. Other writers' pages end
/// inside their chunks, so a page that ends past the declared end is damaged.
fn needsLegacyPadding(created_by: ?[]const u8) bool {
    const text = created_by orelse return false;
    if (!std.mem.startsWith(u8, text, "parquet-mr")) return false;
    const marker = "version ";
    const at = std.mem.indexOf(u8, text, marker) orelse return true;
    var rest = text[at + marker.len ..];
    var version = [3]u32{ 0, 0, 0 };
    for (&version) |*part| {
        var len: usize = 0;
        while (len < rest.len and std.ascii.isDigit(rest[len])) len += 1;
        part.* = std.fmt.parseInt(u32, rest[0..len], 10) catch |err| switch (err) {
            // A component past u32 is above every legacy release.
            error.Overflow => return false,
            error.InvalidCharacter => 0,
        };
        rest = rest[len..];
        if (rest.len == 0 or rest[0] != '.') break;
        rest = rest[1..];
    }
    return std.mem.order(u32, &version, &.{ 1, 2, 9 }) == .lt;
}

pub const Reader = struct {
    gpa: std.mem.Allocator,
    arena: std.heap.ArenaAllocator,
    source: Source,
    footer_len: u32,
    metadata: metadata.FileMetaData,
    options: ReaderOptions,
    scratch: decode.Scratch = .{},

    pub fn deinit(reader: *Reader) void {
        reader.scratch.deinit(reader.gpa);
        reader.arena.deinit();
        reader.* = undefined;
    }

    /// Decodes leaf `column` of `row_group`. The caller owns the returned
    /// batch and frees it with `ColumnChunk.deinit(allocator)`.
    pub fn readColumn(
        reader: *Reader,
        allocator: std.mem.Allocator,
        row_group: usize,
        column: usize,
        options: ReadColumnOptions,
    ) ReadError!ColumnChunk {
        var batch: ColumnChunk = .{};
        errdefer batch.deinit(allocator);
        try reader.readColumnInto(allocator, row_group, column, options, &batch);
        return batch;
    }

    /// Decodes leaf `column` of `row_group` into `batch`, reusing its
    /// buffers. `allocator` must be the allocator that owns `batch`. On
    /// failure the batch may contain partial data; it can be reused or freed.
    pub fn readColumnInto(
        reader: *Reader,
        allocator: std.mem.Allocator,
        row_group: usize,
        column: usize,
        options: ReadColumnOptions,
        batch: *ColumnChunk,
    ) ReadError!void {
        try decode.readWhole(reader, allocator, row_group, column, options.layout, batch);
        const rows = reader.metadata.row_groups[row_group].num_rows;
        if (batch.rowCount() != rows) return error.InvalidMetadata;
    }

    /// Validates the chunk of leaf `column` in `row_group` against the footer,
    /// and returns where its bytes lie. Every reader of a chunk takes its span here.
    pub fn chunkSpan(reader: *const Reader, row_group: usize, column: usize) ReadError!ChunkSpan {
        const meta = &reader.metadata;
        if (row_group >= meta.row_groups.len) return error.RowGroupOutOfRange;
        if (column >= meta.columns.len) return error.ColumnOutOfRange;
        const chunk = meta.row_groups[row_group].columns[column];
        const leaf = meta.columns[column];
        if (chunk.encrypted) return error.Encrypted;
        if (!chunk.has_metadata or chunk.path_mismatch) return error.InvalidMetadata;
        if (chunk.file_path != null) return error.ExternalColumnChunk;
        if (chunk.physical_type != leaf.physical_type) return error.InvalidMetadata;
        if (chunk.num_values < 0 or chunk.total_compressed_size < 0 or chunk.data_page_offset < 0) {
            return error.InvalidMetadata;
        }
        const rows = meta.row_groups[row_group].num_rows;
        if (rows < 0 or (leaf.max_repetition_level == 0 and chunk.num_values != rows)) {
            return error.InvalidMetadata;
        }
        if (chunk.total_compressed_size > reader.options.max_chunk_bytes) return error.ChunkTooLarge;

        var start: u64 = @intCast(chunk.data_page_offset);
        if (chunk.dictionary_page_offset) |offset| {
            // A chunk without values may leave its data page offset at 0 and hold only its dictionary.
            const unset_data = chunk.num_values == 0 and chunk.data_page_offset == 0;
            if (offset > 0 and (offset < chunk.data_page_offset or unset_data)) start = @intCast(offset);
        }
        const data_end = reader.dataEnd();
        if (start > data_end) return error.InvalidMetadata;
        const declared = std.math.add(u64, start, @intCast(chunk.total_compressed_size)) catch return error.InvalidMetadata;
        if (declared > data_end) return error.InvalidMetadata;
        const padding: u64 = if (needsLegacyPadding(meta.created_by)) legacy_chunk_padding else 0;
        const end = @min(data_end, declared +| padding, start +| reader.options.max_chunk_bytes);
        return .{ .chunk = chunk, .start = start, .declared = declared, .end = end };
    }

    /// Offset where the footer starts: column chunks must end at or before it.
    fn dataEnd(reader: *const Reader) u64 {
        return switch (reader.source) {
            .buffer => |bytes| bytes.len - 8 - reader.footer_len,
            .file => |file| file.size - 8 - reader.footer_len,
        };
    }

    /// Returns the bytes of a ColumnIndex or OffsetIndex, which must lie before
    /// the footer and within `max_index_bytes`. A file source reads them into
    /// `buffer`; the caller parses them before the next call that reuses it.
    pub fn indexBytes(reader: *const Reader, buffer: *std.ArrayList(u8), location: metadata.IndexLocation) ReadError![]const u8 {
        if (location.offset < 0 or location.length < 0) return error.InvalidMetadata;
        const start: u64 = @intCast(location.offset);
        const end = std.math.add(u64, start, @intCast(location.length)) catch return error.InvalidMetadata;
        if (end > reader.dataEnd()) return error.InvalidMetadata;
        if (end - start > reader.options.max_index_bytes) return error.IndexTooLarge;
        switch (reader.source) {
            .buffer => |bytes| return bytes[@intCast(start)..@intCast(end)],
            .file => |file| {
                const len: usize = @intCast(end - start);
                try buffer.resize(reader.gpa, len);
                try file.read(buffer.items, start);
                return buffer.items;
            },
        }
    }

    /// The index of the leaf column at a dotted path, such as `"point.x"`, or null.
    pub fn findColumn(reader: *const Reader, dotted_path: []const u8) ?usize {
        return metadata.findColumn(reader.metadata.columns, dotted_path);
    }

    /// The index of the first top-level field named exactly `name`, as
    /// `RecordBatchReaderOptions.fields` and the filter terms take it, or null.
    /// A nested name such as `"point.x"` is not a top-level field.
    pub fn fieldIndex(reader: *const Reader, name: []const u8) ?usize {
        const schema = reader.metadata.schema;
        if (schema.len == 0) return null;
        // The schema lists its nodes in pre-order, so each top-level field is
        // followed by its subtree: count the nodes still owed to skip past it.
        var at: usize = 1;
        for (0..schema[0].num_children) |field| {
            if (at >= schema.len) return null;
            if (std.mem.eql(u8, schema[at].name, name)) return field;
            var owed: usize = 1;
            while (owed > 0) : (at += 1) {
                if (at >= schema.len) return null;
                owed = owed - 1 + schema[at].num_children;
            }
        }
        return null;
    }
};

const Source = union(enum) {
    buffer: []const u8,
    file: FileSource,
};

/// A Parquet file of `size` bytes that starts at `start` in `file`. Offsets are the Parquet
/// file's own.
const FileSource = struct {
    io: std.Io,
    file: std.Io.File,
    start: u64,
    size: u64,

    /// Fills `buffer` with the bytes from `offset` on.
    pub fn read(source: FileSource, buffer: []u8, offset: u64) (std.Io.File.ReadPositionalError || error{Truncated})!void {
        if (try source.file.readPositionalAll(source.io, buffer, source.start + offset) != buffer.len) return error.Truncated;
    }
};

/// Opens a file held in `bytes`. The reader borrows `bytes` until `deinit`.
pub fn openBuffer(gpa: std.mem.Allocator, bytes: []const u8, options: ReaderOptions) OpenError!Reader {
    const footer_len = try checkTail(bytes.len, bytes[bytes.len -| 8..], options);
    if (!std.mem.eql(u8, bytes[0..4], file_magic)) return error.InvalidMagic;
    const footer = bytes[bytes.len - 8 - footer_len ..][0..footer_len];

    var arena = std.heap.ArenaAllocator.init(gpa);
    errdefer arena.deinit();
    const meta = try metadata.parse(arena.allocator(), footer, options.limits);
    return .{
        .gpa = gpa,
        .arena = arena,
        .source = .{ .buffer = bytes },
        .footer_len = footer_len,
        .metadata = meta,
        .options = options,
    };
}

/// Opens `file`, reading only its footer. The caller keeps `file` open until
/// the reader's `deinit`.
pub fn openFile(gpa: std.mem.Allocator, io: std.Io, file: std.Io.File, options: ReaderOptions) FileOpenError!Reader {
    return openFileRegion(gpa, io, file, 0, try file.length(io), options);
}

/// Opens the Parquet file that lies in `file` from `offset` on, `size` bytes long, such as a
/// member that a ZIP archive stores uncompressed. The caller keeps `file` open until the
/// reader's `deinit`. A region that ends past the end of `file` fails with `Truncated`.
pub fn openFileRegion(gpa: std.mem.Allocator, io: std.Io, file: std.Io.File, offset: u64, size: u64, options: ReaderOptions) FileOpenError!Reader {
    const source: FileSource = .{ .io = io, .file = file, .start = offset, .size = size };
    // Every offset inside the region is below `size`, so no later sum overflows either.
    _ = std.math.add(u64, offset, size) catch return error.Truncated;
    var tail: [8]u8 = undefined;
    if (size < tail.len) return error.Truncated;
    try source.read(&tail, size - tail.len);
    const footer_len = try checkTail(size, &tail, options);
    var head: [4]u8 = undefined;
    try source.read(&head, 0);
    if (!std.mem.eql(u8, &head, file_magic)) return error.InvalidMagic;

    var arena = std.heap.ArenaAllocator.init(gpa);
    errdefer arena.deinit();
    const footer = try arena.allocator().alloc(u8, footer_len);
    try source.read(footer, size - 8 - footer_len);
    const meta = try metadata.parse(arena.allocator(), footer, options.limits);
    return .{
        .gpa = gpa,
        .arena = arena,
        .source = .{ .file = source },
        .footer_len = footer_len,
        .metadata = meta,
        .options = options,
    };
}

/// Validates the trailing magic and footer length of a file of `size` bytes
/// whose last bytes are `tail`, and returns the footer length.
fn checkTail(size: u64, tail: []const u8, options: ReaderOptions) OpenError!u32 {
    // Leading magic, footer length, and trailing magic.
    if (size < 12 or tail.len < 8) {
        if (tail.len >= 4 and std.mem.eql(u8, tail[tail.len - 4 ..], encrypted_magic)) return error.Encrypted;
        return error.Truncated;
    }
    const magic = tail[tail.len - 4 ..];
    if (std.mem.eql(u8, magic, encrypted_magic)) return error.Encrypted;
    if (!std.mem.eql(u8, magic, file_magic)) return error.InvalidMagic;
    const footer_len = std.mem.readInt(u32, tail[tail.len - 8 ..][0..4], .little);
    if (footer_len > options.max_footer_bytes) return error.FooterTooLarge;
    if (footer_len > size - 12) return error.Truncated;
    return footer_len;
}

// --- Column chunks ---

const PhysicalType = metadata.PhysicalType;

pub const Layout = enum {
    /// One value slot per row of a flat column, or per list element of a
    /// repeated column. A null slot holds zero, an empty byte array, or zero
    /// bytes. This is the Arrow layout.
    spaced,
    /// One value slot per present value, in entry order.
    dense,
};

/// Decoded values of one leaf column for one row group.
///
/// A flat column has one level entry per row. With `.spaced`, value slot
/// `i` is row `i` and `isNull(i)` tells whether it holds a value. A repeated
/// column has one level entry per list element, empty list, or null list;
/// with `.spaced` it has one slot per element, null elements included, and
/// `listView` gives each row's range of slots. `definitionLevels` and
/// `repetitionLevels` return the levels for callers that rebuild deeper
/// nesting themselves. Booleans are stored as an LSB-first bitmap. Byte
/// arrays are stored as `valueCount() + 1` offsets into one byte buffer.
///
/// `nullCount`, `valueCount`, and `rowCount` give the counts, and `values`, `byteArray`,
/// `boolean`, and `isNull` the slots. The fields after `len` are how the batch stores them.
/// A caller sets them to fill a batch for a writer, and otherwise leaves them alone.
pub const ColumnChunk = struct {
    physical_type: PhysicalType = .boolean,
    /// Byte width of FIXED_LEN_BYTE_ARRAY values, otherwise 0.
    type_length: u32 = 0,
    max_definition_level: u16 = 0,
    max_repetition_level: u16 = 0,
    element_definition_level: u16 = 0,
    layout: Layout = .spaced,
    /// A BYTE_ARRAY batch in dictionary form. `value_bytes` holds one u32 index
    /// per value slot into the dictionary, and `bytes` with `dict_offsets` hold
    /// the dictionary entries. `offsets` then holds the cumulative output charge
    /// of the slots, each slot's plain byte length plus its 4-byte index, so the
    /// cost of a span reads it as it reads plain offsets. See `dictionaryLen`.
    dictionary: bool = false,
    /// Level entries decoded. Equals the row count of a flat column.
    len: usize = 0,
    /// Level entries without a value: null rows of a flat column; null
    /// elements, empty lists, and null lists of a repeated column.
    null_entries: usize = 0,
    value_count: usize = 0,
    null_slots: usize = 0,
    row_count: usize = 0,

    validity_bits: std.ArrayList(u8) = .empty,
    value_bytes: std.array_list.Aligned(u8, .@"16") = .empty,
    offsets: std.ArrayList(u32) = .empty,
    bytes: std.ArrayList(u8) = .empty,
    /// Dictionary entry ends in `bytes`, with a leading 0, when `dictionary` is set.
    dict_offsets: std.ArrayList(u32) = .empty,
    def_levels: std.ArrayList(u16) = .empty,
    rep_levels: std.ArrayList(u16) = .empty,
    /// The fixed-width values when they are read in place from a decoded page
    /// instead of copied into `value_bytes`, which is then empty. Only a column
    /// cursor's batch borrows, and only until it reads its next page; `clear`
    /// drops the slice. `valueBytes` returns the values from either storage.
    borrowed_values: ?[]const u8 = null,

    pub fn deinit(batch: *ColumnChunk, allocator: std.mem.Allocator) void {
        batch.validity_bits.deinit(allocator);
        batch.value_bytes.deinit(allocator);
        batch.offsets.deinit(allocator);
        batch.bytes.deinit(allocator);
        batch.dict_offsets.deinit(allocator);
        batch.def_levels.deinit(allocator);
        batch.rep_levels.deinit(allocator);
        batch.* = undefined;
    }

    /// Empties the batch and keeps its buffers. The column fields are kept.
    pub fn clear(batch: *ColumnChunk) void {
        batch.len = 0;
        batch.null_entries = 0;
        batch.value_count = 0;
        batch.null_slots = 0;
        batch.row_count = 0;
        batch.borrowed_values = null;
        batch.validity_bits.clearRetainingCapacity();
        batch.value_bytes.clearRetainingCapacity();
        batch.offsets.clearRetainingCapacity();
        batch.bytes.clearRetainingCapacity();
        batch.dict_offsets.clearRetainingCapacity();
        batch.def_levels.clearRetainingCapacity();
        batch.rep_levels.clearRetainingCapacity();
    }

    /// The indices of a dictionary batch, one per value slot.
    pub fn dictionaryIndices(batch: *const ColumnChunk) []const u32 {
        std.debug.assert(batch.dictionary);
        return @as([*]const u32, @ptrCast(batch.value_bytes.items.ptr))[0 .. batch.value_bytes.items.len / 4];
    }

    /// Entries of the dictionary that the first `rows` slots reference: 0 when
    /// no slot among them holds a value. The window's dictionary takes entries
    /// in first-use order, so the entries those slots reference are the first
    /// ones, and the largest index among them, plus one, is their count. Null
    /// slots hold index 0, which never exceeds that largest index.
    pub fn dictionaryLen(batch: *const ColumnChunk, rows: usize) usize {
        std.debug.assert(batch.dictionary and rows <= batch.value_count);
        if (rows == 0) return 0;
        if (batch.null_slots != 0 and bits.count(batch.validity_bits.items, 0, rows) == 0) return 0;
        return largestIndex(batch.dictionaryIndices()[0..rows]) + 1;
    }

    /// The bytes of dictionary entry `index`.
    pub fn dictionaryEntry(batch: *const ColumnChunk, index: u32) []const u8 {
        std.debug.assert(batch.dictionary and index + 1 < batch.dict_offsets.items.len);
        return batch.bytes.items[batch.dict_offsets.items[index]..batch.dict_offsets.items[index + 1]];
    }

    /// Number of level entries without a value, as the format counts nulls: the null rows of a
    /// flat column, and the null elements, empty lists, and null lists of a repeated one.
    pub fn nullCount(batch: *const ColumnChunk) usize {
        return batch.null_entries;
    }

    /// Number of value slots.
    pub fn valueCount(batch: *const ColumnChunk) usize {
        return batch.value_count;
    }

    /// Number of rows: level entries that start a new record.
    pub fn rowCount(batch: *const ColumnChunk) usize {
        return batch.row_count;
    }

    /// The bytes of the fixed-width value slots, back to back: the batch's own
    /// buffer, or the page bytes a column cursor's batch borrows.
    pub fn valueBytes(batch: *const ColumnChunk) []const u8 {
        return batch.borrowed_values orelse batch.value_bytes.items;
    }

    /// Returns the fixed-width values as `T`. `T` may be the column's own
    /// type or an integer of the same width and opposite signedness:
    /// `i32` or `u32` for INT32, `i64` or `u64` for INT64, `f32` for FLOAT,
    /// `f64` for DOUBLE, and `[12]u8` for INT96. The slice may be unaligned.
    pub fn values(batch: *const ColumnChunk, comptime T: type) error{TypeMismatch}![]align(1) const T {
        const expected: PhysicalType = switch (T) {
            i32, u32 => .int32,
            i64, u64 => .int64,
            f32 => .float,
            f64 => .double,
            [12]u8 => .int96,
            else => @compileError("values() takes i32, u32, i64, u64, f32, f64, or [12]u8"),
        };
        if (batch.physical_type != expected) return error.TypeMismatch;
        const count = batch.value_count;
        const bytes = batch.valueBytes()[0 .. count * @sizeOf(T)];
        return @as([*]align(1) const T, @ptrCast(bytes.ptr))[0..count];
    }

    /// Returns whether value slot `i` is null. Always false for `.dense`.
    pub fn isNull(batch: *const ColumnChunk, i: usize) bool {
        std.debug.assert(i < batch.value_count);
        if (batch.null_slots == 0) return false;
        return !bits.get(batch.validity_bits.items, i);
    }

    /// LSB-first bitmap with bit `i` set when slot `i` holds a value, or
    /// null when no slot is null.
    pub fn validity(batch: *const ColumnChunk) ?[]const u8 {
        if (batch.null_slots == 0) return null;
        return batch.validity_bits.items;
    }

    /// Returns value slot `i` of a BOOLEAN batch.
    pub fn boolean(batch: *const ColumnChunk, i: usize) bool {
        std.debug.assert(batch.physical_type == .boolean and i < batch.value_count);
        return bits.get(batch.value_bytes.items, i);
    }

    /// Returns the LSB-first Boolean bitmap. Bit `i` corresponds to value slot
    /// `i`, including null slots in a `.spaced` batch, whose bits are zero.
    pub fn booleanBitmap(batch: *const ColumnChunk) []const u8 {
        std.debug.assert(batch.physical_type == .boolean);
        return batch.value_bytes.items;
    }

    /// Counts true bits in a BOOLEAN batch without visiting each slot. Null
    /// slots are zero, so they do not contribute. Bits outside `valueCount()`
    /// in the final byte are ignored.
    pub fn countTrue(batch: *const ColumnChunk) usize {
        const bytes = batch.booleanBitmap();
        std.debug.assert(bytes.len >= (batch.value_count + 7) / 8);
        const full = batch.value_count / 8;
        var total: usize = 0;
        for (bytes[0..full]) |byte| total += @popCount(byte);
        const remainder = batch.value_count % 8;
        if (remainder != 0) {
            const mask: u8 = (@as(u8, 1) << @intCast(remainder)) - 1;
            total += @popCount(bytes[full] & mask);
        }
        return total;
    }

    /// Returns value slot `i` of a BYTE_ARRAY or FIXED_LEN_BYTE_ARRAY batch.
    /// The slice borrows from the batch. A dictionary batch has no byte
    /// offsets of its own: use `dictionaryEntry` on its indices.
    pub fn byteArray(batch: *const ColumnChunk, i: usize) []const u8 {
        std.debug.assert(i < batch.value_count and !batch.dictionary);
        switch (batch.physical_type) {
            .byte_array => return batch.bytes.items[batch.offsets.items[i]..batch.offsets.items[i + 1]],
            .fixed_len_byte_array => {
                const width = batch.type_length;
                return batch.valueBytes()[i * width ..][0..width];
            },
            else => unreachable,
        }
    }

    /// Byte-array offsets, `valueCount() + 1` entries starting at 0.
    pub fn byteArrayOffsets(batch: *const ColumnChunk) []const u32 {
        return batch.offsets.items;
    }

    /// The bytes of every byte-array value, back to back.
    pub fn byteArrayData(batch: *const ColumnChunk) []const u8 {
        return batch.bytes.items;
    }

    /// Definition level of each entry, or null for a flat column whose
    /// maximum definition level is 0 or 1, where `isNull` carries the same
    /// facts.
    pub fn definitionLevels(batch: *const ColumnChunk) ?[]const u16 {
        if (batch.max_definition_level <= 1 and batch.max_repetition_level == 0) return null;
        return batch.def_levels.items;
    }

    /// Repetition level of each entry, or null for a flat column.
    pub fn repetitionLevels(batch: *const ColumnChunk) ?[]const u16 {
        if (batch.max_repetition_level == 0) return null;
        return batch.rep_levels.items;
    }

    /// Builds row offsets into this batch's value slots for a column with
    /// one level of repetition, such as `list<int32>`. Row `r` owns slots
    /// `offsets[r]..offsets[r + 1]`. The caller owns the result and frees it
    /// with `ListView.deinit`; the batch must outlive it.
    pub fn listView(batch: *const ColumnChunk, allocator: std.mem.Allocator) error{ NotRepeated, UnsupportedNesting, OutOfMemory }!ListView {
        if (batch.max_repetition_level == 0) return error.NotRepeated;
        if (batch.max_repetition_level > 1) return error.UnsupportedNesting;
        const rows = batch.row_count;
        const offsets = try allocator.alloc(u32, rows + 1);
        errdefer allocator.free(offsets);
        const row_bits = try allocator.alloc(u8, rows / 8 + 1);
        errdefer allocator.free(row_bits);
        bits.fillBytes(row_bits, 0);

        // A list is null when the entry stops above its repeated node; an
        // entry at the repeated node's level or deeper is an element slot.
        const element_def = batch.element_definition_level;
        const slot_def = if (batch.layout == .spaced) element_def else batch.max_definition_level;
        var row: usize = 0;
        var slot: u32 = 0;
        var null_rows: usize = 0;
        for (batch.rep_levels.items, batch.def_levels.items) |rep, def| {
            if (rep == 0) {
                offsets[row] = slot;
                const valid = def + 1 >= element_def;
                bits.set(row_bits, row, valid);
                null_rows += @intFromBool(!valid);
                row += 1;
            }
            if (def >= slot_def) slot += 1;
        }
        std.debug.assert(row == rows and slot == batch.value_count);
        offsets[rows] = slot;
        if (null_rows == 0) {
            allocator.free(row_bits);
            return .{ .offsets = offsets, .validity_bits = null };
        }
        return .{ .offsets = offsets, .validity_bits = row_bits };
    }
};

/// Dictionary offsets of a dictionary with one empty entry, which a dictionary
/// with no referenced entries presents so that index 0 stays in range.
pub const empty_dictionary_offsets = [2]u32{ 0, 0 };

/// Whether the levels of consecutive entries of a leaf describe lists. An entry at
/// repetition level `r` adds an element to a list of the path's `r`th repeated node,
/// so it and the entry before it both reach that node's definition level,
/// `lists[r - 1]`. `previous` is the definition level of the entry before the first,
/// or null when the first entry must start a record.
pub fn levelsFormLists(lists: []const u16, repetition: []const u16, definition: []const u16, previous: ?u16) bool {
    if (repetition.len == 0) return true;
    if (previous == null and repetition[0] != 0) return false;
    const width = 16;
    const Levels = @Vector(width, u16);
    for (lists, 1..) |element, depth| {
        const level: u16 = @intCast(depth);
        if (repetition[0] >= level and @min(previous orelse 0, definition[0]) < element) return false;
        // How far any adding entry, or the one before it, falls short of `element`.
        var short: Levels = @splat(0);
        var i: usize = 1;
        while (i + width <= repetition.len) : (i += width) {
            const adds = @as(Levels, repetition[i..][0..width].*) >= @as(Levels, @splat(level));
            const lower = @min(@as(Levels, definition[i - 1 ..][0..width].*), @as(Levels, definition[i..][0..width].*));
            short |= @select(u16, adds, @as(Levels, @splat(element)) -| lower, @as(Levels, @splat(0)));
        }
        if (@reduce(.Or, short) != 0) return false;
        while (i < repetition.len) : (i += 1) {
            if (repetition[i] >= level and @min(definition[i - 1], definition[i]) < element) return false;
        }
    }
    return true;
}

/// The entries of one nested leaf, as the record writer shreds them: the levels
/// of every entry, and the PLAIN bytes of the present values with no slot for a
/// null or an empty list. A byte array is its 4-byte little-endian length and its
/// bytes, as a PLAIN page stores it, so pages are made of these bytes without a
/// slot-by-slot pass. A BOOLEAN takes a byte.
pub const LeafEntries = struct {
    def_levels: std.ArrayList(u16) = .empty,
    /// Empty for a leaf without repetition.
    rep_levels: std.ArrayList(u16) = .empty,
    plain: std.ArrayList(u8) = .empty,
    /// Level entries.
    len: usize = 0,
    /// Entries that start a root record.
    row_count: usize = 0,
    /// Present values, the values in `plain`.
    values: usize = 0,
    /// Bytes of the byte-array values without their length prefixes, bounded as
    /// a byte-array batch bounds its byte buffer.
    value_bytes: usize = 0,

    pub fn deinit(entries: *LeafEntries, allocator: std.mem.Allocator) void {
        entries.def_levels.deinit(allocator);
        entries.rep_levels.deinit(allocator);
        entries.plain.deinit(allocator);
        entries.* = undefined;
    }

    /// Empties the entries and keeps the buffers' capacity.
    pub fn clear(entries: *LeafEntries) void {
        entries.def_levels.clearRetainingCapacity();
        entries.rep_levels.clearRetainingCapacity();
        entries.plain.clearRetainingCapacity();
        entries.len = 0;
        entries.row_count = 0;
        entries.values = 0;
        entries.value_bytes = 0;
    }

    pub fn rows(entries: *const LeafEntries) NestedRows {
        return .{ .definition = entries.def_levels.items, .repetition = entries.rep_levels.items, .rows = entries.row_count, .values = entries.values, .plain = entries.plain.items };
    }
};

/// Whole records of a nested leaf where they lie: the levels of each entry, and the PLAIN
/// bytes of the values that are not null. A BOOLEAN takes one byte here.
pub const NestedRows = struct {
    definition: []const u16,
    /// Empty for a leaf without repetition.
    repetition: []const u16,
    /// Entries that start a root record.
    rows: usize,
    values: usize,
    plain: []const u8,
};

/// Rows of a flat leaf where they lie, in a batch or in an Arrow array.
pub const FlatRows = struct {
    len: usize,
    nulls: usize = 0,
    /// Bit `validity_start + i` is set when row `i` has a value. Only read when there are nulls.
    validity: []const u8 = &.{},
    validity_start: usize = 0,
    values: union(enum) {
        /// A slot of the leaf's width for each row. That of a null holds anything.
        fixed: []const u8,
        /// Bit `start + i` is the value of row `i`.
        boolean: struct { bitmap: []const u8, start: usize },
        /// The value of row `i` is `data[offsets[i]..offsets[i + 1]]`. The offsets ascend.
        bytes: struct { offsets: []align(1) const u32, data: []const u8 },
    },

    /// Rows `offset..offset + len` of a spaced flat batch that is not in dictionary form.
    pub fn of(batch: *const ColumnChunk, offset: usize, len: usize) FlatRows {
        std.debug.assert(batch.layout == .spaced and !batch.dictionary and offset + len <= batch.value_count);
        return .{
            .len = len,
            .nulls = if (batch.validity()) |validity| len - bits.count(validity, offset, len) else 0,
            .validity = batch.validity_bits.items,
            .validity_start = offset,
            .values = switch (batch.physical_type) {
                .boolean => .{ .boolean = .{ .bitmap = batch.value_bytes.items, .start = offset } },
                .byte_array => .{ .bytes = .{ .offsets = if (len == 0) &.{0} else batch.offsets.items[offset..][0 .. len + 1], .data = batch.bytes.items } },
                else => |physical| blk: {
                    const width = physical.fixedWidth(batch.type_length).?;
                    break :blk .{ .fixed = batch.valueBytes()[offset * width ..][0 .. len * width] };
                },
            },
        };
    }

    /// Rows `from..from + len` of these, for a leaf with values of `width` bytes.
    pub fn part(rows: FlatRows, width: usize, from: usize, len: usize) FlatRows {
        if (len == rows.len) return rows;
        var result = rows;
        result.len = len;
        result.validity_start += from;
        if (rows.nulls > 0) result.nulls = len - bits.count(rows.validity, result.validity_start, len);
        switch (result.values) {
            .fixed => |*slots| slots.* = slots.*[from * width ..][0 .. len * width],
            .boolean => |*run| run.start += from,
            .bytes => |*run| run.offsets = run.offsets[from..][0 .. len + 1],
        }
        return result;
    }

    pub fn isNull(rows: FlatRows, i: usize) bool {
        return rows.nulls > 0 and !bits.get(rows.validity, rows.validity_start + i);
    }

    /// Bytes that the byte arrays of the `nulls` null rows among `from..from + len` cover,
    /// which are usually none.
    pub fn nullBytes(rows: FlatRows, from: usize, len: usize, nulls: usize) usize {
        if (nulls == 0) return 0;
        const offsets = rows.values.bytes.offsets[from..];
        var total: usize = 0;
        var at: usize = 0;
        while (at < len) : (at += 64) {
            var missing = ~bits.load64(rows.validity, rows.validity_start + from + at);
            if (len - at < 64) missing &= (@as(u64, 1) << @intCast(len - at)) - 1;
            while (missing != 0) : (missing &= missing - 1) {
                const row = at + @ctz(missing);
                total += offsets[row + 1] - offsets[row];
            }
        }
        return total;
    }

    /// What the rows count for against the limit of a row group: two bytes for a level, one
    /// for a validity, a slot for each value, and four bytes and its own for a byte array.
    pub fn logicalBytes(rows: FlatRows, nullable: bool) usize {
        return 3 * @as(usize, @intFromBool(nullable)) * rows.len + switch (rows.values) {
            .fixed => |slots| slots.len,
            .boolean => rows.len,
            .bytes => |run| 4 * rows.len + (run.offsets[rows.len] - run.offsets[0] - rows.nullBytes(0, rows.len, rows.nulls)),
        };
    }
};

/// Whether no offset is smaller than the one before it.
pub fn ascends(offsets: []align(1) const u32) bool {
    const Lanes = @Vector(16, u32);
    var falls: @Vector(16, bool) = @splat(false);
    var i: usize = 0;
    while (i + 17 <= offsets.len) : (i += 16) {
        const here = bits.loadAs(Lanes, @ptrCast(offsets[i..][0..16]));
        const next = bits.loadAs(Lanes, @ptrCast(offsets[i + 1 ..][0..16]));
        falls = @select(bool, next < here, @as(@Vector(16, bool), @splat(true)), falls);
    }
    if (@reduce(.Or, falls)) return false;
    while (i + 1 < offsets.len) : (i += 1) if (offsets[i + 1] < offsets[i]) return false;
    return true;
}

fn largestIndex(indices: []const u32) u32 {
    var largest: u32 = 0;
    for (indices) |index| largest = @max(largest, index);
    return largest;
}

/// Row offsets of a repeated column, built by `ColumnChunk.listView`.
const ListView = struct {
    /// `rows + 1` offsets into the batch's value slots.
    offsets: []u32,
    /// Bit `r` set when row `r` holds a list (possibly empty); null when no
    /// row's list is null.
    validity_bits: ?[]u8,

    pub fn deinit(view: *ListView, allocator: std.mem.Allocator) void {
        allocator.free(view.offsets);
        if (view.validity_bits) |row_bits| allocator.free(row_bits);
        view.* = undefined;
    }

    pub fn len(view: *const ListView) usize {
        return view.offsets.len - 1;
    }

    /// Returns whether row `row`'s list is null, as opposed to empty.
    pub fn isNull(view: *const ListView, row: usize) bool {
        const row_bits = view.validity_bits orelse return false;
        return !bits.get(row_bits, row);
    }

    /// Returns the range of value slots that row `row` owns.
    pub fn slots(view: *const ListView, row: usize) struct { start: usize, end: usize } {
        return .{ .start = view.offsets[row], .end = view.offsets[row + 1] };
    }
};

// --- Cursors ---

const PageReader = decode.PageReader;

/// The decode budget of a cursor when `ColumnCursorOptions.max_decode_bytes` is null.
const default_cursor_decode_bytes: usize = 64 * 1024 * 1024;

pub const ColumnCursorOptions = struct {
    max_rows: usize = 65_536,
    /// Logical output bytes, including validity and offsets, per returned view.
    max_output_bytes: usize = 8 * 1024 * 1024,
    max_stored_page_bytes: usize = 64 * 1024 * 1024,
    /// Live requested page-output and decode scratch bytes, including capacity.
    /// Excludes stored-page/header buffers, reader metadata, and caller input.
    /// Null selects `default_cursor_decode_bytes`.
    max_decode_bytes: ?usize = null,
    /// One page header. The buffer grows to what the longest header takes.
    max_header_bytes: usize = 16 * 1024 * 1024,
};

pub const CursorError = ReadError || error{ InvalidOptions, UnsupportedNesting, OutputTooLarge, HeaderTooLarge, CursorFailed };

/// The dictionary of a dictionary view: `offsets` has one more entry than
/// the dictionary has entries, and `bytes` holds the entries back to back.
pub const ColumnDictionary = struct {
    offsets: []const u32,
    bytes: []const u8,
};

/// Borrowed row range of a spaced flat leaf. Storage belongs to the cursor.
/// A dictionary batch (`ColumnChunk.dictionary`) is viewed through `indices` and
/// `dictionary`; its `byteArray` values are the entries those indices name.
pub const ColumnView = struct {
    batch: *const ColumnChunk,
    offset: usize,
    len: usize,

    /// The dictionary indices of a dictionary view, one per row of the view.
    pub fn indices(view: ColumnView) ?[]const u32 {
        if (!view.batch.dictionary) return null;
        return view.batch.dictionaryIndices()[view.offset..][0..view.len];
    }

    /// The entries of a dictionary view, which indices from `indices` name. A
    /// view with no entry referenced has one empty entry, as the Arrow export does.
    pub fn dictionary(view: ColumnView) ?ColumnDictionary {
        if (!view.batch.dictionary) return null;
        // A dictionary's entries are numbered from the batch's first slot.
        std.debug.assert(view.offset == 0);
        const entries = view.batch.dictionaryLen(view.len);
        if (entries == 0) return .{ .offsets = &empty_dictionary_offsets, .bytes = &.{} };
        const ends = view.batch.dict_offsets.items[0 .. entries + 1];
        return .{ .offsets = ends, .bytes = view.batch.bytes.items[0..ends[entries]] };
    }

    pub fn isNull(view: ColumnView, index: usize) bool {
        std.debug.assert(index < view.len);
        return view.batch.isNull(view.offset + index);
    }

    pub fn values(view: ColumnView, comptime T: type) error{TypeMismatch}![]align(1) const T {
        return (try view.batch.values(T))[view.offset..][0..view.len];
    }

    pub fn boolean(view: ColumnView, index: usize) bool {
        std.debug.assert(index < view.len);
        return view.batch.boolean(view.offset + index);
    }

    pub fn byteArray(view: ColumnView, index: usize) []const u8 {
        std.debug.assert(index < view.len);
        if (view.batch.dictionary) {
            if (view.isNull(index)) return &.{};
            return view.batch.dictionaryEntry(view.batch.dictionaryIndices()[view.offset + index]);
        }
        return view.batch.byteArray(view.offset + index);
    }

    pub fn nullCount(view: ColumnView) usize {
        const validity = view.batch.validity() orelse return 0;
        return view.len - bits.count(validity, view.offset, view.len);
    }

    pub fn countTrue(view: ColumnView) usize {
        return bits.count(view.batch.booleanBitmap(), view.offset, view.len);
    }

    /// Copies this view into independent storage, released with ColumnChunk.deinit.
    pub fn copy(view: ColumnView, allocator: std.mem.Allocator) error{ OutOfMemory, UnsupportedPhysicalType }!ColumnChunk {
        const source = view.batch;
        var result: ColumnChunk = .{
            .physical_type = source.physical_type,
            .type_length = source.type_length,
            .max_definition_level = source.max_definition_level,
            .layout = .spaced,
            .len = view.len,
            .value_count = view.len,
            .row_count = view.len,
            .null_entries = view.nullCount(),
            .null_slots = view.nullCount(),
        };
        errdefer result.deinit(allocator);
        if (result.null_slots != 0) {
            try result.validity_bits.resize(allocator, (view.len + 7) / 8);
            @memset(result.validity_bits.items, 0);
            bits.copy(result.validity_bits.items, 0, source.validity_bits.items, view.offset, view.len);
        }
        if (source.dictionary) {
            // The copy holds the values, not the indices, so it is a plain byte array.
            try result.offsets.append(allocator, 0);
            try result.offsets.ensureTotalCapacityPrecise(allocator, view.len + 1);
            for (0..view.len) |index| {
                try result.bytes.appendSlice(allocator, view.byteArray(index));
                result.offsets.appendAssumeCapacity(std.math.cast(u32, result.bytes.items.len) orelse return error.OutOfMemory);
            }
        } else if (source.physical_type == .byte_array) {
            const start = source.offsets.items[view.offset];
            const end = source.offsets.items[view.offset + view.len];
            try result.offsets.resize(allocator, view.len + 1);
            for (result.offsets.items, source.offsets.items[view.offset..][0 .. view.len + 1]) |*out, offset| out.* = offset - start;
            try result.bytes.appendSlice(allocator, source.bytes.items[start..end]);
        } else if (source.physical_type == .boolean) {
            try result.value_bytes.resize(allocator, (view.len + 7) / 8);
            @memset(result.value_bytes.items, 0);
            bits.copy(result.value_bytes.items, 0, source.value_bytes.items, view.offset, view.len);
        } else {
            const width = source.physical_type.fixedWidth(source.type_length) orelse return error.UnsupportedPhysicalType;
            try result.value_bytes.appendSlice(allocator, source.valueBytes()[view.offset * width ..][0 .. view.len * width]);
        }
        if (source.max_definition_level > 1) try result.def_levels.appendSlice(allocator, source.def_levels.items[view.offset..][0..view.len]);
        return result;
    }
};

pub const ColumnCursor = struct {
    pages: PageReader,
    options: ColumnCursorOptions,
    offset: usize = 0,
    failed: bool = false,

    /// Allocations use the reader's allocator. Reader and input must outlive
    /// the cursor. Separate cursors own independent scratch and may coexist.
    pub fn init(reader: *const Reader, row_group: usize, column_index: usize, options: ColumnCursorOptions) CursorError!ColumnCursor {
        var result = try initLeaf(reader, row_group, column_index, options);
        errdefer result.deinit();
        if (result.pages.column.max_repetition_level != 0) return error.UnsupportedNesting;
        return result;
    }

    fn initLeaf(reader: *const Reader, row_group: usize, column_index: usize, options: ColumnCursorOptions) CursorError!ColumnCursor {
        if (options.max_rows == 0 or options.max_output_bytes == 0 or options.max_header_bytes == 0) return error.InvalidOptions;
        var pages = try PageReader.init(reader, row_group, column_index);
        // Each window is one read from one page, and the page stays until the next
        // window clears the batch, so a window may borrow its values from the page.
        pages.borrow_values = true;
        return .{ .pages = pages, .options = options };
    }

    /// Restarts the same immutable column chunk, retaining all page buffers.
    /// Invalidates outstanding views and clears a previous failure.
    pub fn rewind(cursor: *ColumnCursor) void {
        cursor.pages.rewind();
        cursor.offset = 0;
        cursor.failed = false;
    }

    /// Selects another flat leaf on the same reader, retaining page buffers.
    /// On validation failure the previous selection and views are unchanged.
    pub fn select(cursor: *ColumnCursor, group: usize, column: usize) CursorError!void {
        var replacement = try init(cursor.pages.reader, group, column, cursor.options);
        // Checking an empty row group reads page headers into the replacement's own
        // buffer, which the retained buffer replaces.
        replacement.pages.header_bytes.deinit(cursor.pages.reader.gpa);
        replacement.pages.scratch = cursor.pages.scratch;
        replacement.pages.batch = cursor.pages.batch;
        replacement.pages.stored = cursor.pages.stored;
        replacement.pages.header_bytes = cursor.pages.header_bytes;
        cursor.* = replacement;
        cursor.rewind();
    }

    pub fn deinit(cursor: *ColumnCursor) void {
        cursor.pages.deinit();
        cursor.* = undefined;
    }

    /// Returns at most max_rows and max_output_bytes without copying values.
    /// A single oversized value returns OutputTooLarge. After any error, rewind,
    /// select, or destroy the cursor; successfully returned earlier views were valid.
    pub fn next(cursor: *ColumnCursor) CursorError!?ColumnView {
        if (cursor.failed) return error.CursorFailed;
        errdefer cursor.failed = true;
        while (cursor.offset == cursor.pages.batch.valueCount()) {
            if (cursor.pages.pending() == 0) return null;
            try cursor.readPage();
        }
        const available = @min(cursor.options.max_rows, cursor.pages.batch.valueCount() - cursor.offset);
        var count = available;
        const budget = cursor.options.max_output_bytes;
        const batch = &cursor.pages.batch;
        const width: usize = batch.physical_type.fixedWidth(batch.type_length) orelse switch (batch.physical_type) {
            .boolean, .byte_array => 0,
            else => return error.UnsupportedPhysicalType,
        };
        if (batch.physical_type == .byte_array) {
            const base = batch.offsets.items[cursor.offset];
            var lo: usize = 0;
            var hi = count;
            while (lo < hi) {
                const mid = lo + (hi - lo + 1) / 2;
                const bytes: u128 = @as(u128, batch.offsets.items[cursor.offset + mid] - base) + (@as(u128, mid) + 1) * 4 + (mid + 7) / 8;
                if (bytes <= budget) lo = mid else hi = mid - 1;
            }
            count = lo;
        } else {
            while (count > 0) {
                const bytes: u128 = @as(u128, count) * width + (count + 7) / 8 + (if (batch.physical_type == .boolean) (count + 7) / 8 else @as(usize, 0));
                if (bytes <= budget) break;
                count = @min(count - 1, if (width == 0) budget *| 4 else budget / width);
            }
        }
        if (count == 0) return error.OutputTooLarge;
        const result: ColumnView = .{ .batch = batch, .offset = cursor.offset, .len = count };
        cursor.offset += count;
        return result;
    }

    fn readPage(cursor: *ColumnCursor) CursorError!void {
        try cursor.pages.readWindow(.{
            .max_stored_page_bytes = cursor.options.max_stored_page_bytes,
            .max_header_bytes = cursor.options.max_header_bytes,
            .max_decode_bytes = cursor.options.max_decode_bytes orelse default_cursor_decode_bytes,
        }, cursor.options.max_rows);
        cursor.offset = 0;
    }
};

// --- Tests ---

test "[edge] - [reader]: a parquet-mr version too large to parse takes no legacy padding" {
    try std.testing.expect(!needsLegacyPadding("parquet-mr version 4294967296.0.0"));
    try std.testing.expect(!needsLegacyPadding("parquet-mr version 1.2.4294967296"));
}

test "[unit] - [reader]: legacy chunk padding applies to parquet-mr before 1.2.9" {
    try std.testing.expect(!needsLegacyPadding(null));
    try std.testing.expect(!needsLegacyPadding("parquet-cpp-arrow version 25.0.1"));
    try std.testing.expect(needsLegacyPadding("parquet-mr"));
    try std.testing.expect(needsLegacyPadding("parquet-mr version 1.2.8 (build 0fda28af)"));
    try std.testing.expect(needsLegacyPadding("parquet-mr version 1.2.8-SNAPSHOT"));
    try std.testing.expect(!needsLegacyPadding("parquet-mr version 1.2.9 (build 0fda28af)"));
    try std.testing.expect(!needsLegacyPadding("parquet-mr version 1.10.0 (build 0fda28af)"));
    try std.testing.expect(!needsLegacyPadding("parquet-mr version 2.0.0"));
}

test "[edge] - [batch]: counts packed Boolean values with a tail" {
    var batch: ColumnChunk = .{ .physical_type = .boolean };
    defer batch.value_bytes.deinit(std.testing.allocator);
    try batch.value_bytes.appendSlice(std.testing.allocator, &.{ 0b0000_0101, 0b1111_1111 });
    batch.value_count = 10;
    try std.testing.expectEqual(@as(usize, 4), batch.countTrue());
    batch.value_count = 8;
    try std.testing.expectEqual(@as(usize, 2), batch.countTrue());
    batch.value_count = 0;
    try std.testing.expectEqual(@as(usize, 0), batch.countTrue());
}

test "[property] - [levels]: an entry short of its list is found at every position" {
    var repetition: [40]u16 = @splat(1);
    repetition[0] = 0;
    for (1..repetition.len + 1) |len| {
        var definition: [40]u16 = @splat(1);
        try std.testing.expect(levelsFormLists(&.{1}, repetition[0..len], definition[0..len], null));
        for (0..len) |at| {
            definition[at] = 0;
            defer definition[at] = 1;
            // A record of one entry may have no list; every other entry here adds to one.
            const alone = len == 1;
            try std.testing.expectEqual(alone, levelsFormLists(&.{1}, repetition[0..len], definition[0..len], null));
        }
    }
}

test "[failure] - [column cursor]: a page window cut short fails in the header or the payload" {
    // The window end is private state, so the cut is set on the cursor. Through
    // the public path a chunk can shorten the window only by its padding.
    const gpa = std.testing.allocator;
    const writer = @import("writer.zig");
    const values = [_]i64{ 1, 2, 3 };
    var batch: ColumnChunk = .{ .physical_type = .int64, .len = values.len, .value_count = values.len, .row_count = values.len };
    defer batch.deinit(gpa);
    try batch.value_bytes.appendSlice(gpa, std.mem.sliceAsBytes(&values));
    var output: std.Io.Writer.Allocating = .init(gpa);
    defer output.deinit();
    var file = try writer.Writer.init(gpa, &output.writer, &.{.{ .name = "x", .physical_type = .int64, .nullable = false }}, .{});
    defer file.deinit();
    try file.writeBatch(&.{.{ .batch = &batch, .offset = 0, .len = values.len }});
    try file.finish();

    var reader = try openBuffer(gpa, output.written(), .{});
    defer reader.deinit();
    const total: u64 = @intCast(reader.metadata.row_groups[0].columns[0].total_compressed_size);
    var cursor = try ColumnCursor.init(&reader, 0, 0, .{});
    defer cursor.deinit();
    cursor.pages.end = cursor.pages.start + 1;
    try std.testing.expectError(error.InvalidThrift, cursor.next());
    try cursor.select(0, 0);
    cursor.pages.end = cursor.pages.start + total - 1;
    try std.testing.expectError(error.Truncated, cursor.next());
}

test "[failure] - [column view]: a copy of a physical type with no fixed width is refused" {
    const gpa = std.testing.allocator;
    const compat = @import("compat.zig");
    var batch: ColumnChunk = .{ .physical_type = compat.enumFromInt(metadata.PhysicalType, 42), .len = 1, .value_count = 1, .row_count = 1 };
    defer batch.deinit(gpa);
    try batch.value_bytes.appendSlice(gpa, &.{ 1, 2, 3, 4 });
    const view: ColumnView = .{ .batch = &batch, .offset = 0, .len = 1 };
    const copied: error{ OutOfMemory, UnsupportedPhysicalType }!ColumnChunk = view.copy(gpa);
    try std.testing.expectError(error.UnsupportedPhysicalType, copied);
}
